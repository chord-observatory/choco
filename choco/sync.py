"""Queue-based sync system for pushing configs to kotekan nodes.

Architecture:

    Serialized submit --> Per-Node Queues (FIFO, on Node) --> One owner
                                                              greenlet
                                                              per node

Changes enter through the orchestrator's ``submit_*`` methods, which share
one lock (so only one caller submits at a time) and fan items out to
per-node queues (each Node holds its own), waking that node's worker.
Each :class:`NodeWorker` greenlet owns exactly one node: it drains all
pending changes (writing base configs to YAML files and updatable configs
to the JSON store), then syncs the result to the remote kotekan instance —
a full restart (kill -> start) if any base-config changes were applied, or
just updatable-endpoint POSTs otherwise.  Single ownership means a node's
queue needs no lock (producers only append; greenlets don't preempt) and
gives each node visible per-worker state: phase, failure count, timing.

Remote drift is detected even when no local changes are made: each worker
schedules its own periodic check (every ``poll_interval``, backing off
towards ``max_retry_interval`` while its node is unreachable).  How many
nodes *restart* at once is bounded separately by ``max_concurrent_pushes``
— polling concurrency scales with the cluster and needs no cap.  The
orchestrator's own loop only scans config-file mtimes, so local edits to
the config directory are picked up within one poll interval (no inotify
machinery; a stat scan also works on NFS).
"""

import fcntl
import json
import logging
import os
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

import gevent
from gevent.event import Event
from gevent.lock import BoundedSemaphore

from .jobclient import write_text_atomic
from .state import (
    Mode, Node, Registry, NodeStatus,
    strip_updatable_values, find_updatable_blocks, runs_value,
    CONFIG_SUFFIXES,
    UPDATABLE_DIR,
)

logger = logging.getLogger(__name__)

#: How often a worker reads the live /config of a node in maintenance.
#: Nothing is pushed then, so the read is only for the X-engine page's
#: updatable panel; in the other modes the sync reads it every cycle.
LIVE_READ_MAINTENANCE_S = 30

#: The file, in the server's own state directory, that keeps each node's
#: mode and ``started`` across a restart of choco (``NodeStateFile``).
NODE_STATE_NAME = "node_state.json"


# --- The modes across a restart of choco: the file ---

@dataclass(frozen=True)
class SavedNode:
    """What the state file keeps for one node."""
    mode: Mode
    started: bool
    hold: str | None


class NodeStateFile:
    """The file that keeps each node's mode and ``started`` across a
    restart of choco.  Nothing else reads or writes it.

    ``{"version": 1, "nodes": {key: {"host", "port", "config", "mode",
    "started", "hold"}}}``, written whole.  ``host``, ``port`` and
    ``config`` say which kotekan and which file an entry was written
    for.  :meth:`read` gives an entry only to a node nodes.yaml still
    describes that way: a registry edit is a pause, whether choco was
    running when it was made or not.

    A start of choco acts on this file, so it must never say less paused
    than choco is.  A write that fails therefore removes the file, or
    empties it where the directory cannot be changed (no file, or one
    that does not parse: every node starts in maintenance), and sets
    ``unsaved`` until a write succeeds; the orchestrator writes again
    each tick.  Where the old file can be neither removed nor emptied (a
    filesystem gone read-only) it stays, and a restart would restore it:
    the log says so, and ``unsaved`` is all choco can do about it.

    No failure here is raised: this runs inside the sync loop's startup
    and its registry rebuild, which must go on.
    """

    VERSION = 1

    def __init__(self, path):
        # A callable: the state root is only final once the app is
        # configured.
        self._path = path
        #: The last write failed: the file is gone or out of date.
        self.unsaved = False
        self._lock = None

    @staticmethod
    def _identity(node: Node) -> dict:
        # As JSON gives them back: nodes.yaml may hold any scalar (a host
        # that reads as a date, a quoted port).
        port = node.port
        return {"host": str(node.host),
                "port": port if type(port) is int else str(port),
                "config": str(node.config_filename)}

    @staticmethod
    def _parse(entry) -> SavedNode:
        """*entry* as a ``SavedNode``; TypeError, KeyError or ValueError
        when it is not one."""
        mode, started, hold = Mode(entry["mode"]), entry["started"], entry["hold"]
        if not isinstance(started, bool) or not isinstance(hold, (str, type(None))):
            raise ValueError("wrong type")
        return SavedNode(mode, started, hold)

    def _note_other_instance(self, directory: Path) -> None:
        """Log when another choco already uses this state directory: the
        two would overwrite each other's file.  Only said, not prevented;
        the lock is held for the life of the process."""
        if self._lock is not None:
            return
        try:
            directory.mkdir(parents=True, exist_ok=True)
            lock = open(directory / (NODE_STATE_NAME + ".lock"), "a")
        except OSError:
            return      # the directory's trouble is the write's to report
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            lock.close()
            logger.error(f"Another choco uses the state directory {directory}: "
                         f"both write {NODE_STATE_NAME}, and each restores the "
                         f"other's modes")
            return
        except OSError:
            lock.close()    # a filesystem without locks: nothing to tell
            return
        self._lock = lock

    def read(self, nodes) -> dict[str, SavedNode]:
        """The file's entries for *nodes*, by key.  A node is left out
        when the file does not know it, when its entry is not usable, or
        when nodes.yaml has since changed its host, port or config file;
        every node is, when there is no file or it cannot be read."""
        path = Path(self._path())
        self._note_other_instance(path.parent)
        try:
            data = json.loads(path.read_text())
        except FileNotFoundError:
            return {}
        except (OSError, ValueError) as e:
            logger.error(f"Could not read {path} ({e}); "
                         f"every node stays in maintenance")
            return {}
        entries = data.get("nodes") if isinstance(data, dict) else None
        version = data.get("version") if isinstance(data, dict) else None
        if (not isinstance(entries, dict) or type(version) is not int
                or version != self.VERSION):
            logger.error(f"{path} is not a version {self.VERSION} node state "
                         f"file; every node stays in maintenance")
            return {}
        saved = {}
        for node in nodes:
            entry = entries.get(node.key)
            if entry is None:
                continue
            try:
                parsed = self._parse(entry)
            except (TypeError, KeyError, ValueError):
                logger.error(f"{path}: the entry for {node.key} is not usable; "
                             f"the node stays in maintenance")
                continue
            if any(entry.get(k) != v for k, v in self._identity(node).items()):
                logger.warning(f"Node {node.key} stays in maintenance: nodes.yaml "
                               f"changed its host, port or config file while "
                               f"choco was not running")
                continue
            saved[node.key] = parsed
        return saved

    def close(self) -> None:
        """Give up the state directory (``_note_other_instance``)."""
        if self._lock is not None:
            self._lock.close()
            self._lock = None

    def write(self, nodes) -> bool:
        """Write the file from *nodes*, durably; returns whether it did.
        A failure is logged once, not raised: see the class."""
        path = Path(self._path())
        try:
            state = {"version": self.VERSION, "nodes": {
                node.key: {**self._identity(node), "mode": node.mode.value,
                           "started": bool(node.started), "hold": node.hold}
                for node in nodes}}
            write_text_atomic(path, json.dumps(state, indent=2), fsync=True)
            # The rename is durable only once the directory is.
            fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        except (OSError, TypeError, ValueError) as e:
            discarded = self._discard(path)
            if not self.unsaved:
                logger.error(
                    f"Could not save the node modes to {path} ({type(e).__name__}: {e}); "
                    + ("until a write succeeds, a restart of choco puts every "
                       "node in maintenance" if discarded else
                       "the older file could not be removed either, so a "
                       "restart of choco would restore the modes it holds"))
            self.unsaved = True
            return False
        if self.unsaved:
            logger.info(f"The node modes are saved again ({path})")
        self.unsaved = False
        return True

    @staticmethod
    def _discard(path: Path) -> bool:
        """Leave no modes at *path* for a restart to act on; returns
        whether that worked.  Removing the file needs the directory,
        emptying it only the file."""
        try:
            path.unlink()
            return True
        except FileNotFoundError:
            return True
        except OSError:
            pass
        try:
            with open(path, "w"):
                return True
        except OSError:
            return False


# --- Queue data types ---

class ChangeType(Enum):
    """Types of changes that flow through the queue system."""
    BASE_CONFIG = "base_config"
    UPDATABLE_CONFIG = "updatable_config"
    POLL = "poll"
    RESYNC = "resync"


@dataclass(frozen=True)
class ChangeItem:
    """A single queued change.

    Frozen so one item can be enqueued on several nodes (a group or
    cluster-wide submission) without any node's drain seeing another's
    edits; the node it targets is the queue it sits in.
    """
    type: ChangeType
    config_content: str | None = None  # BASE_CONFIG: base config text (YAML/Jinja2)
    endpoint: str | None = None        # UPDATABLE_CONFIG: REST path
    values: dict | None = None         # UPDATABLE_CONFIG: JSON payload; None drops the stored value


# --- Per-node worker ---

class WorkerPhase(Enum):
    """What a node's worker greenlet is currently doing.

    Distinct from :class:`NodeStatus`, which is what the *node* is: a
    node can be STARTED while its worker is IDLE (parked until the next
    check), or DOWN while its worker is QUEUED_FOR_PUSH.
    """
    IDLE = "idle"                        # parked, next check scheduled
    DOWN = "down"                        # parked; node unreachable, backing off
    DRAINING = "draining"                # applying queued changes to disk
    PROBING = "probing"                  # reading remote status / config
    QUEUED_FOR_PUSH = "queued-for-push"  # restart needed, waiting for a turn
    PUSHING = "pushing"                  # /kill or /start in flight
    AWAITING_IDLE = "awaiting-idle"      # killed, waiting for kotekan to go idle
    HANDOVER = "handover"                # waiting for the worker it replaces to exit


# Node.error after a kotekan exited, or came back idle, while it was starting
START_FAILED = "kotekan stopped while starting; its log has the reason"


class NodeWorker:
    """One greenlet owning one node for that node's lifetime.

    A node has exactly one owner, so its queue needs no lock: producers
    only ``append``, this greenlet is the only consumer, and greenlets
    never switch mid-bytecode.  Ownership is also what makes per-node
    state possible — phase, timing and failure counts live here and are
    surfaced through :meth:`snapshot`.

    Workers are never force-killed: :meth:`stop` sets a flag and wakes
    the greenlet, which finishes any in-flight cycle first.  A config
    push therefore always completes its kill -> start sequence instead
    of aborting between the two and leaving kotekan down.  The worker
    that replaces a stopped one (a registry rebuild swaps in a fresh
    ``Node`` for the same host) joins it before its own first cycle, so
    two workers never act on one kotekan at once.
    """

    def __init__(self, node: Node, orchestrator: "Orchestrator",
                 predecessor: "NodeWorker | None" = None):
        self.node = node
        self.orch = orchestrator
        self.wake = Event()
        self.greenlet: gevent.Greenlet | None = None
        self._stop = False
        # The retired worker for this node's key, if any.  Joined once in
        # run() and then dropped, so retired workers do not chain.
        self._predecessor = predecessor

        # Monitoring state.  Written only by this greenlet; read freely
        # by request greenlets without a lock, since each read is a
        # single attribute load and greenlets do not preempt.
        self.phase = WorkerPhase.IDLE
        self.phase_since = time.time()
        self.consecutive_failures = 0
        self.last_cycle_s: float | None = None
        self.next_check = 0.0  # 0 => the first check runs immediately
        self.cycles = 0

    def set_phase(self, phase: WorkerPhase):
        if phase is not self.phase:
            self.phase = phase
            self.phase_since = time.time()

    def snapshot(self) -> dict:
        """Monitoring view of this worker, for dashboards and the API."""
        return {
            "phase": self.phase.value,
            "phase_age_s": round(time.time() - self.phase_since, 1),
            "consecutive_failures": self.consecutive_failures,
            "last_cycle_s": (round(self.last_cycle_s, 3)
                             if self.last_cycle_s is not None else None),
            "next_check_in_s": round(max(0.0, self.next_check - time.time()), 1),
            "queued": self.node.queue_depth,
            "cycles": self.cycles,
        }

    def start(self):
        self.greenlet = gevent.spawn(self.run)

    def stop(self):
        """Ask the worker to exit after any in-flight cycle."""
        self._stop = True
        self.wake.set()

    def run(self):
        self._await_predecessor()
        while self.orch.running and not self._stop:
            # Clear before testing the queue.  A producer appending
            # between the clear and the test is caught by the test; one
            # appending after it breaks the wait.  Clearing after the
            # wait instead would discard a signal raised during the
            # preceding cycle, parking a pending change until the next
            # scheduled check — up to max_retry_interval away.  Nothing
            # between the clear and the wait yields to the hub, so no
            # producer can interleave inside the sequence itself.
            self.wake.clear()
            now = time.time()
            if self.node.queue_empty and now < self.next_check:
                down = self.node.status in (NodeStatus.DOWN,
                                            NodeStatus.UNKNOWN)
                self.set_phase(WorkerPhase.DOWN if down else WorkerPhase.IDLE)
                self.wake.wait(timeout=self.next_check - now)
                continue
            self._cycle()

    def _await_predecessor(self):
        """Block until the worker this one replaces has exited.

        The old worker keeps running on its (now unregistered) ``Node``
        until its cycle ends, and that cycle may be a kill -> start on
        the same kotekan this worker is about to probe.  Waiting here
        rather than in ``apply_nodes_update`` keeps a web save from
        blocking on a restart cycle.  Items enqueued meanwhile just
        wait: the first check after the join runs immediately.
        """
        pred, self._predecessor = self._predecessor, None
        if pred is None or pred.greenlet is None or pred.greenlet.dead:
            return
        self.set_phase(WorkerPhase.HANDOVER)
        pred.greenlet.join()

    def _cycle(self):
        started = time.time()
        try:
            self.process()
        except Exception:
            # A worker must outlive any single failure: with one owner
            # per node, an unhandled exception here would strand this
            # node for the life of the process.
            logger.exception(f"Sync cycle failed for {self.node.key}")
            self.node.error = "Internal error during sync (see log)"
            self.consecutive_failures += 1
        else:
            # _sync leaves node.status reflecting this cycle's
            # probe on every path, so it doubles as the "did the node
            # answer" signal.  Back off on unreachability only: a node
            # that answers but has a bad config file keeps its normal
            # cadence so its status stays fresh, while a node that
            # cannot be reached costs a full request timeout per
            # attempt, which is the case worth spacing out.
            if self.node.status in (NodeStatus.DOWN, NodeStatus.UNKNOWN):
                self.consecutive_failures += 1
            else:
                self.consecutive_failures = 0
        finally:
            self.last_cycle_s = time.time() - started
            self.cycles += 1
            self.next_check = time.time() + self._interval()

    def _interval(self) -> float:
        """Seconds until this node's next scheduled check."""
        base = self.orch.poll_interval
        if not self.consecutive_failures:
            return base
        # consecutive_failures is unbounded, so clamp the exponent — a
        # node down overnight would otherwise build a huge integer only
        # to discard it against the ceiling.
        doublings = min(self.consecutive_failures, 8)
        return min(base * 2 ** doublings, self.orch.max_retry_interval)


    # --- The cycle: drain the queue to disk, then reconcile with kotekan ---

    def process(self):
        """Drain all items from the node's queue, then sync to remote."""
        node = self.node
        self.set_phase(WorkerPhase.DRAINING)
        had_base_change = False

        # 1. Drain queue -- apply each item to on-disk files.
        while True:
            item = node.queue_pop()
            if item is None:
                break
            if item.type == ChangeType.BASE_CONFIG:
                if item.config_content is not None:
                    node.save_base(item.config_content)
                    logger.info(f"Wrote base config for {node.key}")
                had_base_change = True
            elif item.type == ChangeType.UPDATABLE_CONFIG:
                if item.endpoint and item.values is not None:
                    node.save_updatable(item.endpoint, item.values)
                    logger.info(f"Wrote updatable config for {node.key} "
                                f"at /{item.endpoint}")
                elif item.endpoint and node.forget_updatable(item.endpoint):
                    logger.info(f"Dropped the stored updatable config for "
                                f"{node.key} at /{item.endpoint}")
            elif item.type == ChangeType.RESYNC:
                had_base_change = True  # force restart
            # POLL: no file changes

        # A re-push, or a base config submitted for this node, is an
        # operator's order to restart it: it ends the startup guard.  (A
        # library save is not one: it reaches the node as a POLL.)
        if had_base_change:
            node.restored = False

        # 2. Sync to remote kotekan instance.
        self._sync(had_base_change)

    def _sync(self, had_base_change: bool):
        """Compare desired state with the remote node and reconcile.

        Every path through here leaves ``node.status`` reflecting this
        cycle's probe — :meth:`_cycle` reads it afterwards to decide
        whether the node answered.
        """
        node = self.node
        self.set_phase(WorkerPhase.PROBING)

        probe = node.get_status()
        # A config that fails while kotekan builds the pipeline ends the
        # process after /start has answered.  Say so until a start succeeds:
        # the next push comes as soon as systemd has kotekan back.
        if node.status == NodeStatus.STARTING and probe in (NodeStatus.DOWN, NodeStatus.IDLE):
            logger.warning(f"{node.key}: {START_FAILED}")
            start_failed = True
        else:
            start_failed = node.error == START_FAILED
        node.error = None

        if probe == NodeStatus.DOWN:
            node.status = NodeStatus.DOWN
            node.error = START_FAILED if start_failed else "Unreachable"
            return

        if probe == NodeStatus.UNKNOWN:
            node.status = NodeStatus.UNKNOWN
            node.error = "Unknown state"
            return

        node.last_seen = time.time()
        node.version_info = node.get_version_info()

        if probe == NodeStatus.STARTING:
            # kotekan is building the pipeline: nothing to compare yet,
            # and a kill now would only restart it.
            node.status = NodeStatus.STARTING
            node.error = START_FAILED if start_failed else None
            return

        if node.mode is Mode.DEVELOPMENT:
            self._sync_development(probe)
            return

        # If the node's desired state is not started, ensure kotekan is not running.
        if not node.started:
            if probe == NodeStatus.STARTED and node.mode is Mode.NORMAL:
                if self._hold_restored("it runs, and was last set idle"):
                    node.status = probe
                    return
                logger.info(f"Node {node.key} should be idle; sending /kill")
                if node.kill():
                    node.status = NodeStatus.IDLE
                else:
                    # kotekan is still running; say so rather than
                    # assume.  The next poll retries the kill.
                    node.status = probe
                    node.error = "Failed to send /kill"
            else:
                node.status = probe
                if probe == NodeStatus.IDLE:
                    node.restored = False
            return

        desired = node.desired_config
        if desired is None:
            node.status = probe
            node.error = (node.load_error
                          or f"No config file ({node.config_filename})")
            return

        # Refuse to push anything while a config file failed to load — the
        # in-memory desired_config is incomplete (e.g. updatable overrides
        # are missing because the JSON store is corrupt) and pushing it
        # would silently reset runtime state on the node.
        if node.load_error:
            node.status = probe
            node.error = node.load_error
            return

        # Maintenance mode: poll status but make no changes.  Push paths
        # are skipped here and kill is skipped above so choco never
        # mutates a node the operator has paused.
        if node.mode is Mode.MAINTENANCE:
            node.status = probe
            if (probe == NodeStatus.STARTED
                    and time.time() - (node.live_read_at or 0) >= LIVE_READ_MAINTENANCE_S):
                self._note_live(node.get_config())
            return

        actual = node.get_config()
        self._note_live(actual)

        # Node idle with no config -> start it.
        if probe == NodeStatus.IDLE and actual is None:
            self._push_config(desired)
            if start_failed and node.error is None:
                node.error = START_FAILED
            return

        if actual is None:
            self._indeterminate()
            return

        if had_base_change or node.live_differs:
            # An idle kotekan that answers /config has nothing to kill:
            # the push starts it.
            if (probe == NodeStatus.STARTED and self._hold_restored(
                    "it runs another config than its file renders")):
                node.status = NodeStatus.STARTED
                return
            self._push_config(desired)
        else:
            node.status = NodeStatus.STARTED
            node.restored = False
            self._sync_updatable()

    def _hold_restored(self, why: str) -> bool:
        """Put the node in maintenance instead of killing its kotekan,
        when its normal mode was restored at startup and it has not yet
        been seen as choco wants it (``Node.restored``).  Called before
        every ``/kill`` the loop sends.  Whatever changed while choco was
        away (a deploy that renders the file differently, a kotekan
        started by hand), a restart of choco is never what restarts a
        running pipeline; the operator lifts maintenance knowing what
        that does.  Returns whether it held the node.

        The mark ends where the worker sees the node as choco wants it
        (idle when set idle, running its file's config, or just started
        by choco), here, and at an operator's order (a re-push or a base
        config submitted for the node, or a mode or ``started`` that
        changes).  A cycle that cannot tell
        (the node down or starting, its config unread or its file not
        rendering) leaves it."""
        if not self.node.restored:
            return False
        self.orch.hold(self.node, f"after a restart of choco, {why}")
        return True

    def _sync_development(self, probe: NodeStatus) -> None:
        """Development: the node runs a config choco did not render.
        Nothing starts or kills it (``started`` is not enforced, as in
        maintenance), and its config file does not matter; what choco
        keeps current are its stored updatable values, on the endpoints
        the running config has (``Node.desired_updatable``)."""
        node = self.node
        node.status = probe
        if probe != NodeStatus.STARTED:
            return
        # A corrupt store would push stale values; the base config's
        # own load error is irrelevant here.
        if node.updatable_load_error:
            node.error = node.updatable_load_error
            return
        if self._note_live(node.get_config()) is None:
            self._indeterminate()
            return
        self._sync_updatable()

    def _note_live(self, live_config: dict | None) -> dict[str, dict] | None:
        """Keep the live config just read (None: the read failed): its
        updatable blocks for the X-engine page and its base, compared with
        the file's, for the drift check and the dashboard's Config state
        (``Node.compare_live``).  Returns the blocks."""
        node = self.node
        node.live_updatable = (find_updatable_blocks(live_config)
                               if live_config is not None else None)
        node.live_base = (strip_updatable_values(live_config)
                          if live_config is not None else None)
        node.compare_live()
        node.live_read_at = time.time()
        return node.live_updatable

    def _indeterminate(self) -> None:
        """A running kotekan whose /config could not be read this cycle."""
        self.node.status = NodeStatus.UNKNOWN
        self.node.error = "Unable to get remote config; status indeterminate."

    def _push_config(self, desired: dict) -> None:
        """Kill -> wait for idle -> start with *desired* config; the
        outcome is on ``node.status`` / ``node.error``.

        *desired* should already include updatable overrides (as returned
        by ``Node.desired_config``).
        """
        node = self.node
        key = node.key
        # Restarts are the disruptive operation, so they are the one
        # thing bounded cluster-wide; a worker waits its turn here while
        # plain polling continues everywhere else.
        self.set_phase(WorkerPhase.QUEUED_FOR_PUSH)
        with self.orch.push_semaphore:
            self.set_phase(WorkerPhase.PUSHING)
            node.status = NodeStatus.SYNCING

            probe = node.get_status()
            if probe == NodeStatus.DOWN:
                logger.warning(f"Cannot push config to {key}: kotekan down")
                node.status = probe
                node.error = "Unreachable"
                return

            if probe != NodeStatus.IDLE:
                # Idle at this cycle's first probe, and not now.  A
                # restored node is held if it runs, and left for a cycle
                # that can tell if it is starting or unreadable.
                if node.restored:
                    if probe == NodeStatus.STARTED:
                        self._hold_restored("it runs a kotekan choco did not start")
                    node.status = probe
                    return
                logger.info(f"Sending /kill to {key}")
                node.kill()
                logger.info(f"Waiting for {key} to reach idle state")
                self.set_phase(WorkerPhase.AWAITING_IDLE)
                # A float step: with integer division a timeout under
                # ten seconds slept zero and probed ten times back to back.
                for _ in range(10):
                    gevent.sleep(self.orch.restart_timeout / 10)
                    if node.get_status() == NodeStatus.IDLE:
                        break
                else:
                    logger.warning(
                        f"Timed out waiting for {key} to become idle"
                    )

                probe = node.get_status()
                if probe != NodeStatus.IDLE:
                    node.status = probe
                    node.error = (f"Status is {probe.value}, "
                                  f"failed to push config")
                    return
                self.set_phase(WorkerPhase.PUSHING)

            logger.info(f"Sending config to {key} via /start")
            if node.start(desired):
                logger.info(f"Successfully pushed config to {key}")
                # Builds that start on a thread of their own answer /start
                # before the pipeline runs.
                starting = node.get_status() == NodeStatus.STARTING
                node.status = NodeStatus.STARTING if starting else NodeStatus.STARTED
                node.error = None
                node.restored = False
            else:
                logger.error(f"Failed to push config to {key}")
                node.status = NodeStatus.UNKNOWN
                node.error = "Failed to push config via /start"

    def _sync_updatable(self):
        """Push the stored updatable values the node does not run
        (``Node.desired_updatable``: which endpoints, by the mode),
        against the live blocks ``_note_live`` just kept."""
        node = self.node
        live = node.live_updatable or {}
        now = time.time()
        for endpoint, values in node.desired_updatable().items():
            if not runs_value(live.get(endpoint), values, now):
                logger.info(f"Updatable config drift on {node.key} "
                            f"at /{endpoint}")
                if not node.push_updatable(f"/{endpoint}", values):
                    logger.warning(f"Failed to sync updatable "
                                   f"/{endpoint} to {node.key}")


# --- Sync loop (orchestrator) ---

class Orchestrator:
    """Manages change submission and the per-node workers.

    Each :class:`Node` holds its own change queue, drained by its own
    :class:`NodeWorker` greenlet.  Call :meth:`run` to spawn the workers
    and the config-file scan (blocks until :meth:`stop` is called).
    Feed changes in from web routes or other callers with the
    ``submit_*`` methods, which take a :class:`ChangeItem` and the node,
    group or whole registry it is for, append it to each node's queue
    under one shared lock, and wake each queue's worker.
    """

    def __init__(self, registry: Registry,
                 poll_interval: int = 5, restart_timeout: int = 10,
                 max_concurrent_pushes: int = 4,
                 max_retry_interval: int = 60,
                 state_file=None):
        self.registry = registry
        # Each node's mode and ``started``, kept across a restart of
        # choco: *state_file* is a callable returning the path, or None
        # to keep nothing.  Nothing is written before the file was read
        # (``restore_node_state``).
        self._state = NodeStateFile(state_file) if state_file is not None else None
        self._state_restored = False
        self.poll_interval = poll_interval
        self.restart_timeout = restart_timeout
        self.max_concurrent_pushes = max_concurrent_pushes
        self.max_retry_interval = max_retry_interval
        self.running = False
        self._file_mtimes: dict[Path, float] = {}

        # Serializes all submissions (and pauses them during a registry
        # rebuild in apply_nodes_update).
        self._submit_lock = BoundedSemaphore()
        # Bounds how many nodes may be mid-restart at once; polling
        # concurrency is deliberately unbounded (one greenlet per node).
        self.push_semaphore = BoundedSemaphore(max_concurrent_pushes)
        self._workers: dict[str, NodeWorker] = {}
        # Workers stopped but possibly still finishing a cycle, by node
        # key; handed to their replacements by _respawn_workers.
        self._retired: dict[str, NodeWorker] = {}

    def worker_status(self, key: str) -> dict | None:
        """The node's worker snapshot, or None if no worker is running."""
        worker = self._workers.get(key)
        return worker.snapshot() if worker is not None else None

    # --- Submissions (serialized entry point) ---

    def _enqueue(self, node: Node, item: ChangeItem):
        """Append *item* and wake the node's worker.

        Caller holds ``_submit_lock``.  A node without a worker (before
        :meth:`run`, or mid-reload) just keeps the item queued: workers
        start with an immediate first check and drain it then.
        """
        node.queue_put(item)
        worker = self._workers.get(node.key)
        if worker is not None:
            worker.wake.set()

    def submit_node(self, key: str, item: ChangeItem):
        """Submit a change for the node *key*."""
        with self._submit_lock:
            node = self.registry.get_node(key)
            if node is not None:
                self._enqueue(node, item)
            else:
                logger.warning(f"No node for key {key}")

    def submit_all(self, item: ChangeItem):
        """Submit one change to every registered node."""
        with self._submit_lock:
            for node in self.registry.nodes.values():
                self._enqueue(node, item)

    def set_flag(self, nodes, attr: str, value: bool) -> None:
        """Set a desired flag (``started``) on *nodes* and wake each
        node's worker with a POLL, so the change takes effect now rather
        than at the node's next scheduled check (which for a backed-off
        node is up to ``max_retry_interval`` away).  A value that changes
        the flag ends the startup guard (``Node.restored``); one that
        repeats it does not."""
        self.restore_node_state()
        for node in nodes:
            if getattr(node, attr) != value:
                setattr(node, attr, value)
                node.restored = False
            if attr == "started":
                node.started_set = True
            self.submit_node(node.key, ChangeItem(ChangeType.POLL))
        self.save_node_state()

    def set_mode(self, nodes, mode: Mode) -> list[Node]:
        """Put *nodes* in *mode* and wake their workers as ``set_flag``
        does.  All or none: the nodes whose step is refused
        (``Node.refusal``) are returned and nothing changes."""
        self.restore_node_state()
        nodes = list(nodes)
        refused = [n for n in nodes if n.refusal(mode) is not None]
        if refused:
            return refused
        for node in nodes:
            self._enter(node, mode)
            self.submit_node(node.key, ChangeItem(ChangeType.POLL))
        self.save_node_state()
        return []

    def lift(self, nodes) -> list[Node]:
        """Take the *nodes* in maintenance out of it, each to its resting
        mode (``Node.rest_mode``, never refused); the others are left as
        they are.  Returns the nodes changed."""
        self.restore_node_state()
        lifted = [n for n in nodes if n.mode is Mode.MAINTENANCE]
        for node in lifted:
            self._enter(node, node.rest_mode)
            self.submit_node(node.key, ChangeItem(ChangeType.POLL))
        self.save_node_state()
        return lifted

    def hold(self, node: Node, why: str) -> None:
        """Put *node* in maintenance for the reason *why*, which the
        node keeps (``Node.hold``) for the dashboard and the API until
        its mode next changes.  The worker's one write to the mode
        (``NodeWorker._hold_restored``)."""
        self.restore_node_state()
        logger.warning(f"Node {node.key} put in maintenance, not restarted: {why}")
        self._enter(node, Mode.MAINTENANCE)
        node.hold = why
        self.save_node_state()

    @staticmethod
    def _enter(node: Node, mode: Mode) -> None:
        """Write *node*'s mode.  A mode that changes it ends the startup
        guard and drops the reason of a hold; the node's own mode again
        changes nothing."""
        if node.mode is not mode:
            node.mode = mode
            node.restored = False
            node.hold = None

    # --- The modes across a restart of choco ---

    @property
    def state_unsaved(self) -> bool:
        """Whether the last write of the state file failed."""
        return self._state is not None and self._state.unsaved

    def save_node_state(self) -> None:
        """Write every node's mode and ``started`` to the state file.
        Called at each change of either.  Never before the file was
        read: that would replace what the last run saved with the
        registry's all-maintenance state.  A failed write is retried by
        the main loop (``NodeStateFile``)."""
        if self._state is None or not self._state_restored:
            return
        self._state.write(self.registry.nodes.values())

    def restore_node_state(self) -> None:
        """Return each node to the mode the state file has for it.

        Runs once, whoever calls first: :meth:`run` at startup, before
        discovery, or any method that writes a mode or ``started``, so
        that no change is made, and none saved, before the file was
        read.

        A node the file has no usable entry for (``NodeStateFile.read``:
        the first start, a new node, one whose host, port or config file
        nodes.yaml has changed) stays in maintenance, and so does one
        the mode is now refused to (``Node.refusal``: nodes.yaml has
        since declared it a developer's).  A node restored to normal also
        takes the stored ``started``, which is what the operator asked
        for, and discovery leaves it: a probe sees only what kotekan is
        doing at that instant, and a kotekan that had just exited would
        be left idle for good.  The node is marked ``restored`` so that
        the worker pauses it rather than kill a running kotekan
        (``NodeWorker._hold_restored``).  In the other modes ``started``
        is not enforced, and discovery sets it.  A node the worker held
        keeps the reason.
        """
        if self._state_restored:
            return
        self._state_restored = True
        if self._state is None:
            return
        saved = self._state.read(self.registry.nodes.values())
        for node in self.registry.nodes.values():
            entry = saved.get(node.key)
            if entry is None:
                continue
            if (why := node.refusal(entry.mode)) is not None:
                logger.warning(f"Node {node.key} stays in maintenance, "
                               f"not {entry.mode.value}: {why}")
                continue
            node.mode = entry.mode
            if entry.mode is Mode.NORMAL:
                node.started = entry.started
                node.started_set = True
                node.restored = True
            elif entry.mode is Mode.MAINTENANCE:
                node.hold = entry.hold
        counts = {m: sum(1 for n in self.registry.nodes.values() if n.mode is m)
                  for m in Mode}
        logger.info("Modes restored: " + ", ".join(
            f"{counts[m]} {m.value}" for m in Mode))

    # --- Config-directory change detection ---

    def _config_file_mtimes(self) -> dict[Path, float]:
        """Snapshot mtimes of every config file under configs_dir.

        Covers base configs (``.yaml`` / ``.yml`` / ``.j2`` anywhere,
        which includes ``nodes.yaml`` and ``vars.yaml``) and the
        ``.updatable/`` JSON store.
        """
        mtimes: dict[Path, float] = {}
        root = self.registry.configs_dir
        if not root.is_dir():
            return mtimes
        for path in root.rglob("*"):
            if not (path.suffix in CONFIG_SUFFIXES
                    or (path.suffix == ".json" and UPDATABLE_DIR in path.parts)):
                continue
            try:
                if path.is_file():
                    mtimes[path] = path.stat().st_mtime
            except OSError:
                continue
        return mtimes

    def check_config_files(self):
        """Detect changed / created / deleted config files by mtime.

        Called once per poll tick.  Each detected path is handed to
        :meth:`on_file_changed`.
        """
        current = self._config_file_mtimes()
        changed = [p for p, m in current.items()
                   if self._file_mtimes.get(p) != m]
        deleted = [p for p in self._file_mtimes if p not in current]
        self._file_mtimes = current
        for path in changed + deleted:
            action = "deleted" if path in deleted else "changed"
            logger.info(f"Config file {action}: {path}")
            # One bad file must not end the scan loop (it runs in run()'s
            # greenlet with nothing above it), nor skip the other paths:
            # the mtimes are already baselined, so a fix re-triggers it.
            try:
                self.on_file_changed(str(path))
            except Exception:
                logger.exception(f"Handling config file {path} failed")

    def file_written(self, path: Path):
        """Dispatch a config-file write choco made itself.

        Re-baselines the scan on the file's new mtime first, so the next
        tick does not take the write for a second, external edit, then
        hands it to :meth:`on_file_changed` as a scan would.
        """
        path = Path(path)
        try:
            self._file_mtimes[path] = path.stat().st_mtime
        except OSError:
            self._file_mtimes.pop(path, None)
        self.on_file_changed(str(path))

    def on_file_changed(self, path: str):
        """Reload the affected nodes' config from disk and queue a poll.

        If vars.yaml changed, all nodes are re-rendered.  If nodes.yaml
        changed, the registry is fully reloaded (clear and rebuild).  Any
        other config file re-renders the nodes that render it or include
        it, so an edit to a shared library file reaches every node that
        uses it and no other.
        """
        p = Path(path)
        configs_dir = self.registry.configs_dir

        # nodes.yaml is a full registry reset — clear and rebuild.
        if p.name == "nodes.yaml" and p.parent == configs_dir:
            self.apply_nodes_update()
            return

        # vars.yaml affects all nodes — reload template vars and re-render.
        if p.name == "vars.yaml":
            template_vars = self.registry.load_vars()
            for node in self.registry.nodes.values():
                node.template_vars = template_vars
                node.load_config()
            self.submit_all(ChangeItem(ChangeType.POLL))
            return

        try:
            rel = p.relative_to(configs_dir)
        except ValueError:
            return
        rel_str = rel.as_posix()

        # The updatable store is per node: <.updatable>/<group>/<name>.json.
        if rel_str.startswith(UPDATABLE_DIR + "/"):
            node_key = str(Path(rel_str.removeprefix(UPDATABLE_DIR + "/")).with_suffix(""))
            node = self.registry.get_node(node_key)
            if node is None:
                return
            node.load_updatable()
            self.submit_node(node_key, ChangeItem(ChangeType.POLL))
            return

        # A base config or something it includes: every node whose own
        # file this is, or whose file includes it, re-renders.  A node on
        # the legacy per-node file is matched by key as well, so one whose
        # file was missing picks up its creation under any config suffix.
        node_key = str(rel.with_suffix(""))
        for node in self.registry.nodes.values():
            if (node.config_abspath == p or p in node.dependencies
                    or (node.explicit_config is None and node.key == node_key)):
                node.load_config()
                self.submit_node(node.key, ChangeItem(ChangeType.POLL))

    # --- Main loop ---

    def _discover_one(self, node: Node):
        """Probe ``node`` once and set its runtime state from the result."""
        status = node.get_status()
        # A node still building its pipeline was told to start; counting it
        # as stopped would have the first poll after it runs /kill it.
        # A ``started`` the restore or an operator has set is left: the
        # probe yields, so either may have set it meanwhile.
        if not node.started_set:
            node.started = status in (NodeStatus.STARTED, NodeStatus.STARTING)
            node.started_set = True
        node.status = status
        if status in (NodeStatus.STARTED, NodeStatus.STARTING, NodeStatus.IDLE):
            node.last_seen = time.time()

    def discover_node_states(self):
        """Probe every node once and set ``node.started`` from reality.

        Called at startup and after a registry rebuild so the runtime
        ``started`` desired state reflects what kotekan is actually
        doing rather than overwriting it with a default.  A ``started``
        that is already set is kept (``Node.started_set``): that of a
        node whose normal mode was just restored
        (:meth:`restore_node_state`), and one an operator sets while the
        probes run.  Probes happen in parallel via gevent greenlets.
        Unreachable / indeterminate nodes fall back to ``started=False``
        (idle).
        """
        if not self.registry.nodes:
            return

        greenlets = [gevent.spawn(self._discover_one, n)
                     for n in list(self.registry.nodes.values())]
        gevent.joinall(greenlets)

        running = sum(1 for n in self.registry.nodes.values()
                      if n.status in (NodeStatus.STARTED, NodeStatus.STARTING))
        logger.info(
            f"State discovery: {running}/{len(self.registry.nodes)} "
            f"nodes running"
        )

    def run(self):
        """Spawn the per-node workers and scan config files.  Blocks."""
        self.running = True

        # Baseline the config-file mtimes: the registry already loaded
        # the current on-disk state, so only *subsequent* edits count.
        self._file_mtimes = self._config_file_mtimes()

        # Return each node to the mode (and, in normal mode, the
        # ``started``) it had when choco last ran, then set the other
        # nodes' ``started`` from their actual runtime state, before any
        # worker acts on either.  A node with no stored mode stays in
        # maintenance.
        self.restore_node_state()
        self.discover_node_states()
        # The file now matches the registry: what was not restored is
        # in it as maintenance, with the nodes as nodes.yaml has them.
        self.save_node_state()

        with self._submit_lock:
            self._respawn_workers()

        logger.info(
            f"Sync loop started ({len(self._workers)} node workers, "
            f"polling every {self.poll_interval}s, up to "
            f"{self.max_concurrent_pushes} concurrent restarts)"
        )

        # Workers schedule their own periodic checks, so this loop's
        # only job is detecting local config-file edits.
        while self.running:
            gevent.sleep(self.poll_interval)
            self.check_config_files()
            if self.state_unsaved:
                self.save_node_state()

    def stop(self):
        self.running = False
        with self._submit_lock:
            self._stop_workers()
        if self._state is not None:
            self._state.close()

    # --- Worker lifecycle ---

    def _stop_workers(self):
        """Signal every worker to exit.  Caller holds ``_submit_lock``.

        Workers finish any in-flight cycle before exiting (they are
        never force-killed), so a registry reload cannot strand a node
        between ``/kill`` and ``/start``.  The stopped set is kept in
        ``_retired`` so the replacements can wait for it.
        """
        for worker in self._workers.values():
            worker.stop()
        self._retired.update(self._workers)
        self._workers.clear()

    def _respawn_workers(self):
        """Replace the worker set to match the current registry.

        Caller holds ``_submit_lock``.  Always stops the existing set
        first, so concurrent callers (a web save racing the file
        watcher) end with exactly one worker per node.  Each new worker
        is handed the retired worker for its key and joins it before
        its first cycle (:meth:`NodeWorker._await_predecessor`).
        """
        self._stop_workers()
        retired, self._retired = self._retired, {}
        if not self.running:
            return
        for node in self.registry.nodes.values():
            worker = NodeWorker(node, self, predecessor=retired.get(node.key))
            self._workers[node.key] = worker
            worker.start()

    def apply_nodes_update(self, new_data: dict | None = None):
        """Replace the node registry.

        If *new_data* is given, it is written to ``nodes.yaml`` first;
        otherwise the current on-disk file is used (for file-watcher
        reloads).  The registry is then rebuilt from scratch — all
        existing :class:`Node` objects, pending queue items, and runtime
        toggles are discarded.  Held under the submit lock so in-flight
        submissions don't race the rebuild.

        Freshly-built nodes start in maintenance (set by
        :meth:`Registry.reload`), so the registry edit acts as a pause:
        choco won't push anything until the operator lifts it, each node
        then returning to its resting mode.  After the rebuild we run state discovery
        so each new :class:`Node`'s ``started`` flag matches the actual
        kotekan runtime state rather than the cold default.  The pause is
        saved like any mode change: a restart of choco does not lift it.
        """
        self.restore_node_state()
        with self._submit_lock:
            if new_data is not None:
                self.registry.save_nodes_yaml(new_data)
            self._stop_workers()
            self.registry.reload()
            # The pause is on disk before discovery, which can take a
            # full request timeout.
            self.save_node_state()
            # The reload just read every config file from disk, so
            # re-baseline the mtime scan on that state, as run() does
            # after the initial load.  Otherwise the next tick sees our
            # own nodes.yaml write as an external edit and rebuilds a
            # second time, re-engaging maintenance under an operator
            # who has just switched it off.
            self._file_mtimes = self._config_file_mtimes()
        # Discovery runs before the new workers spawn so their first
        # cycle acts on observed runtime state, not the cold ``started``
        # defaults from nodes.yaml — the same order run() uses.  It sits
        # outside the lock (it can take a full request timeout);
        # submissions landing in the gap stay queued on the new Node
        # objects and are drained by the fresh workers' first check.
        self.discover_node_states()
        self.save_node_state()
        with self._submit_lock:
            self._respawn_workers()
