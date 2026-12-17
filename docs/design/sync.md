# Sync loop, node state and config model

Design rationale moved out of CLAUDE.md (2026-09).  Historical: the
measurements and dates are from when each part was built.

## Config terminology

four distinct types used throughout the codebase:
  - **base_config** — config file text on disk (YAML or Jinja2), not yet
    rendered
  - **rendered_config** — base config rendered through Jinja2 and parsed as a
    dict, no updatable overrides
  - **desired_config** — rendered config with updatable overrides applied;
    what gets pushed to kotekan
  - **updatable_config** — runtime-mutable fields (marked with
    `kotekan_update_endpoint`) stored separately in `.updatable/` JSON files

## No database

runtime state is ephemeral (rebuilt from polling); desired config lives in
YAML files that can be edited locally or via the web UI.  The one thing
choco keeps of its own is each node's mode and ``started``, in one JSON
file (see "The modes across a restart")

## Node owns its state

each ``Node`` holds its base config file, rendered config, updatable
overrides, and a FIFO change queue; ``node.desired_config`` returns the merged
result.  ``Registry`` just loads ``nodes.yaml`` and provides lookup.

## File-based config

each node's base config is the file nodes.yaml's ``config:`` names for it, a
path under the configs directory (``chord/pathfinder.j2``), else the legacy
per-node `<group>/<node>.yaml` (or `.yml` / `.j2`); local edits are picked up
automatically.  Several nodes naming one file is the normal case (2026-10:
the eight cx nodes were byte-identical copies of kotekan's
``chord_pathfinder.j2``, and the receiver carried a second copy of the dish
table that had drifted before), so the directory is treated as a **config
library**: ``/configs`` lists every file with the nodes that render or include
it, ``/configs/edit/<path>`` edits one, the node page's selector (and
``choco config use``) picks which file a node renders, and
``/api/configs[/<path>]`` (``choco config ls|get|put``) is how a file gets
into ``/etc/choco/configs`` without a root shell.  Selecting is a nodes.yaml
edit and so a registry rebuild, with the rebuild's cost: the whole cluster
lands in maintenance.  A library save is validated by rendering every node
that uses the file with the new text overlaid on disk
(``Node.render(overlay=)``) and refused with that node's error if any would
not render; the write is then atomic and dispatched to the sync loop at once
(``Orchestrator.file_written``, which also re-baselines the mtime scan so
choco's own write is not taken for a second, external edit).  Every path from
nodes.yaml or a URL goes through ``state.resolve_config_path`` before it is
joined to anything: relative, plain components (so no ``..``, nothing hidden —
the ``.updatable/`` store is out of reach), a config suffix, not nodes.yaml,
inside the configs directory; a bad ``config:`` value is the node's load
error, which the push guard already respects.

**Upstream pull** (2026-10).  The chord files are kotekan's
``config/chord/*.j2`` and the library's copy fell behind by hand (three
config-only commits on the day this was built, among them the
``num_local_freq`` move out of common.j2 and the drop of keys nothing read).
"Pull chord from GitHub" on ``/configs`` and ``choco config pull [-n]``
(``POST /api/configs/pull``) mirror the directory config.yaml's ``upstream:``
block names (``kotekan/kotekan`` at ``chord``, ``config/chord`` into
``chord/``, every key defaulted; ``enabled: false`` hides it) through
``choco/upstream.py``: the ref is resolved to one commit, the directory is
listed at that commit through the contents API, and each file whose git blob
sha differs from the local file's (``git_blob_sha``, so an unchanged file
costs no download and no write) is fetched from raw.githubusercontent.com by
its *validated* name at that commit and checked against the listing's sha —
the listing's ``download_url`` is never followed, and a name that is not a
plain config file under the mirror directory (a directory, a symlink, a
README) is skipped, reported, and never causes a removal.  The fetched texts
are validated as one set (``library.check_saves``: every node that
renders or includes any of them is rendered with all of them overlaid, an
includer's own new text included) because the files are only consistent
together — the ``num_local_freq`` move was exactly a common.j2 that renders
only beside the new pathfinder.j2 — and a refusal writes nothing.  Local
files the listing no longer has are removed unless a node still renders or
includes them; those are kept and reported, so an upstream rename lands as
an addition the operator can ``config use``, and the next pull removes the
old file (refusing the whole pull would deadlock: ``use`` wants the new file
to exist).  Every write is on disk before the sync loop hears of any of
them, so no node re-renders a half-pulled set.  Unlike a save, the pull puts
the nodes it re-renders in maintenance first (``Orchestrator.set_mode``, the
toggles' path; nodes already paused stay so, and the reply names the ones it paused),
so a pull never restarts anything: the new set is desired state the sync
loop pushes when the operator lifts maintenance, one restart at a time of
their choosing — the three-commit pathfinder update that motivated the pull
would otherwise have restarted all eight cx nodes the moment the button was
pressed.
Stateless (no clone, nothing cached) and anonymous (the repository is
public; a pull costs two requests plus one per changed file against the
60/hour limit).

## Jinja2 rendering

all config files (both `.yaml` and `.j2`) are rendered through Jinja2 using
shared variables from `vars.yaml`, then sent to kotekan as JSON.  A file may
``{% include %}`` others: names resolve against the file's own directory first
and the configs root second (``Node._search_dirs``), which is where kotekan's
own loader (``python/kotekan/config.py``, ``tools/j2lint.py``) roots, so the
same files render in both trees and ``kotekan -c config/chord/pathfinder.j2``
on a node agrees with what choco pushes.  Rendering is still from *text*
(``Environment.from_string`` over a ``FileSystemLoader``), so the library
editor, one-offs and the ``/update`` body keep working unchanged; autoescape
is off and undefined variables render empty, as the bare ``jinja2.Template``
this replaced did.  The environment is Jinja2's
``ImmutableSandboxedEnvironment`` (2026-11-12): config text comes from the
library editor, a GitHub pull and loopback API callers, and an unsandboxed
template is Python (``cycler.__init__.__globals__`` reaches ``os``) in the
daemon's process.  The sandbox refuses underscore attributes and mutating
methods, which no library file uses; the eight cx nodes and recv1 rendered
identically under both environments when it went in.  After every load the include closure is recorded on the
node (``Node.dependencies``, static analysis via ``jinja2.meta``, nested
includes followed, a missing include recorded where the loader would look so
its creation reloads), and ``Orchestrator.on_file_changed`` re-renders exactly
the nodes whose own file or dependency changed — not the fleet, and not a
file nobody uses.  A render-identical refactor is the acceptance test for
splitting a config this way: kotekan's ``tools/j2diff.py`` renders two
templates as kotekan does and diffs the parsed dicts (duplicate keys
rejected), and the first node moved onto a shared file must show no drift.

## Config drift detection

fetches the running config via `GET /config` and compares it against the
desired config; `strip_updatable_values` ignores updatable blocks for the
base-drift comparison, and `_sync_updatable` separately re-pushes stored
updatable values that differ from the live config.  This drift path is also
the delivery guarantee for job pushes (bffs flags, EOP tables, calibration
gains): a node that is down when a group update lands keeps the values as on-
disk desired state and catches up on the first successful poll after it
returns — no job-side re-send needed (an unreachable node's checks back off
towards ``sync.max_retry_interval``, default 60 s, so "first poll after it
returns" can be up to that far behind the return)

"Differ" is ``state.runs_value``, for the sync and the panel alike.
kotekan moves a ``valid_at_time_ns`` its clock has passed, 0 included, to
the next whole 5 s, so a stored switch with a passed time never comes
back as sent.  Exact equality then re-pushed every poll: on 2026-11-24
djgormley's DTV mask schedule (``choco set`` every 10 min, 20 s ahead)
was held by the maintenance after a choco restart, and once lifted
choco POSTed ``/dtv_mask_enabled`` to all eight nodes every 10 s until
the next switch.  A passed desired time is therefore met by any live
time at or after it, the other fields equal; a time still ahead, which
kotekan keeps, must be equal.

Since 2026-11-05 the worker keeps what it compared: ``Node.live_base`` (the
live config without its updatable values, at every read, maintenance's
30 s read included) and ``Node.live_differs`` (against ``rendered_base``,
recomputed by ``compare_live`` when either side changes, so a library
edit in maintenance shows at once).  ``_sync`` restarts on
``live_differs``, and ``updatable.node_states`` turns the same facts, with
the panel's per-endpoint cells, into the dashboard's Config and Updatable
states (user: three statuses — the process, the main config, the updatable
config; until then one Status tag and a muted error line carried all
three).  In normal mode both states self-heal within a poll, so they earn
their keep in maintenance (what lifting would restart or push), in
development (an endpoint the running config lacks) and on a failed push.

## One worker greenlet per node

every ``Node`` has exactly one owner (``sync.NodeWorker``) that drains its
queue and reconciles, so per-node operations are serialized by construction
(no queue locks, no ``SYNCING`` re-entry guard) and each node carries visible
worker state: a ``WorkerPhase`` (idle / down / draining / probing / queued-
for-push / pushing / awaiting-idle / handover), consecutive-failure count, last cycle
duration and next check time, surfaced per node in ``/api/nodes/status`` as
``worker``.  Submissions wake the owner (``Orchestrator._enqueue``), so a
queued change is picked up immediately rather than on the next scheduled
check; the wake protocol clears the event *before* testing the queue and
nothing between the clear and the wait yields to the hub, which is what makes
a lost wakeup unrepresentable — do not add yielding calls (logging to a socket
handler included) to that window.  Each worker schedules its own drift check:
every ``sync.poll_interval`` while the node answers, doubling toward
``sync.max_retry_interval`` (default 60 s) while it is unreachable, so dead
nodes stop consuming request timeouts at full cadence.  Restart concurrency is
bounded separately by ``sync.max_concurrent_pushes`` (the deprecated
``sync.num_workers`` is read as its alias with a warning): polling parallelism
scales with the cluster, but only that many kill→start sequences run at once.
Workers are never force-killed — ``stop()`` is a flag plus a wake, and an in-
flight cycle (a restart especially) always completes first, so a registry
reload cannot strand a node between ``/kill`` and ``/start``;
``apply_nodes_update`` stops the old workers, reloads, runs state discovery,
then spawns the new set (discovery before spawn, same order as startup, so
first cycles act on observed state).  Each new worker is handed the retired
worker for its key and joins it before its own first cycle (phase
``handover``), so a restart still in flight on the old ``Node`` object and the
replacement's first probe never overlap on one kotekan; the join lives in the
worker rather than in ``apply_nodes_update`` so a web save does not block on a
restart cycle.  After the reload, ``apply_nodes_update`` re-baselines the
mtime scan on what it just read, so choco's own ``nodes.yaml`` write is not
taken for an external edit on the next tick — that would rebuild a second time
and re-engage maintenance under an operator who had just switched it off.
Every path through ``NodeWorker._sync`` leaves
``node.status`` reflecting that cycle's probe — the load-error early-returns
included — because the worker reads it afterwards to distinguish "node
answered" (normal cadence) from "unreachable" (back off); a reachable node
with a broken config file therefore keeps fresh status and normal cadence
rather than masquerading as down.

kotekan builds since #1851 answer ``/start`` before the pipeline is built, so
after a push the worker reads ``/status`` once more and shows ``starting``
until it runs.  A config that fails while it is built ends the process with no
reply to choco: a node that goes from ``starting`` to down or idle carries
"kotekan stopped while starting" as its error until a start succeeds.

## No inotify, no WebSockets

both "live" mechanisms ride the existing poll cadence instead of a second
event transport. Local config edits are detected by an mtime scan
(``Orchestrator.check_config_files``, run each sync tick; stat-ing the config
dir is cheap, works on NFS, and needs no watcher thread). Browser freshness
comes from htmx polling partial templates (dashboard table every 2 s, node
status on the edit page every 0.5 s, service-page status blocks every 5 s,
services strip and landing service table every 30 s) — the underlying data is
only as fresh as each node's sync check anyway (``poll_interval`` while
reachable, backed off toward ``max_retry_interval`` while down), so push added
no real latency benefit. htmx is also the *write* transport where a full-page
reload would lose the operator's place (the PDB grid: ``hx-post`` + a morph
swap of the same partial the poll targets), so those actions never round-trip
through a redirect either. UI assets (pico.css, htmx, idiomorph, Sortable) are
vendored in `choco/static/` so the UI works without internet access.

## Started / idle

each node has a ``started`` boolean representing the desired runtime state.
``nodes.yaml``'s ``started`` field is read as the pre-discovery default, but
at startup ``Orchestrator.discover_node_states()`` probes every node in
parallel and overwrites ``node.started`` from the actual runtime state
(STARTED → ``True``; IDLE / DOWN / UNKNOWN / unreachable → ``False``, i.e.
idle is the default whenever the probe doesn't clearly say "running"). The
same discovery pass also runs from ``Orchestrator.apply_nodes_update`` after
every ``nodes.yaml`` save / file-watcher reload, so registry rebuilds preserve
runtime state in the same way startup does. When ``started=False``, the sync
loop will kill kotekan if found running and will never start it or push
updatable configs (subject to the maintenance gate below). Config changes are
still tracked on disk. Until 2026-12 the runtime toggles were ephemeral (lost
on choco restart; the next startup re-discovered); a node restored to normal
now takes its stored ``started`` instead, and discovery leaves a ``started``
that the restore or an operator has already set (see "The modes across a
restart").

## Maintenance mode

each node has a ``mode`` (``state.Mode``: normal, maintenance or
development; maintenance at registry construction — the 2026-11-05
``Node modes`` section below has the third mode, and "The modes across a
restart" how the mode outlives a restart of choco since 2026-12).
``node.maintenance`` is the mode read as a boolean.  Because
``Registry.reload`` is what puts every node in maintenance, every
``/nodes/edit`` save / file-watcher reload lands the
entire cluster back in maintenance — the registry edit becomes an
automatic pause; so did every start of choco until 2026-12. In maintenance, every
REST call that mutates the node is blocked: ``Node.push_updatable``,
``Node.start``, **and** ``Node.kill`` log and return ``False``, and
``NodeWorker._sync`` short-circuits before reaching them (including the
kill-on-not-started branch). Polling, status display, version reads, and
config-file writes are unaffected — the rule is "no REST writes", and
``started=False`` is no longer enforced while a node is paused.  A paused
node's live ``/config`` is still read, every ``LIVE_READ_MAINTENANCE_S``
(30 s) rather than every cycle, for the X-engine page's updatable panel
(2026-11-05): the worker keeps only its updatable blocks
(``node.live_updatable``, ``live_read_at``; ``NodeWorker._note_live``, which
the drift check's own read feeds outside maintenance).  The panel is how an
operator sees, before lifting maintenance, which stored values the node does
not run yet; the paused kotekan is often someone else's (in 2026-11 kvand's
gnss-node on port 12048), so the read is spaced out rather than every 5 s.
The config is ~380 kB on a cx node. The controls live
in ``web.py`` (per-node ``/nodes/set-mode/<mode>/<key>``, group
``/nodes/set-mode-group/<group>/<mode>``, all ``/nodes/set-mode-all/<mode>``,
where ``normal`` lifts; JSON API ``set_maintenance`` and ``set_mode``)
and templates ``_mode_control.html`` and the ``mode_ctl`` macro in
``_service_macros.html``; the look is in [ui.md](ui.md) ("Controls are not
status").  Until 2026-11-05 this was a two-state switch mirrored against
the started one (maintenance = thumb left) in an amber/blue pair; the
three-button control kept the colours.  The ``Node`` ``mode`` kwarg
defaults to normal so direct test instantiation stays in normal mode;
``Registry.reload`` is what forces maintenance for production.

## Node modes (2026-11-05)

The third mode, **development**, exists because the pathfinder's X-engines
spent 2026-10/11 running a developer's own kotekan (kvand's
``gnss-node.service``, started by hand on port 12048), in maintenance so
that choco would not restart them onto the library.  Maintenance also
stopped every updatable push, so the bffs flags and the EOP table never
reached those nodes; the developer worked around it with two crons on the
gnss VM that read bffs's ``state.json`` over ssh and POSTed the list
themselves.  Development is that relay inside choco: the worker never
starts or kills the node and ignores its config file, reads ``/config``
every poll, and pushes the stored updatable values the running config can
take.

**One definition of what is pushed.**  ``Node.desired_updatable(live)`` is
what the worker pushes and what the X-engine panel shows as desired, per
mode: in normal the stored value merged over the file's block (the merge
``desired_config`` makes before a ``/start``), for endpoints the file
renders; in development the stored value merged over the *running* block,
for endpoints the running config has whose fields the stored value does not
exceed, each of the running field's type (``state.fits_block``).  The
second condition exists because kotekan's ``configUpdater`` refuses a POST
with a key the block lacks, a key missing, or a changed type — an integer
for a float included — (400, no FATAL), so such a push would fail every
5 s for the life of the run; the panel names the mismatch instead.  Only stored values are ever
pushed, so a library default a developer's config also has
(``rfi_first_stage_enabled``, ``dtv_*``) is left as the developer set it.

**Transitions.**  Any mode may enter maintenance (bulk ▼ is the stop
button and takes development nodes too) or development.  Normal is
refused from development, and to a declared development node in any mode
(``Node.refusal``, the one statement of the rule; ``Orchestrator.set_mode``,
all or none, asks it; the mode control shows every mode, a refused one
greyed with the reason in its tooltip, ``Node.refused_modes`` — until
2026-11-05 it offered only ``Node.open_modes``, and the button that
vanished read as a bug):
normal restarts the developer's kotekan onto
the library within a poll, so a node leaves development into maintenance
and the operator lifts that knowing what it starts, and a declared node
returns to production by a nodes.yaml edit.  Lifting (the group control's
normal, ``set_maintenance: false``, ``maint off``; ``Orchestrator.lift``)
returns each node in maintenance to its *resting* mode and leaves the
others alone.  A base config or resync queued for a node in development
is recorded, like one queued in maintenance, and applied when the node is
back in normal mode.

## The modes across a restart (2026-12-10)

Until 2026-12 the mode was never persisted: every start of choco put the
cluster in maintenance ("a fresh choco writes nothing before the operator
looks") and took ``started`` from one probe of each kotekan.  That is a pause
nobody asked for whenever choco restarts unattended, and it did not lift
itself:

- 2026-11-24: a schedule of ``choco set`` calls was held by the maintenance
  after a restart (see the drift section).
- 2026-12-10 06:44 UTC: recv1's kotekan exited on a ConfigTracker FATAL (by
  design) and came back waiting for ``/start``.  22 s later the choco VM's
  unattended upgrade restarted ``choco.service``.  Discovery found recv1
  idle, so ``started`` became false, and the node was in maintenance besides.
  Nothing started it for 5.5 h.  The other order fails the same way: after
  any unattended restart, the next FATAL of a node is not recovered.  choco
  was restarted at that hour on 12-03, 12-05 and 12-09 as well.

Now each node's mode and ``started`` are written to
``<state_dir>/server/node_state.json`` at every change (``set_started``,
``set_mode``, ``lift``, a registry rebuild, the hold below; the whole file
each time, about a kilobyte) and ``Orchestrator.restore_node_state`` reads
it once.  A node the file has no usable entry for, or a mode now refused
(``Node.refusal``), leaves the node in maintenance, which is the old
behaviour and what a first start does.  ``started`` is restored only with
normal mode: the other modes do not enforce it, and for them what kotekan is
doing is the better guide when the operator later lifts.  A registry rebuild
is still a pause, and is saved as one, before its discovery as well as
after: discovery can take a request timeout, and a choco that died in it
would otherwise come back with the modes from before the rebuild.

**The file has one owner** (``sync.NodeStateFile``), and four rules that a
review of the first version (1b739c9, never deployed) found missing:

- *It never says less paused than choco is.*  A start of choco acts on the
  file, so a stale one can undo a pause: a write that failed after an
  operator's "maintenance" left the older "normal" on disk.  A failed write
  now removes the file, or empties it where only the directory refuses (no
  file, or one that does not parse: every node starts in maintenance),
  sets ``Orchestrator.state_unsaved`` (``choco_node_state_unsaved`` on
  ``/metrics``) and is tried again every tick.  The write is fsynced, file
  and directory.  What is left is a filesystem that takes no change at all
  (read-only after a disk error): the old file stays and a restart would
  restore it.  choco cannot repair that from inside; it logs it, and the
  metric is the alert.  No failure of the file is raised into the sync
  loop, a value json cannot write included (nodes.yaml may give a host
  that parses as a date): the save runs in ``run`` before the workers
  exist and in a rebuild between stopping and respawning them.
- *An entry belongs to a kotekan and a file.*  Each entry carries the
  node's host, port and config file, and is used only for a node nodes.yaml
  still describes that way.  A nodes.yaml edit made while choco runs pauses
  the cluster; the same edit made while it is down must not hand one
  node's mode to another kotekan under the same key.  A digest of
  nodes.yaml was the alternative: it cannot be taken consistently with the
  registry in memory (the scan sees an edit up to a tick late), and the
  per-node fields come from the ``Node`` objects themselves.
- *Nothing is written before the file was read.*  The registry is built
  all-maintenance, so a save before the restore would replace the last
  run's modes with a pause.  ``restore_node_state`` runs once, whoever
  calls first: ``run``, or any method that writes a mode or ``started``.
  The first version relied on ``run`` being the first greenlet spawned.
- *The file follows the registry.*  ``run`` saves after discovery, so a
  node that was not restored is on disk as maintenance with its present
  host and file, not as its old entry.

The file has no age: one from a month ago is obeyed like one from a minute
ago, because nothing may have changed in a month.  The case this gets wrong
is a rollback to code from before 2026-12-10, which ignores the file and
does not keep it current: remove the file when rolling back.  An age limit
was not built; it would also pause the cluster after a long power-down
(user, 12-10: unattended start is wanted).

The format has a version; a file of another version, or of the unversioned
layout of 1b739c9, is not used.  A second choco on the same state directory
would restore, and overwrite, the first one's modes; the owner takes a
lock file there and logs when it is held, nothing more (user, 12-10: there
is no second choco on that machine).

**``started`` has one writer at a time.**  Discovery's probes yield, so an
operator's call (or the restore) can set ``started`` while one is out;
the probe then overwrote it, with "idle" when the node was down.
``Node.started_set`` records that something has decided the flag, and
discovery fills in only what nothing has.

**What the old rule was for is kept by a narrower one.**  A start of choco
may render a file differently from the process before it (a deploy), or find
a kotekan someone started by hand while it was away.  So a node restored to
normal is marked (``Node.restored``) until choco has had one look at it that
can tell, and while it is marked choco does not kill its kotekan:

- Before each ``/kill`` the loop sends, the worker asks
  ``NodeWorker._hold_restored``, which puts a marked node in maintenance
  instead (``Orchestrator.hold``; logged, saved, and the reason kept on
  ``Node.hold``).  There are three such places: a kotekan running that is
  set idle, drift of the live config from the file's, and the push's own
  probe finding a kotekan running that was idle a moment before (the push
  can wait minutes for its turn).  ``Node.kill`` refuses a marked node as
  well, as it refuses one in maintenance, so a kill added later without
  the question sends nothing.
- The mark ends where the worker sees the node as choco wants it: idle
  when set idle, running its file's config, or just started by choco's own
  ``/start``.  A cycle that cannot tell (the node down or starting, its
  ``/config`` unread, its file not rendering) leaves it, for however long:
  a node that is down for a week when choco restarts still gets its one
  look.  A timer was considered and not built: it would end the guard for
  exactly the nodes choco has not seen.
- An operator's order ends it too: a re-push or a base config submitted
  for the node (``RESYNC``, ``BASE_CONFIG``), and a mode or ``started``
  that *changes*.  A library save is not such an order: it reaches the
  node as a ``POLL``, and a marked node that then drifts is held.  A call that repeats the present
  value (a second ``choco start``, a schedule that sets what is set) is
  not an order to restart and leaves the mark; in the first version it
  cleared it.  Setting a marked node idle therefore kills its kotekan at
  the next look (user, 12-10: an explicit change wins).
- A hold is visible: ``held: <reason>`` under the node's status, ``hold``
  in ``/api/nodes/status``, ``choco_nodes_held`` on ``/metrics``, and the
  reason survives a restart in the state file.  It is dropped when the
  mode next changes, and by a registry rebuild, which pauses every node
  and makes new ``Node`` objects.  A held node is in maintenance like any other, so
  nothing recovers it from a later FATAL until someone lifts it; the
  metric exists so that an alert can say so.

Starting an idle kotekan that was ``started`` disrupts nothing and is not
held; neither are the updatable pushes.  That includes a site power-up:
choco starts every normal, started node as it comes back, unattended (user,
12-10: that is what "as before" means).  Disabling the unattended upgrades
on the choco VM was the alternative considered: it removes one cause of
restarts (deploys and reboots remain) and costs the security updates of a
host that is reachable from outside.

**The resting mode is in nodes.yaml** (``development: true``,
``Node.rest_mode``) because without it a lift cannot know which nodes were
a developer's: after every registry save (and, until 2026-12, every choco
restart) the operator lifts maintenance on the fleet, and that lift would
have started the library on the developer's node.  Reload still puts every
node in maintenance; the declaration only decides where the lift lands.  Runtime development on
an undeclared node (a temporary handover) is allowed; it lasts until the
next registry rebuild.

**Pauses skip development nodes.**  A pull, a config selection and the
pointing job's write put the nodes a file re-renders in maintenance so the
sync loop restarts nothing; a development node is never restarted and does
not run the library, and pausing it would stop the relay development is
for, so only normal nodes are paused (``library.pause_normal``, for the
pull and ``PUT /api/configs/<name>`` alike; ``held`` in the reply names
the rest with their mode).  "Which blocks a stored value merges over" is
stated once, ``Node.updatable_base`` (the file's blocks, found once per
render as ``Node.rendered_blocks``; in development the running config's
as last read), and ``desired_updatable``, the panel's ``desired_blocks``
and ``endpoint_block`` are built from it.

## Bulk edits from the updatable panel (2026-11-05)

The X-engine page's panel got a **Set** column: on / off for a switch,
edit (a JSON form) for any endpoint a job does not own, library to drop
the overrides.  ``POST /nodes/updatable/<endpoint>`` is one queue item per
node, never a direct POST to kotekan: the value becomes that node's stored
override (``.updatable/<node>.json``) and the sync loop pushes it where the
mode allows, so a node in maintenance stores it and runs it when lifted, a
node that is down catches up, and the Live tags show it land — the same
path a job's push takes.  The scope is every node that *has* the endpoint,
decided per node by ``updatable.endpoint_block``: the file's block in
normal mode and maintenance, the running config's in development; a node
whose block cannot take the value's fields (``state.fits_block``) is
skipped and named, which is what lets one switch click serve a fleet of
mixed builds (``valid_at_time_ns: 0`` rides along only where the block has
it).  **library** is ``ChangeItem(UPDATABLE_CONFIG, values=None)``, which
the drain turns into ``Node.forget_updatable``: the override is gone, so
choco stops enforcing it, and the node keeps the value it runs until it
restarts (the library's value then goes with ``/start``) or another is set
— choco does not push a library value it was not asked to, since the
worker enforces stored values only.  The panel shows the gap honestly
(amber "differs" against the library's value).  A job-owned endpoint has
no control: a hand value would be overwritten on the job's next run, and
bffs has its manual override file for that.  The edit form lives in a
popover marked ``hx-preserve`` so the table's 5 s morph does not reset it
mid-edit, the pattern of the version popover.

## One-off configs

``POST /oneshot/<group>`` and ``POST /oneshot/<group>/<node>`` (body
``{"config_content": ...}``; localhost bypass like ``/update``), plus a
**One-off** control on the node page that posts a library file's path (the
text is read server-side after ``resolve_config_path``), start a supplied
config on nodes that are **in maintenance and idle**
without recording it anywhere: no base file, no ``.updatable`` store, no in-
memory desired state — the only trace is the audit ``logger.warning`` line,
which carries the config's sha256 prefix because nothing else does
(``web._run_oneshot``).  It is a *control* in the FPGA Start/Stop family, not
a change through the queue: in maintenance the worker is read-only, so there
is nothing for a direct ``/start`` to collide with, and a synchronous per-node
result (``started`` / ``skipped`` with reasons; 400 unrenderable, 409 nothing
started, else 200) beats an async "queued".  Both preconditions are checked
per node against a **fresh probe**, not the cached status: maintenance because
outside it the next poll sees base drift and restarts the node onto its
recorded config within a poll interval (so lifting maintenance later *reverts*
a one-off — it is scoped to the maintenance window by construction), and IDLE
because a one-off never kills.  The fan-out is spawn-and-join like discovery,
not bounded by the restart semaphore (no kill, nothing disruptive to bound);
each started node gets a ``POLL`` item so its worker observes the new state
now, and the route never sets ``node.status`` itself — if kotekan accepted the
POST but the pipeline failed to come up, the poll is what tells the truth.
``Node.start(..., override_maintenance=True)`` is the one hole in the
maintenance guard, named for the guard it steps past; the sync loop never
passes it.  The posted text is rendered exactly as supplied — stored updatable
overrides are *not* merged in (paste them if wanted) — and since YAML is a
superset of JSON a script can post the output of ``/api/config/<group>`` back
as text.  Getting a *running* node idle inside maintenance has no choco path
(toggle started off, lift maintenance briefly so the loop kills it, re-enter,
post); a manual kill control is the obvious follow-up if that is felt.

## JSON API for updates

`POST /update/<group>` and `POST /update/<group>/<node>` accept JSON to queue
base-config, updatable-config, or started-state changes; the web UI also
submits through the queue, and the ``set_started`` / ``set_maintenance`` /
``set_mode`` actions enqueue a ``POLL`` so the worker acts now, as the
dashboard controls do (the CLI bullet has the history)

## Config-load resilience

broken files do not crash startup. YAML parsing uses libyaml's ``CSafeLoader``
when available (``state._yaml_load``; same safe subset and ``yaml.YAMLError``
subclasses, ~7× faster, and — unlike the pure-Python parser, which raises
``RecursionError`` past ~500 nesting levels — it cannot throw a
non-``YAMLError`` that would escape the guards below). ``Registry.reload``
catches errors from each per-file load (``nodes.yaml``, ``vars.yaml``, every
base config, every ``.updatable/*.json``), logs the full path, and continues.
Per-node failures populate ``Node._base_load_error`` /
``Node._updatable_load_error`` (combined into the ``Node.load_error``
property). The sync loop **refuses to push** to a node whose ``load_error`` is
set — ``desired_config`` would be incomplete (e.g. updatable overrides
silently missing) and pushing it could regress kotekan's runtime state.
Successful ``load_config`` / ``load_updatable`` clear their own slot;
``save_base`` / ``save_updatable`` clear theirs too (and ``save_updatable``
logs a WARNING when overwriting a previously-unreadable file). Stopped nodes
still get ``/kill`` regardless — load errors don't override the user's stop
intent.

## No /stop endpoint

kotekan's ``/stop`` endpoint is unreliable. All stopping is done via
``/kill``, which terminates the process; the daemon restarts it into a stopped
(idle) state. The ``Node.stop()`` method has been removed.  A ``/kill`` that
fails in transport leaves the node reporting the probe's status (still
running) with an error, not an assumed idle; the next poll retries it.

## Kotekan managed by Ansible

choco does not deploy, build, or restart kotekan on nodes. That is handled
entirely by Ansible. choco only monitors nodes and pushes config updates via
the REST API.
