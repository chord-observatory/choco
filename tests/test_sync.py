"""Tests for the queue-based sync system."""

import copy
import json
import os
import time

import gevent
import pytest
import responses
from unittest.mock import MagicMock

import yaml

from choco import sync
from choco.state import Mode, Registry, Node, NodeStatus
from choco.sync import (
    ChangeType, ChangeItem, Orchestrator, NodeWorker, WorkerPhase,
)


@pytest.fixture
def registry(configs_dir):
    reg = Registry(configs_dir)
    # Registry constructs nodes in maintenance mode; flip back to normal
    # for tests that exercise the push paths.  Mode-specific tests set
    # ``node.mode`` explicitly.
    for node in reg.nodes.values():
        node.mode = Mode.NORMAL
    return reg


@pytest.fixture
def orchestrator(registry):
    return Orchestrator(registry, poll_interval=1, max_concurrent_pushes=2)


class TestNodeQueue:
    def test_put_and_pop(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        item = ChangeItem(type=ChangeType.POLL)
        node.queue_put(item)
        assert not node.queue_empty
        assert node.queue_pop() is item
        assert node.queue_empty

    def test_pop_empty(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        assert node.queue_pop() is None

    def test_fifo_order(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        items = [
            ChangeItem(type=ChangeType.POLL),
            ChangeItem(type=ChangeType.RESYNC),
            ChangeItem(type=ChangeType.POLL),
        ]
        for item in items:
            node.queue_put(item)
        for expected in items:
            assert node.queue_pop() is expected

    def test_queue_depth(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        assert node.queue_depth == 0
        node.queue_put(ChangeItem(type=ChangeType.POLL))
        assert node.queue_depth == 1
        node.queue_pop()
        assert node.queue_depth == 0


class TestSubmissions:
    """The orchestrator's serialized submit entry point."""

    def test_submit_node(self, orchestrator):
        item = ChangeItem(type=ChangeType.POLL)
        orchestrator.submit_node("cx/cx1", item)

        cx1 = orchestrator.registry.get_node("cx/cx1")
        cx2 = orchestrator.registry.get_node("cx/cx2")
        recv1 = orchestrator.registry.get_node("recv/recv1")
        assert cx1.queue_pop() is item
        assert cx2.queue_empty
        assert recv1.queue_empty

    def test_submit_node_unknown_key(self, orchestrator):
        item = ChangeItem(type=ChangeType.POLL)
        orchestrator.submit_node("nonexistent/node", item)  # should not raise

    def test_submit_node_preserves_payload(self, orchestrator):
        orchestrator.submit_node("cx/cx1", ChangeItem(
            type=ChangeType.UPDATABLE_CONFIG,
            endpoint="updatable_config/gains", values={"start_time": 100},
        ))
        item = orchestrator.registry.get_node("cx/cx1").queue_pop()
        assert item.type == ChangeType.UPDATABLE_CONFIG
        assert item.endpoint == "updatable_config/gains"
        assert item.values == {"start_time": 100}

    def test_submit_all(self, orchestrator):
        orchestrator.submit_all(
            ChangeItem(type=ChangeType.POLL),
        )
        for node in orchestrator.registry.nodes.values():
            assert not node.queue_empty


class TestProcessNode:
    def test_poll_node_down(self, orchestrator):
        """POLL item for an unreachable node sets status to DOWN."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        node.get_status = MagicMock(return_value=NodeStatus.DOWN)

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        assert node.status == NodeStatus.DOWN
        assert node.error == "Unreachable"

    def test_poll_node_up_no_drift(self, orchestrator):
        """POLL item for a node with matching config sets status to UP."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        rendered = node.rendered_config

        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_config = MagicMock(return_value=rendered)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        assert node.status == NodeStatus.STARTED

    def test_poll_node_starting_waits(self, orchestrator):
        """A kotekan building its pipeline is left alone: no config read,
        no push, no kill, whatever the file says or the mode is."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        node.get_status = MagicMock(return_value=NodeStatus.STARTING)
        node.get_version_info = MagicMock(return_value={})
        node.get_config = MagicMock(return_value={"wrong": "config"})
        node.kill, node.start, node.push_updatable = MagicMock(), MagicMock(), MagicMock()
        for mode in (Mode.NORMAL, Mode.DEVELOPMENT, Mode.MAINTENANCE):
            node.mode = mode
            node.queue_put(ChangeItem(type=ChangeType.POLL))
            NodeWorker(node, orchestrator).process()
            assert node.status == NodeStatus.STARTING and node.error is None
        node.started = False
        node.mode = Mode.NORMAL
        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()
        assert node.status == NodeStatus.STARTING
        node.get_config.assert_not_called()
        node.kill.assert_not_called()
        node.start.assert_not_called()
        node.push_updatable.assert_not_called()

    def test_failed_start_is_reported(self, orchestrator):
        """/start answers before the pipeline is built.  A kotekan that then
        goes away, or is back idle, is reported until a start succeeds."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        node.get_version_info = MagicMock(return_value={})
        node.get_config = MagicMock(return_value=None)
        node.start = MagicMock(return_value=True)
        worker = NodeWorker(node, orchestrator)

        def cycle(*probes):
            node.get_status = MagicMock(side_effect=probes)
            worker.process()
            return node.status, node.error

        idle, starting, down = NodeStatus.IDLE, NodeStatus.STARTING, NodeStatus.DOWN
        failed = sync.START_FAILED
        assert cycle(down) == (down, "Unreachable")
        # The cycle's probe, the push's, and the one after /start
        assert cycle(idle, idle, starting) == (starting, None)
        assert cycle(down) == (down, failed)
        assert cycle(down) == (down, failed)
        assert cycle(idle, idle, starting) == (starting, failed)
        assert cycle(starting) == (starting, failed)
        # systemd had it back between two polls
        assert cycle(idle, idle, starting) == (starting, failed)
        node.get_config.return_value = node.desired_config
        assert cycle(NodeStatus.STARTED) == (NodeStatus.STARTED, None)
        assert cycle(down) == (down, "Unreachable")

    def test_poll_node_drift_triggers_push(self, orchestrator):
        """POLL detects drift and pushes config (kill -> start)."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True

        node.get_status = MagicMock(side_effect=[
            NodeStatus.STARTED,      # _sync probe
            NodeStatus.STARTED,      # _push_config probe (not idle, so kill)
            NodeStatus.IDLE,    # wait loop
            NodeStatus.IDLE,    # post-loop check
            NodeStatus.STARTED,   # after /start
        ])
        node.get_config = MagicMock(return_value={"wrong": "config"})
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock(return_value=True)

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_called_once()
        node.start.assert_called_once()
        assert node.status == NodeStatus.STARTED

    def test_base_config_change_forces_restart(self, orchestrator):
        """BASE_CONFIG item writes to disk and triggers restart."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        desired_after = {"num_elements": 512}

        node.get_status = MagicMock(side_effect=[
            NodeStatus.STARTED,      # _sync probe
            NodeStatus.STARTED,      # _push_config probe (not idle, so kill)
            NodeStatus.IDLE,    # wait loop check
            NodeStatus.IDLE,    # post-loop check
            NodeStatus.STARTED,   # after /start
        ])
        node.get_config = MagicMock(return_value=desired_after)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock(return_value=True)

        node.queue_put(ChangeItem(
            type=ChangeType.BASE_CONFIG,
            config_content="num_elements: 512\n",
        ))
        NodeWorker(node, orchestrator).process()

        # Config was written to disk
        assert node.rendered_config == desired_after
        # And kotekan was restarted
        node.kill.assert_called_once()
        node.start.assert_called_once()

    def test_updatable_only_no_restart(self, orchestrator):
        """UPDATABLE_CONFIG item saves to store and syncs without restart."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        rendered = node.rendered_config

        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_config = MagicMock(return_value=rendered)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock()
        node.push_updatable = MagicMock(return_value=True)

        node.queue_put(ChangeItem(
            type=ChangeType.UPDATABLE_CONFIG,
            endpoint="updatable_config/gains",
            values={"start_time": 100},
        ))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_not_called()
        assert node.status == NodeStatus.STARTED
        assert node.updatable_config == {
            "updatable_config/gains": {"start_time": 100}
        }

    def test_stale_updatable_not_pushed(self, orchestrator):
        """Stored updatable endpoint removed from base config is not pushed."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        rendered = node.rendered_config

        # Store an updatable override for an endpoint not in the base config.
        node.save_updatable("updatable_config/removed", {"val": 1})

        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_config = MagicMock(return_value=rendered)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.push_updatable = MagicMock(return_value=True)

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.push_updatable.assert_not_called()

    def test_resync_forces_restart(self, orchestrator):
        """RESYNC item forces a restart even with no config changes."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        rendered = node.rendered_config

        node.get_status = MagicMock(side_effect=[
            NodeStatus.STARTED,      # _sync probe
            NodeStatus.STARTED,      # _push_config probe (not idle, so kill)
            NodeStatus.IDLE,    # wait loop check
            NodeStatus.IDLE,    # post-loop check
            NodeStatus.STARTED,   # after /start
        ])
        node.get_config = MagicMock(return_value=rendered)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock(return_value=True)

        node.queue_put(ChangeItem(type=ChangeType.RESYNC))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_called_once()
        node.start.assert_called_once()

    def test_idle_node_started_without_kill(self, orchestrator):
        """An idle node should receive /start directly, no /kill."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True

        node.get_status = MagicMock(side_effect=[
            NodeStatus.IDLE,    # _sync probe
            NodeStatus.IDLE,    # _push_config probe (already idle)
            NodeStatus.STARTED,   # after /start
        ])
        node.get_config = MagicMock(return_value=None)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock()
        node.start = MagicMock(return_value=True)

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_not_called()
        node.start.assert_called_once()
        assert node.status == NodeStatus.STARTED

    def test_multiple_items_batched(self, orchestrator):
        """Multiple items are drained before a single sync."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True

        node.get_status = MagicMock(side_effect=[
            NodeStatus.STARTED,      # _sync probe
            NodeStatus.STARTED,      # _push_config probe (not idle, so kill)
            NodeStatus.IDLE,    # wait loop check
            NodeStatus.IDLE,    # post-loop check
            NodeStatus.STARTED,   # after /start
        ])
        node.get_config = MagicMock(return_value={"wrong": "config"})
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock(return_value=True)

        node.queue_put(ChangeItem(
            type=ChangeType.BASE_CONFIG,
            config_content="num_elements: 256\n",
        ))
        node.queue_put(ChangeItem(type=ChangeType.POLL))

        NodeWorker(node, orchestrator).process()

        assert node.rendered_config == {"num_elements": 256}
        node.kill.assert_called_once()
        node.start.assert_called_once()

    def test_stopped_node_kills_running_kotekan(self, orchestrator):
        """A node with started=False kills kotekan if it is running."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = False

        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock()

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_called_once()
        node.start.assert_not_called()
        assert node.status == NodeStatus.IDLE

    def test_stopped_node_failed_kill_is_not_reported_idle(self, orchestrator):
        """If /kill fails kotekan is still running: report the probe, not IDLE."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = False

        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock(return_value=False)
        node.start = MagicMock()

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_called_once()
        node.start.assert_not_called()
        assert node.status == NodeStatus.STARTED
        assert "kill" in node.error

    def test_stopped_node_leaves_idle_alone(self, orchestrator):
        """A node with started=False does nothing if already idle."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = False

        node.get_status = MagicMock(return_value=NodeStatus.IDLE)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock()
        node.start = MagicMock()

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_not_called()
        node.start.assert_not_called()
        assert node.status == NodeStatus.IDLE

    def test_stopped_node_does_not_push_updatable(self, orchestrator):
        """A node with started=False never pushes updatable config."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = False
        node.save_updatable("updatable_config/gains", {"start_time": 100})

        node.get_status = MagicMock(return_value=NodeStatus.IDLE)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.push_updatable = MagicMock()

        node.queue_put(ChangeItem(
            type=ChangeType.UPDATABLE_CONFIG,
            endpoint="updatable_config/gains",
            values={"start_time": 200},
        ))
        NodeWorker(node, orchestrator).process()

        node.push_updatable.assert_not_called()

    def test_stopped_node_down_stays_down(self, orchestrator):
        """A node with started=False that is down stays down."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = False

        node.get_status = MagicMock(return_value=NodeStatus.DOWN)
        node.kill = MagicMock()
        node.start = MagicMock()

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_not_called()
        node.start.assert_not_called()
        assert node.status == NodeStatus.DOWN


# A base config with a bffs-style updatable block, as pushed by the
# bad-feed-flagging job (jobs/bffs) through /update/<group>.
_BFFS_STYLE_CONFIG = """\
num_elements: 2048
updatable_config:
  bad_inputs:
    kotekan_update_endpoint: updatable_config/bad_inputs
    bad_inputs: []
    update_id: initial
    start_time: 0
"""


def _flag_item(bad: list) -> ChangeItem:
    return ChangeItem(
        type=ChangeType.UPDATABLE_CONFIG,
        endpoint="updatable_config/bad_inputs",
        values={"bad_inputs": bad, "update_id": "bffs-1",
                "start_time": 100.0},
    )


class TestDownNodeFlagFanout:
    """A bffs-style group flag update with a node down.

    The down node must not affect its peers, its desired state must
    persist, and it must catch up when it comes back — this is what
    lets bffs POST once to /update/<group> and not care about
    individual node availability.
    """

    def _prep(self, orchestrator, key):
        node = orchestrator.registry.get_node(key)
        node.started = True
        node.save_base(_BFFS_STYLE_CONFIG)
        return node

    def test_down_node_does_not_block_peers(self, orchestrator):
        cx1 = self._prep(orchestrator, "cx/cx1")
        cx2 = self._prep(orchestrator, "cx/cx2")
        cx1.get_status = MagicMock(return_value=NodeStatus.DOWN)
        cx2.get_status = MagicMock(return_value=NodeStatus.STARTED)
        # cx2's live config still carries the default (empty) bad list
        cx2.get_config = MagicMock(return_value=cx2.rendered_config)
        cx2.get_version_info = MagicMock(return_value={})
        cx2.push_updatable = MagicMock(return_value=True)

        for node in orchestrator.registry.in_group("cx"):
            orchestrator.submit_node(node.key, _flag_item(["f9"]))
        NodeWorker(cx1, orchestrator).process()
        NodeWorker(cx2, orchestrator).process()

        # The reachable peer got the flags...
        cx2.push_updatable.assert_called_once()
        endpoint, values = cx2.push_updatable.call_args[0]
        assert endpoint == "/updatable_config/bad_inputs"
        assert values["bad_inputs"] == ["f9"]
        # ...and the down node kept the desired state on disk for later.
        assert cx1.status == NodeStatus.DOWN
        assert cx1.error == "Unreachable"
        stored = cx1.updatable_config["updatable_config/bad_inputs"]
        assert stored["bad_inputs"] == ["f9"]

    def test_recovered_node_catches_up_on_poll(self, orchestrator):
        """Flags stored while a node was down are pushed by the next
        ordinary POLL once it is reachable again — no bffs re-send needed."""
        node = self._prep(orchestrator, "cx/cx1")
        node.save_updatable("updatable_config/bad_inputs",
                            {"bad_inputs": ["f9"], "update_id": "bffs-1",
                             "start_time": 100.0})
        # Back up, still running the stale (empty) bad list.
        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_config = MagicMock(return_value=node.rendered_config)
        node.get_version_info = MagicMock(return_value={})
        node.push_updatable = MagicMock(return_value=True)

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.push_updatable.assert_called_once()
        assert node.push_updatable.call_args[0][1]["bad_inputs"] == ["f9"]

    def test_failed_push_retried_on_next_poll(self, orchestrator):
        """A push that fails (node flapping) is retried by the next POLL,
        because the desired values stay on disk and still read as drift."""
        node = self._prep(orchestrator, "cx/cx1")
        node.save_updatable("updatable_config/bad_inputs",
                            {"bad_inputs": ["f9"], "update_id": "bffs-1",
                             "start_time": 100.0})
        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_config = MagicMock(return_value=node.rendered_config)
        node.get_version_info = MagicMock(return_value={})
        node.push_updatable = MagicMock(side_effect=[False, True])

        for _ in range(2):
            node.queue_put(ChangeItem(type=ChangeType.POLL))
            NodeWorker(node, orchestrator).process()

        assert node.push_updatable.call_count == 2


class TestScheduledSwitch:
    """kotekan moves a ``valid_at_time_ns`` its clock has passed to a time
    just ahead, so the stored value never comes back as sent.  A switch
    stored during maintenance and pushed after its time must be pushed
    once, not at every poll (2026-11-24, /dtv_mask_enabled)."""

    _CONFIG = """\
dtv_mask_enabled:
  kotekan_update_endpoint: json
  enabled: false
  valid_at_time_ns: 0
"""

    def _poll(self, orchestrator, live: dict):
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        node.save_base(self._CONFIG)
        passed = int((time.time() - 60) * 1e9)
        node.save_updatable("dtv_mask_enabled", {"enabled": True, "valid_at_time_ns": passed})
        running = copy.deepcopy(node.rendered_config)
        running["dtv_mask_enabled"].update(
            {k: v if v != "passed" else passed for k, v in live.items()})
        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_config = MagicMock(return_value=running)
        node.get_version_info = MagicMock(return_value={})
        node.push_updatable = MagicMock(return_value=True)
        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()
        return node

    def test_a_moved_time_is_not_drift(self, orchestrator):
        node = self._poll(orchestrator, {"enabled": True,
                                         "valid_at_time_ns": int((time.time() + 3) * 1e9)})
        node.push_updatable.assert_not_called()

    def test_the_switch_not_yet_made_is_pushed(self, orchestrator):
        node = self._poll(orchestrator, {"enabled": False, "valid_at_time_ns": "passed"})
        node.push_updatable.assert_called_once()
        assert node.push_updatable.call_args[0][1]["enabled"] is True


class TestPushBlockedByLoadError:
    """A node with a load_error must never have its config pushed."""

    def _break_updatable(self, configs_dir, group, name):
        path = configs_dir / ".updatable" / group / f"{name}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{not valid json")
        return path

    def _build(self, configs_dir):
        """Registry + Orchestrator with maintenance turned off everywhere."""
        registry = Registry(configs_dir)
        for node in registry.nodes.values():
            node.mode = Mode.NORMAL
        orchestrator = Orchestrator(registry, poll_interval=1, max_concurrent_pushes=2)
        return registry, orchestrator

    def test_drift_does_not_push_when_updatable_broken(self, configs_dir):
        """A node whose updatable JSON failed to load is not /start'd on drift."""
        self._break_updatable(configs_dir, "cx", "cx1")
        registry, orchestrator = self._build(configs_dir)
        node = registry.get_node("cx/cx1")
        node.started = True
        assert node.load_error  # precondition

        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_config = MagicMock(return_value={"wrong": "config"})  # drift
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock(return_value=True)
        node.push_updatable = MagicMock(return_value=True)

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_not_called()
        node.start.assert_not_called()
        node.push_updatable.assert_not_called()
        assert node.error == node.load_error

    def test_idle_node_not_started_when_updatable_broken(self, configs_dir):
        """An idle node with a load_error doesn't get its (incomplete) config pushed."""
        self._break_updatable(configs_dir, "cx", "cx1")
        registry, orchestrator = self._build(configs_dir)
        node = registry.get_node("cx/cx1")
        node.started = True

        node.get_status = MagicMock(return_value=NodeStatus.IDLE)
        node.get_config = MagicMock(return_value=None)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock()
        node.start = MagicMock(return_value=True)

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.start.assert_not_called()
        assert node.error == node.load_error

    def test_stopped_node_still_kills_with_load_error(self, configs_dir):
        """A load_error does not prevent enforcing started=False (kill is safe)."""
        self._break_updatable(configs_dir, "cx", "cx1")
        registry, orchestrator = self._build(configs_dir)
        node = registry.get_node("cx/cx1")
        node.started = False  # user wants it stopped

        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock()

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_called_once()
        node.start.assert_not_called()

    def test_save_updatable_clears_error_and_unblocks_push(self, configs_dir):
        """save_updatable produces a valid file -> load_error clears -> push resumes."""
        self._break_updatable(configs_dir, "cx", "cx1")
        registry, orchestrator = self._build(configs_dir)
        node = registry.get_node("cx/cx1")
        node.started = True
        assert node.load_error

        # Drain queue with a fresh updatable, then poll.  The save replaces
        # the broken file; the subsequent sync should now push.
        node.get_status = MagicMock(side_effect=[
            NodeStatus.IDLE,  # _sync probe
            NodeStatus.IDLE,  # _push_config probe
            NodeStatus.STARTED,   # after /start
        ])
        node.get_config = MagicMock(return_value=None)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock()
        node.start = MagicMock(return_value=True)

        node.queue_put(ChangeItem(
            type=ChangeType.UPDATABLE_CONFIG,
            endpoint="updatable_config/gains",
            values={"start_time": 200},
        ))
        NodeWorker(node, orchestrator).process()

        assert node.load_error is None
        node.start.assert_called_once()

    def test_broken_base_config_blocks_push(self, configs_dir):
        """A broken base config (rendered_config None) blocks pushes via desired-None path."""
        (configs_dir / "cx" / "cx1.yaml").write_text("not_a_mapping")
        registry, orchestrator = self._build(configs_dir)
        node = registry.get_node("cx/cx1")
        node.started = True
        assert node.load_error  # set by load_config

        node.get_status = MagicMock(return_value=NodeStatus.IDLE)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.start = MagicMock(return_value=True)
        node.kill = MagicMock()

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.start.assert_not_called()
        # The specific load_error is surfaced, not the generic "No config file".
        assert node.error == node.load_error


class TestDiscoverNodeStates:
    """On startup, choco preserves each node's actual running state."""

    def test_running_node_marked_started(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = False  # would be the pre-discovery default
        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        orchestrator.discover_node_states()
        assert node.started is True
        assert node.status == NodeStatus.STARTED

    def test_idle_node_marked_stopped(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        node.get_status = MagicMock(return_value=NodeStatus.IDLE)
        orchestrator.discover_node_states()
        assert node.started is False
        assert node.status == NodeStatus.IDLE

    def test_starting_node_marked_started(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = False
        node.get_status = MagicMock(return_value=NodeStatus.STARTING)
        orchestrator.discover_node_states()
        assert node.started is True
        assert node.status == NodeStatus.STARTING

    def test_unreachable_node_defaults_to_stopped(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        node.get_status = MagicMock(return_value=NodeStatus.DOWN)
        orchestrator.discover_node_states()
        assert node.started is False
        # Discovery propagates the probe result to status, not just to
        # started — so the dashboard reflects the real state immediately.
        assert node.status == NodeStatus.DOWN

    def test_discovery_independent_per_node(self, orchestrator):
        cx1 = orchestrator.registry.get_node("cx/cx1")
        cx2 = orchestrator.registry.get_node("cx/cx2")
        recv1 = orchestrator.registry.get_node("recv/recv1")
        cx1.get_status = MagicMock(return_value=NodeStatus.STARTED)
        cx2.get_status = MagicMock(return_value=NodeStatus.IDLE)
        recv1.get_status = MagicMock(return_value=NodeStatus.DOWN)
        orchestrator.discover_node_states()
        assert cx1.started is True
        assert cx2.started is False
        assert recv1.started is False


class TestMaintenanceMode:
    """In maintenance mode the sync loop short-circuits before any push
    (the Node-level no-ops are in test_state)."""

    def test_sync_skips_push_in_maintenance(self, orchestrator):
        """Drift detected but maintenance is on -> no /kill, no /start."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        node.mode = Mode.MAINTENANCE

        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_config = MagicMock(return_value={"wrong": "config"})
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock()
        node.start = MagicMock()
        node.push_updatable = MagicMock()

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_not_called()
        node.start.assert_not_called()
        node.push_updatable.assert_not_called()
        assert node.status == NodeStatus.STARTED

    def test_kill_skipped_in_maintenance(self, orchestrator):
        """started=False + maintenance -> kill is skipped; status reflects probe."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = False
        node.mode = Mode.MAINTENANCE

        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "2024.11"})
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock()

        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()

        node.kill.assert_not_called()
        node.start.assert_not_called()
        # Status reflects actual kotekan state, not the (unenforced) desired state.
        assert node.status == NodeStatus.STARTED

    def test_registry_constructs_nodes_in_maintenance(self, configs_dir):
        """Production-level guarantee: a fresh Registry always starts maintenance-on."""
        registry = Registry(configs_dir)
        for node in registry.nodes.values():
            assert node.maintenance is True

    def test_registry_reads_the_development_declaration(self, configs_dir):
        """nodes.yaml's ``development: true`` is the node's resting mode;
        the registry still builds it in maintenance."""
        path = configs_dir / "nodes.yaml"
        data = yaml.safe_load(path.read_text())
        data["groups"]["cx"]["cx2"]["development"] = True
        path.write_text(yaml.safe_dump(data))
        registry = Registry(configs_dir)
        cx1, cx2 = registry.get_node("cx/cx1"), registry.get_node("cx/cx2")
        assert cx1.mode is Mode.MAINTENANCE and cx2.mode is Mode.MAINTENANCE
        assert (cx1.rest_mode, cx2.rest_mode) == (Mode.NORMAL, Mode.DEVELOPMENT)


class TestDevelopmentMode:
    """In development the worker never starts or kills the node, its
    config file does not matter, and the stored updatable values are
    pushed where the running config can take them."""

    LIVE = {"telescope": {"name": "dev"},
            "updatable_config": {"bad_inputs": {"kotekan_update_endpoint": "json",
                                                "bad_inputs": [], "start_time": 0.0,
                                                "update_id": "initial"}},
            "fringestop_enabled": {"kotekan_update_endpoint": "json", "enabled": False,
                                   "valid_at_time_ns": 0}}
    BFFS = {"bad_inputs": [1, 2], "start_time": 5.0, "update_id": "bffs-5"}

    def _cycle(self, orchestrator, probe=NodeStatus.STARTED, live=...):
        node = orchestrator.registry.get_node("cx/cx1")
        node.mode = Mode.DEVELOPMENT
        node.started = False            # not enforced in development
        node.updatable_config = {
            "updatable_config/bad_inputs": self.BFFS,
            "earth_rotation_data": {"earth_orientation_parameter_table": []},
            "fringestop_enabled": {"enabled": True, "extra": 1}}
        node.get_status = MagicMock(return_value=probe)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "dev"})
        node.get_config = MagicMock(return_value=self.LIVE if live is ... else live)
        node.kill, node.start = MagicMock(), MagicMock()
        node.push_updatable = MagicMock(return_value=True)
        node.queue_put(ChangeItem(type=ChangeType.POLL))
        NodeWorker(node, orchestrator).process()
        return node

    def test_pushes_the_stored_values_the_running_config_can_take(self, orchestrator):
        node = self._cycle(orchestrator)
        node.kill.assert_not_called()
        node.start.assert_not_called()
        # bad_inputs differs and fits; the EOP table is not live; the
        # stored fringestop value has a field the running block lacks.
        node.push_updatable.assert_called_once_with("/updatable_config/bad_inputs", self.BFFS)
        assert node.status == NodeStatus.STARTED and node.error is None
        assert node.live_updatable["fringestop_enabled"] == {"enabled": False, "valid_at_time_ns": 0}

    def test_nothing_to_push_when_the_node_runs_the_values(self, orchestrator):
        live = copy.deepcopy(self.LIVE)
        live["updatable_config"]["bad_inputs"].update(self.BFFS)
        node = self._cycle(orchestrator, live=live)
        node.push_updatable.assert_not_called()
        assert node.status == NodeStatus.STARTED

    def test_a_kotekan_that_is_not_running_is_left_alone(self, orchestrator):
        node = self._cycle(orchestrator, probe=NodeStatus.IDLE)
        node.get_config.assert_not_called()
        node.start.assert_not_called()
        node.push_updatable.assert_not_called()
        assert node.status == NodeStatus.IDLE

    def test_a_failed_config_read_is_indeterminate(self, orchestrator):
        node = self._cycle(orchestrator, live=None)
        node.push_updatable.assert_not_called()
        assert node.status == NodeStatus.UNKNOWN and "remote config" in node.error

    def test_a_corrupt_store_blocks_the_push(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        node._updatable_load_error = "Bad updatable JSON (cx1.json): x"
        node = self._cycle(orchestrator)
        node.get_config.assert_not_called()
        node.push_updatable.assert_not_called()
        assert node.status == NodeStatus.STARTED and "Bad updatable JSON" in node.error

    def test_the_config_file_does_not_matter(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        node.rendered_config, node._base_load_error = None, "render failed"
        node = self._cycle(orchestrator)
        node.push_updatable.assert_called_once()
        assert node.error is None


class TestForgetUpdatable:
    def test_an_item_without_values_drops_the_stored_value(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        node.save_updatable("foo/bar", {"v": 1})
        node.save_updatable("other", {"v": 2})
        node.get_status = MagicMock(return_value=NodeStatus.DOWN)
        node.queue_put(ChangeItem(ChangeType.UPDATABLE_CONFIG, endpoint="foo/bar"))
        NodeWorker(node, orchestrator).process()
        assert node.updatable_config == {"other": {"v": 2}}
        assert yaml.safe_load(node.updatable_path.read_text()) == {"other": {"v": 2}}
        # Nothing stored for it: a no-op, the store untouched.
        assert node.forget_updatable("foo/bar") is False
        assert node.forget_updatable("other") is True
        assert yaml.safe_load(node.updatable_path.read_text()) == {}


class TestSetMode:
    def test_all_or_none_and_a_poll_per_node(self, orchestrator):
        reg = orchestrator.registry
        cx1, cx2 = reg.get_node("cx/cx1"), reg.get_node("cx/cx2")
        cx1.mode = Mode.DEVELOPMENT
        assert orchestrator.set_mode([cx1, cx2], Mode.NORMAL) == [cx1]
        assert cx1.mode is Mode.DEVELOPMENT and cx2.mode is Mode.NORMAL
        assert cx1.queue_empty and cx2.queue_empty
        assert orchestrator.set_mode([cx1, cx2], Mode.MAINTENANCE) == []
        assert cx1.maintenance and cx2.maintenance
        assert [i.type for i in cx1._queue] == [ChangeType.POLL]
        assert [i.type for i in cx2._queue] == [ChangeType.POLL]
        # A declared development node is refused normal from maintenance too.
        cx2.development = True
        assert orchestrator.set_mode([cx1, cx2], Mode.NORMAL) == [cx2]
        assert cx1.maintenance and cx2.maintenance

    def test_maintenance_is_never_refused(self, orchestrator):
        reg = orchestrator.registry
        cx1, cx2 = reg.get_node("cx/cx1"), reg.get_node("cx/cx2")
        cx1.development, cx2.mode = True, Mode.DEVELOPMENT
        assert orchestrator.set_mode([cx1, cx2], Mode.MAINTENANCE) == []
        assert cx1.maintenance and cx2.maintenance
        assert orchestrator.lift([cx1, cx2]) == [cx1, cx2]
        assert cx1.mode is Mode.DEVELOPMENT and cx2.mode is Mode.NORMAL

    def test_lift_returns_each_node_to_its_resting_mode(self, orchestrator):
        reg = orchestrator.registry
        cx1, cx2 = reg.get_node("cx/cx1"), reg.get_node("cx/cx2")
        cx1.development, cx1.mode = True, Mode.MAINTENANCE
        cx2.mode = Mode.MAINTENANCE
        assert orchestrator.lift([cx1, cx2]) == [cx1, cx2]
        assert cx1.mode is Mode.DEVELOPMENT and cx2.mode is Mode.NORMAL
        # A node not in maintenance is left as it is, and not woken.
        cx2.mode = Mode.DEVELOPMENT
        cx2._queue.clear()
        assert orchestrator.lift([cx1, cx2]) == []
        assert cx2.mode is Mode.DEVELOPMENT and cx2.queue_empty


class TestModesAcrossRestart:
    """The modes and ``started`` are saved at each change and restored
    when choco starts; a restored normal node is paused, not killed."""

    HELD = "after a restart of choco, it runs another config than its file renders"

    @pytest.fixture
    def state_file(self, tmp_path):
        return tmp_path / "state" / "server" / "node_state.json"

    def _start(self, configs_dir, state_file, **kw):
        """A choco that has just started: the registry as built (every
        node in maintenance) and the modes restored.  Discovery and the
        workers are the test's to run."""
        orch = Orchestrator(Registry(configs_dir), state_file=lambda: state_file,
                            **{"poll_interval": 1, "restart_timeout": 0.1, **kw})
        orch.restore_node_state()
        return orch

    def _last_run(self, configs_dir, state_file, **nodes):
        """The file as an earlier run of choco left it: each named node
        (``cx_cx1=("normal", True)``) in that mode and ``started``, the
        others in maintenance."""
        orch = self._start(configs_dir, state_file)
        for name, (mode, started) in nodes.items():
            node = orch.registry.get_node(name.replace("_", "/"))
            node.mode, node.started = Mode(mode), started
        orch.save_node_state()

    def _saved(self, state_file):
        return json.loads(state_file.read_text())["nodes"]

    def _entry(self, node, **fields):
        return {"host": node.host, "port": node.port, "config": node.config_filename,
                "mode": "normal", "started": True, "hold": None, **fields}

    def _probe(self, node, status, config=None):
        node.get_status = MagicMock(return_value=status)
        node.get_config = MagicMock(return_value=config)
        node.get_version_info = MagicMock(return_value={"kotekan_version": "x"})
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock(return_value=True)
        node.push_updatable = MagicMock(return_value=True)

    # --- the file ---

    def test_each_change_is_saved(self, configs_dir, state_file):
        orch = self._start(configs_dir, state_file)
        reg = orch.registry
        cx1, cx2, recv1 = (reg.get_node(k) for k in ("cx/cx1", "cx/cx2", "recv/recv1"))
        assert not state_file.exists()
        orch.lift([cx1, recv1])
        orch.set_mode([cx2], Mode.DEVELOPMENT)
        orch.set_flag([recv1], "started", True)
        assert json.loads(state_file.read_text()) == {"version": 1, "nodes": {
            "cx/cx1": {"host": "cx1.example", "port": 12048, "config": "cx/cx1.yaml",
                       "mode": "normal", "started": False, "hold": None},
            "cx/cx2": {"host": "cx2.example", "port": 12048, "config": "cx/cx2.yaml",
                       "mode": "development", "started": False, "hold": None},
            "recv/recv1": {"host": "recv1.example", "port": 12048, "config": "recv/recv1.yaml",
                           "mode": "normal", "started": True, "hold": None},
        }}

    def test_the_app_keeps_it_in_the_servers_state_directory(self, app):
        orch = app.config["orchestrator"]
        orch.lift(list(orch.registry.nodes.values()))
        saved = self._saved(app.config["state_dir"] / "server" / "node_state.json")
        assert {entry["mode"] for entry in saved.values()} == {"normal"}

    def test_modes_come_back(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True),
                       cx_cx2=("development", True))
        reg = self._start(configs_dir, state_file).registry
        cx1, cx2, recv1 = (reg.get_node(k) for k in ("cx/cx1", "cx/cx2", "recv/recv1"))
        assert cx1.mode is Mode.NORMAL and cx1.started and cx1.restored
        # Development: the mode only; ``started`` is discovery's.
        assert cx2.mode is Mode.DEVELOPMENT and not cx2.started and not cx2.restored
        assert not cx2.started_set
        assert recv1.maintenance and not recv1.restored

    def test_a_node_the_file_does_not_know_stays_paused(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        path = configs_dir / "nodes.yaml"
        data = yaml.safe_load(path.read_text())
        data["groups"]["cx"]["cx3"] = {"host": "cx3.example"}
        path.write_text(yaml.safe_dump(data))
        reg = self._start(configs_dir, state_file).registry
        assert reg.get_node("cx/cx3").maintenance
        assert reg.get_node("cx/cx1").mode is Mode.NORMAL

    @pytest.mark.parametrize("change", [
        {"host": "other.example"}, {"port": 12049}, {"config": "cx/cx2.yaml"}])
    def test_a_node_nodes_yaml_changed_meanwhile_stays_paused(self, configs_dir,
                                                             state_file, change):
        """nodes.yaml edited while choco was down: the entry was written
        for another kotekan, or another file."""
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True),
                       cx_cx2=("normal", True))
        path = configs_dir / "nodes.yaml"
        data = yaml.safe_load(path.read_text())
        data["groups"]["cx"]["cx1"].update(change)
        path.write_text(yaml.safe_dump(data))
        reg = self._start(configs_dir, state_file).registry
        cx1, cx2 = reg.get_node("cx/cx1"), reg.get_node("cx/cx2")
        assert cx1.maintenance and not cx1.restored
        assert cx2.mode is Mode.NORMAL and cx2.restored

    def test_a_declared_development_node_is_not_made_normal(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        path = configs_dir / "nodes.yaml"
        data = yaml.safe_load(path.read_text())
        data["groups"]["cx"]["cx1"]["development"] = True
        path.write_text(yaml.safe_dump(data))
        cx1 = self._start(configs_dir, state_file).registry.get_node("cx/cx1")
        assert cx1.maintenance and not cx1.restored

    @pytest.mark.parametrize("text", [
        "{not json", "", "[]", '{"version": 1, "nodes": []}', '{"version": 2, "nodes": {}}',
        '{"version": true, "nodes": {}}', '{"version": 1.0, "nodes": {}}',
        # the layout before the version: no host, port or config to check
        '{"cx/cx1": {"mode": "normal", "started": true}}',
    ])
    def test_a_file_that_cannot_be_used_leaves_maintenance(self, configs_dir,
                                                           state_file, text):
        state_file.parent.mkdir(parents=True)
        state_file.write_text(text)
        reg = self._start(configs_dir, state_file).registry
        assert all(n.maintenance and not n.restored for n in reg.nodes.values())

    @pytest.mark.parametrize("bad", [
        {"mode": "paused"}, {"started": "yes"}, {"hold": 3}, "normal", ["normal", True]])
    def test_an_entry_that_cannot_be_used_leaves_that_node(self, configs_dir,
                                                           state_file, bad):
        reg = Registry(configs_dir)
        cx1, cx2 = reg.get_node("cx/cx1"), reg.get_node("cx/cx2")
        entry = self._entry(cx1, **bad) if isinstance(bad, dict) else bad
        state_file.parent.mkdir(parents=True)
        state_file.write_text(json.dumps({"version": 1, "nodes": {
            "cx/cx1": entry, "cx/cx2": self._entry(cx2)}}))
        reg = self._start(configs_dir, state_file).registry
        assert reg.get_node("cx/cx1").maintenance
        assert reg.get_node("cx/cx2").mode is Mode.NORMAL

    def test_an_entry_without_a_field_cannot_be_used(self, configs_dir, state_file):
        cx1 = Registry(configs_dir).get_node("cx/cx1")
        entry = self._entry(cx1)
        del entry["hold"]
        state_file.parent.mkdir(parents=True)
        state_file.write_text(json.dumps({"version": 1, "nodes": {"cx/cx1": entry}}))
        assert self._start(configs_dir, state_file).registry.get_node("cx/cx1").maintenance

    def test_a_change_before_the_restore_reads_the_file_first(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = Orchestrator(Registry(configs_dir), state_file=lambda: state_file)
        cx1, cx2 = orch.registry.get_node("cx/cx1"), orch.registry.get_node("cx/cx2")
        orch.set_mode([cx2], Mode.DEVELOPMENT)
        assert cx1.mode is Mode.NORMAL and cx1.restored
        saved = self._saved(state_file)
        assert (saved["cx/cx1"]["mode"], saved["cx/cx2"]["mode"]) == ("normal", "development")

    def test_nothing_is_saved_before_the_file_is_read(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        before = state_file.read_text()
        Orchestrator(Registry(configs_dir), state_file=lambda: state_file).save_node_state()
        assert state_file.read_text() == before

    def test_a_failed_write_removes_the_file(self, configs_dir, state_file, monkeypatch):
        """The file may not say less paused than choco is: a pause that
        could not be saved must not be undone by the next start."""
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        write, broken = sync.write_text_atomic, [True]

        def flaky(*args, **kw):
            if broken[0]:
                raise OSError("No space left on device")
            write(*args, **kw)

        monkeypatch.setattr(sync, "write_text_atomic", flaky)
        orch.set_mode([cx1], Mode.MAINTENANCE)
        assert cx1.maintenance and orch.state_unsaved
        assert not state_file.exists()
        again = self._start(configs_dir, state_file)
        assert all(n.maintenance for n in again.registry.nodes.values())
        broken[0] = False
        orch.save_node_state()
        assert not orch.state_unsaved
        assert self._saved(state_file)["cx/cx1"]["mode"] == "maintenance"

    @pytest.mark.skipif(os.geteuid() == 0, reason="root writes anywhere")
    def test_a_directory_that_refuses_leaves_the_file_empty(self, configs_dir, state_file):
        """Neither a new file nor an unlink: the old one is emptied, and
        an empty file restores nothing."""
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        state_file.parent.chmod(0o555)
        try:
            orch.set_mode([cx1], Mode.MAINTENANCE)
            assert orch.state_unsaved and state_file.read_text() == ""
            again = self._start(configs_dir, state_file)
            assert all(n.maintenance for n in again.registry.nodes.values())
        finally:
            state_file.parent.chmod(0o755)
        orch.save_node_state()
        assert not orch.state_unsaved
        assert self._saved(state_file)["cx/cx1"]["mode"] == "maintenance"

    def test_a_file_that_cannot_be_discarded_is_said(self, configs_dir, state_file,
                                                     monkeypatch, caplog):
        """A filesystem that takes no change: choco can only say so."""
        orch = self._start(configs_dir, state_file)

        def refuse(*args, **kw):
            raise OSError(30, "Read-only file system")

        monkeypatch.setattr(sync, "write_text_atomic", refuse)
        monkeypatch.setattr(sync.NodeStateFile, "_discard", staticmethod(lambda path: False))
        with caplog.at_level("ERROR"):
            orch.lift([orch.registry.get_node("cx/cx1")])
        assert orch.state_unsaved
        assert any("would restore the modes it holds" in r.message for r in caplog.records)

    def test_a_state_that_cannot_be_written_as_json_is_not_raised(self, configs_dir,
                                                                  state_file, monkeypatch):
        """The save runs where the sync loop cannot afford an exception."""
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        cx1.hold = object()             # nothing json can write
        orch.set_mode([orch.registry.get_node("cx/cx2")], Mode.DEVELOPMENT)
        assert orch.state_unsaved and not state_file.exists()

    def test_a_host_yaml_reads_as_a_date_is_kept_as_text(self, configs_dir, state_file,
                                                         monkeypatch):
        path = configs_dir / "nodes.yaml"
        path.write_text(path.read_text().replace("cx1.example", "2026-12-10"))
        monkeypatch.setattr(Node, "get_status", lambda self: NodeStatus.DOWN)
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        assert not isinstance(cx1.host, str)
        orch.apply_nodes_update()           # a rebuild saves in mid-step
        cx1 = orch.registry.get_node("cx/cx1")
        orch.lift([cx1])
        assert not orch.state_unsaved
        assert self._saved(state_file)["cx/cx1"]["host"] == "2026-12-10"
        again = self._start(configs_dir, state_file).registry.get_node("cx/cx1")
        assert again.mode is Mode.NORMAL

    def test_a_directory_that_cannot_be_written_is_not_an_error(self, configs_dir, tmp_path):
        blocker = tmp_path / "blocker"
        blocker.write_text("")
        orch = self._start(configs_dir, blocker / "server" / "node_state.json")
        cx1 = orch.registry.get_node("cx/cx1")
        assert orch.lift([cx1]) == [cx1]
        assert cx1.mode is Mode.NORMAL and orch.state_unsaved

    def test_the_loop_writes_again_after_a_failed_write(self, configs_dir, state_file,
                                                        monkeypatch):
        monkeypatch.setattr(Node, "get_status", lambda self: NodeStatus.DOWN)
        write, broken = sync.write_text_atomic, [True]

        def flaky(*args, **kw):
            if broken[0]:
                raise OSError("No space left on device")
            write(*args, **kw)

        monkeypatch.setattr(sync, "write_text_atomic", flaky)
        orch = Orchestrator(Registry(configs_dir), poll_interval=0.02,
                            state_file=lambda: state_file)
        greenlet = gevent.spawn(orch.run)
        deadline = time.time() + 2.0
        while not orch.state_unsaved and time.time() < deadline:
            gevent.sleep(0.01)
        assert orch.state_unsaved and not state_file.exists()
        broken[0] = False
        while orch.state_unsaved and time.time() < deadline:
            gevent.sleep(0.01)
        orch.stop()
        greenlet.join(timeout=3)
        assert not orch.state_unsaved
        assert set(self._saved(state_file)) == set(orch.registry.nodes)

    def test_a_second_choco_on_the_directory_is_logged(self, configs_dir, state_file, caplog):
        first = self._start(configs_dir, state_file)
        with caplog.at_level("ERROR"):
            second = self._start(configs_dir, state_file)
        assert any("Another choco" in r.message for r in caplog.records)
        assert first is not second

    # --- started ---

    def test_an_idle_node_that_was_started_is_started(self, configs_dir, state_file):
        """kotekan exited just before choco restarted (2026-12-10): the
        probe finds it idle, and the stored ``started`` starts it."""
        self._last_run(configs_dir, state_file, recv_recv1=("normal", True))
        orch = self._start(configs_dir, state_file)
        recv1 = orch.registry.get_node("recv/recv1")
        self._probe(recv1, NodeStatus.IDLE)
        orch.discover_node_states()
        assert recv1.started is True
        NodeWorker(recv1, orch).process()
        recv1.start.assert_called_once()
        recv1.kill.assert_not_called()
        # The kotekan that runs now is choco's own: the guard is over.
        assert recv1.mode is Mode.NORMAL and not recv1.restored

    def test_discovery_keeps_a_started_set_while_it_probes(self, configs_dir, state_file):
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")

        def probe():
            orch.set_flag([cx1], "started", True)       # lands while the probe is out
            return NodeStatus.IDLE

        cx1.get_status = probe
        orch._discover_one(cx1)
        assert cx1.started is True and cx1.status == NodeStatus.IDLE

    def test_a_pause_during_discovery_keeps_the_restored_started(self, configs_dir,
                                                                 state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")

        def probe():
            orch.set_mode([cx1], Mode.MAINTENANCE)
            return NodeStatus.DOWN

        cx1.get_status = probe
        orch._discover_one(cx1)
        assert orch.lift([cx1]) == [cx1]
        assert cx1.mode is Mode.NORMAL and cx1.started is True
        assert self._saved(state_file)["cx/cx1"]["started"] is True

    # --- the guard ---

    def test_a_restored_node_on_another_config_is_paused(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        self._probe(cx1, NodeStatus.STARTED, {"num_elements": 64})
        NodeWorker(cx1, orch).process()
        cx1.kill.assert_not_called()
        cx1.start.assert_not_called()
        assert cx1.maintenance and not cx1.restored
        assert cx1.status == NodeStatus.STARTED
        assert cx1.hold == self.HELD
        assert self._saved(state_file)["cx/cx1"]["mode"] == "maintenance"

    def test_a_restored_idle_node_that_runs_is_paused(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", False))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        self._probe(cx1, NodeStatus.STARTED, cx1.rendered_config)
        NodeWorker(cx1, orch).process()
        cx1.kill.assert_not_called()
        assert cx1.maintenance and cx1.status == NodeStatus.STARTED
        assert cx1.hold == "after a restart of choco, it runs, and was last set idle"

    def test_a_node_found_running_inside_the_push_is_paused(self, configs_dir, state_file):
        """Idle at the cycle's probe, running at the push's own: the
        push would kill it."""
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        self._probe(cx1, NodeStatus.IDLE)
        cx1.get_status.side_effect = [NodeStatus.IDLE, NodeStatus.STARTED]
        NodeWorker(cx1, orch).process()
        cx1.kill.assert_not_called()
        cx1.start.assert_not_called()
        assert cx1.maintenance and cx1.status == NodeStatus.STARTED
        assert cx1.hold == "after a restart of choco, it runs a kotekan choco did not start"

    @pytest.mark.parametrize("second", [NodeStatus.STARTING, NodeStatus.UNKNOWN])
    def test_a_push_that_cannot_tell_leaves_the_node(self, configs_dir, state_file, second):
        """Idle, then starting or unreadable at the push's own probe:
        neither killed nor held, and looked at again next cycle."""
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        self._probe(cx1, NodeStatus.IDLE)
        cx1.get_status.side_effect = [NodeStatus.IDLE, second]
        NodeWorker(cx1, orch).process()
        cx1.kill.assert_not_called()
        cx1.start.assert_not_called()
        assert cx1.mode is Mode.NORMAL and cx1.restored and cx1.hold is None
        assert cx1.status == second
        # Idle at both probes of the next cycle: started.
        cx1.get_status.side_effect = None
        NodeWorker(cx1, orch).process()
        cx1.start.assert_called_once()

    def test_kill_sends_nothing_while_restored(self):
        node = Node("cx1", "cx", "cx1.example")
        node._request = MagicMock(return_value={})
        node.restored = True
        assert node.kill() is False
        node._request.assert_not_called()
        node.restored = False
        assert node.kill() is True

    def test_once_seen_as_wanted_the_node_is_normal_again(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        self._probe(cx1, NodeStatus.STARTED, cx1.rendered_config)
        NodeWorker(cx1, orch).process()
        assert cx1.mode is Mode.NORMAL and not cx1.restored
        cx1.kill.assert_not_called()
        # Drift from here on is restarted, as in normal mode.
        cx1.get_config.return_value = {"num_elements": 64}
        cx1.get_status.side_effect = [NodeStatus.STARTED, NodeStatus.STARTED,
                                      NodeStatus.IDLE, NodeStatus.IDLE,
                                      NodeStatus.STARTED]  # after /start
        NodeWorker(cx1, orch).process()
        cx1.kill.assert_called_once()
        cx1.start.assert_called_once()

    def test_a_restored_idle_node_seen_idle_is_normal_again(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", False))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        self._probe(cx1, NodeStatus.IDLE)
        orch.discover_node_states()
        NodeWorker(cx1, orch).process()
        assert cx1.mode is Mode.NORMAL and not cx1.restored and not cx1.started
        cx1.start.assert_not_called()

    @pytest.mark.parametrize("status, config", [
        (NodeStatus.DOWN, None), (NodeStatus.UNKNOWN, None),
        (NodeStatus.STARTING, None), (NodeStatus.STARTED, None)])
    def test_the_guard_waits_for_a_cycle_that_can_tell(self, configs_dir, state_file,
                                                       status, config):
        """A node that is down when choco starts, for however long, is
        still looked at once before anything is killed."""
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        self._probe(cx1, status, config)
        for _ in range(3):
            NodeWorker(cx1, orch).process()
        assert cx1.restored and cx1.mode is Mode.NORMAL
        self._probe(cx1, NodeStatus.STARTED, {"num_elements": 64})
        NodeWorker(cx1, orch).process()
        cx1.kill.assert_not_called()
        assert cx1.maintenance and cx1.hold == self.HELD

    def test_an_operator_step_ends_the_guard(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True),
                       cx_cx2=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1, cx2 = orch.registry.get_node("cx/cx1"), orch.registry.get_node("cx/cx2")
        orch.set_flag([cx1], "started", False)
        orch.set_mode([cx2], Mode.MAINTENANCE)
        assert not cx1.restored and not cx2.restored
        self._probe(cx1, NodeStatus.STARTED, cx1.rendered_config)
        NodeWorker(cx1, orch).process()
        cx1.kill.assert_called_once()

    def test_a_call_that_changes_nothing_keeps_the_guard(self, configs_dir, state_file):
        """A repeated ``choco start`` is not an order to restart."""
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        orch.set_flag([cx1], "started", True)
        assert orch.set_mode([cx1], Mode.NORMAL) == []
        assert cx1.restored
        self._probe(cx1, NodeStatus.STARTED, {"num_elements": 64})
        NodeWorker(cx1, orch).process()
        cx1.kill.assert_not_called()
        assert cx1.maintenance

    def test_a_repush_ends_the_guard(self, configs_dir, state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        self._probe(cx1, NodeStatus.STARTED, cx1.rendered_config)
        cx1.get_status.side_effect = [NodeStatus.STARTED, NodeStatus.STARTED,
                                      NodeStatus.IDLE, NodeStatus.IDLE,
                                      NodeStatus.STARTED]  # after /start
        orch.submit_node("cx/cx1", ChangeItem(ChangeType.RESYNC))
        NodeWorker(cx1, orch).process()
        cx1.kill.assert_called_once()
        cx1.start.assert_called_once()
        assert cx1.mode is Mode.NORMAL and not cx1.restored

    def test_the_reason_of_a_hold_lasts_until_the_mode_changes(self, configs_dir,
                                                               state_file):
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        self._probe(cx1, NodeStatus.STARTED, {"num_elements": 64})
        NodeWorker(cx1, orch).process()
        assert self._saved(state_file)["cx/cx1"]["hold"] == self.HELD
        del orch
        # Another restart of choco keeps it.
        orch = self._start(configs_dir, state_file)
        cx1 = orch.registry.get_node("cx/cx1")
        assert cx1.maintenance and cx1.hold == self.HELD and not cx1.restored
        orch.set_mode([cx1], Mode.MAINTENANCE)
        assert cx1.hold == self.HELD
        assert orch.lift([cx1]) == [cx1]
        assert cx1.hold is None
        assert self._saved(state_file)["cx/cx1"]["hold"] is None

    # --- a rebuild, and the whole of a start ---

    def test_a_registry_rebuild_is_saved_as_a_pause(self, configs_dir, state_file,
                                                    monkeypatch):
        """And saved before discovery, which can outlast choco."""
        self._last_run(configs_dir, state_file, cx_cx1=("normal", True))
        orch = self._start(configs_dir, state_file)
        during = []

        def probe(node):
            during.append(self._saved(state_file)[node.key]["mode"])
            return NodeStatus.STARTED

        monkeypatch.setattr(Node, "get_status", probe)
        orch.apply_nodes_update()
        assert during == ["maintenance"] * 3
        saved = self._saved(state_file)
        assert {entry["mode"] for entry in saved.values()} == {"maintenance"}
        assert {entry["started"] for entry in saved.values()} == {True}
        assert set(saved) == set(orch.registry.nodes)

    def test_startup_starts_it_and_leaves_the_paused_nodes(self, configs_dir,
                                                           state_file, monkeypatch):
        """The whole of ``run``: restore, discovery, the save, the workers."""
        self._last_run(configs_dir, state_file, recv_recv1=("normal", True))
        path = configs_dir / "nodes.yaml"
        data = yaml.safe_load(path.read_text())
        data["groups"]["cx"]["cx3"] = {"host": "cx3.example"}
        path.write_text(yaml.safe_dump(data))
        started = []
        monkeypatch.setattr(Node, "get_status", lambda self: NodeStatus.IDLE)
        monkeypatch.setattr(Node, "get_config", lambda self: None)
        monkeypatch.setattr(Node, "get_version_info", lambda self: None)
        monkeypatch.setattr(Node, "start",
                            lambda self, config, **kw: started.append(self.key) or True)
        orch = Orchestrator(Registry(configs_dir), poll_interval=1,
                            state_file=lambda: state_file)
        greenlet = gevent.spawn(orch.run)
        deadline = time.time() + 2.0
        while not started and time.time() < deadline:
            gevent.sleep(0.01)
        gevent.sleep(0.05)
        orch.stop()
        greenlet.join(timeout=3)
        assert started == ["recv/recv1"]
        # The file follows the registry: the new node is in it.
        saved = self._saved(state_file)
        assert set(saved) == set(orch.registry.nodes)
        assert saved["cx/cx3"]["mode"] == "maintenance"
        assert saved["recv/recv1"] == self._entry(orch.registry.get_node("recv/recv1"))


class TestConfigFileScan:
    """mtime-based detection of local config-directory edits.

    check_config_files() runs once per poll tick and replaces the old
    inotify watcher: changed / created / deleted config files are fed
    to on_file_changed exactly as before.
    """

    def _baseline(self, orchestrator):
        orchestrator._file_mtimes = orchestrator._config_file_mtimes()

    def _bump(self, path):
        """Push a file's mtime clearly past the recorded baseline."""
        future = time.time() + 10
        os.utime(path, (future, future))

    def test_modified_base_config_reloads_node(self, configs_dir, orchestrator):
        self._baseline(orchestrator)
        node = orchestrator.registry.get_node("cx/cx1")
        path = configs_dir / "cx" / "cx1.yaml"
        path.write_text("num_elements: 4096\n")
        self._bump(path)

        orchestrator.check_config_files()

        assert node.rendered_config == {"num_elements": 4096}
        item = node.queue_pop()
        assert item is not None and item.type == ChangeType.POLL

    def test_new_updatable_json_detected(self, configs_dir, orchestrator):
        self._baseline(orchestrator)
        node = orchestrator.registry.get_node("cx/cx1")
        upd = configs_dir / ".updatable" / "cx"
        upd.mkdir(parents=True)
        (upd / "cx1.json").write_text(
            '{"updatable_config/gains": {"coeff": 2.0}}'
        )

        orchestrator.check_config_files()

        assert node.updatable_config == {
            "updatable_config/gains": {"coeff": 2.0}
        }

    def test_deleted_config_detected(self, configs_dir, orchestrator):
        self._baseline(orchestrator)
        node = orchestrator.registry.get_node("recv/recv1")
        assert node.rendered_config is not None
        (configs_dir / "recv" / "recv1.yaml").unlink()

        orchestrator.check_config_files()

        assert node.rendered_config is None

    def test_unrelated_files_ignored(self, configs_dir, orchestrator):
        self._baseline(orchestrator)
        (configs_dir / "notes.txt").write_text("hello")
        # JSON outside .updatable/ is not config either.
        (configs_dir / "data.json").write_text("{}")

        orchestrator.check_config_files()

        for node in orchestrator.registry.nodes.values():
            assert node.queue_empty

    def test_failing_path_does_not_stop_the_scan(self, configs_dir,
                                                  orchestrator, caplog):
        """A handler that raises is logged; the other paths still land."""
        self._baseline(orchestrator)
        a, b = configs_dir / "cx" / "cx1.yaml", configs_dir / "recv" / "recv1.yaml"
        for path in (a, b):
            self._bump(path)
        seen = []
        real = orchestrator.on_file_changed

        def flaky(path):
            seen.append(path)
            if len(seen) == 1:
                raise RuntimeError("boom")
            real(path)

        orchestrator.on_file_changed = flaky
        with caplog.at_level("ERROR"):
            orchestrator.check_config_files()
        assert sorted(seen) == sorted([str(a), str(b)])
        assert any("failed" in r.message for r in caplog.records)

    def test_unchanged_scan_is_quiet(self, configs_dir, orchestrator):
        self._baseline(orchestrator)
        orchestrator.check_config_files()
        for node in orchestrator.registry.nodes.values():
            assert node.queue_empty


    def test_web_save_is_not_an_external_edit(self, configs_dir, orchestrator,
                                              monkeypatch):
        """apply_nodes_update(new_data) writes nodes.yaml itself.

        The next tick's scan must not take that write for an edit and
        rebuild a second time: the rebuild re-engages maintenance, so it
        would undo a toggle the operator made in between.
        """
        monkeypatch.setattr(Node, "get_status", lambda self: NodeStatus.IDLE)
        nodes_yaml = configs_dir / "nodes.yaml"
        past = time.time() - 10             # so the save's mtime clearly differs
        os.utime(nodes_yaml, (past, past))
        self._baseline(orchestrator)
        data = yaml.safe_load(nodes_yaml.read_text())
        data["groups"]["cx"]["cx3"] = {"host": "cx3.chord.ca", "port": 12048}

        orchestrator.apply_nodes_update(data)
        assert orchestrator.registry.get_node("cx/cx3") is not None

        rebuilds = []
        monkeypatch.setattr(orchestrator, "apply_nodes_update",
                            lambda new_data=None: rebuilds.append(new_data))
        orchestrator.check_config_files()
        assert rebuilds == []

        # A genuine external edit after the save is still picked up.
        self._bump(nodes_yaml)
        orchestrator.check_config_files()
        assert rebuilds == [None]


class TestNodeWorker:
    """The per-node owner greenlet: wake-on-submit, backoff, lifecycle."""

    def _wait_until(self, cond, timeout=2.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if cond():
                return True
            gevent.sleep(0.01)
        return False

    def _healthy(self, node):
        """Mock the REST surface of a reachable, in-sync node."""
        node.get_status = MagicMock(return_value=NodeStatus.STARTED)
        node.get_version_info = MagicMock(return_value={})
        node.get_config = MagicMock(return_value=node.desired_config)

    def _start_worker(self, orchestrator, node):
        orchestrator.running = True
        worker = NodeWorker(node, orchestrator)
        orchestrator._workers[node.key] = worker
        worker.start()
        return worker

    def test_submit_wakes_parked_worker(self, orchestrator):
        """A submitted change is drained promptly, not at the next check."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        self._healthy(node)
        worker = self._start_worker(orchestrator, node)
        # poll_interval=1: after the first cycle the worker parks.
        assert self._wait_until(lambda: worker.cycles >= 1)

        submitted = time.time()
        orchestrator.submit_node(
            "cx/cx1", ChangeItem(type=ChangeType.POLL))
        assert self._wait_until(lambda: node.queue_empty and
                                worker.cycles >= 2)
        assert time.time() - submitted < 0.5  # not the 1s poll interval
        orchestrator.stop()

    def test_poll_item_forces_cycle_during_backoff(self, orchestrator):
        """The toggle routes' POLL cuts through a down node's backoff."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.get_status = MagicMock(return_value=NodeStatus.DOWN)
        worker = self._start_worker(orchestrator, node)
        assert self._wait_until(lambda: worker.consecutive_failures >= 1)
        assert worker.next_check > time.time() + 1  # parked in backoff

        before = worker.cycles
        orchestrator.submit_node(
            "cx/cx1", ChangeItem(type=ChangeType.POLL))
        assert self._wait_until(lambda: worker.cycles > before)
        orchestrator.stop()

    def test_backoff_doubles_to_ceiling_and_resets(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        worker = NodeWorker(node, orchestrator)  # not started; pure math
        # orchestrator fixture: poll_interval=1, max_retry_interval=60.
        seq = []
        for _ in range(8):
            worker.consecutive_failures += 1
            seq.append(worker._interval())
        assert seq == [2, 4, 8, 16, 32, 60, 60, 60]
        worker.consecutive_failures = 0
        assert worker._interval() == 1

    def test_unreachable_node_counts_failures(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        node.get_status = MagicMock(return_value=NodeStatus.DOWN)
        worker = self._start_worker(orchestrator, node)
        assert self._wait_until(lambda: worker.consecutive_failures >= 1)
        assert worker.phase in (WorkerPhase.DOWN, WorkerPhase.PROBING)
        orchestrator.stop()

    def test_load_error_node_is_not_treated_as_unreachable(self, orchestrator):
        """A reachable node with a broken config keeps status + cadence.

        The load_error early-return in NodeWorker._sync must record this
        cycle's probe, so the worker neither backs off nor reports the
        node down when the real problem is a bad file on disk.
        """
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        node.status = NodeStatus.DOWN  # stale, from before the node came up
        node._updatable_load_error = "Bad updatable store"
        self._healthy(node)

        NodeWorker(node, orchestrator).process()

        assert node.status == NodeStatus.STARTED  # this cycle's probe
        assert "Bad updatable store" in node.error

        worker = NodeWorker(node, orchestrator)
        worker.consecutive_failures = 3
        worker._cycle()
        assert worker.consecutive_failures == 0  # answered: no backoff

    def test_stop_exits_parked_worker_promptly(self, orchestrator):
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        self._healthy(node)
        worker = self._start_worker(orchestrator, node)
        assert self._wait_until(lambda: worker.cycles >= 1)

        orchestrator.stop()
        assert worker.greenlet.join(timeout=1) is not None or \
            worker.greenlet.dead
        assert orchestrator._workers == {}

    def test_item_queued_before_worker_starts_is_drained(self, orchestrator):
        """A submission with no worker yet stays queued, not lost."""
        node = orchestrator.registry.get_node("cx/cx1")
        node.started = True
        self._healthy(node)
        orchestrator.submit_node(
            "cx/cx1", ChangeItem(type=ChangeType.POLL))
        assert not node.queue_empty

        worker = self._start_worker(orchestrator, node)
        assert self._wait_until(lambda: node.queue_empty and
                                worker.cycles >= 1)
        orchestrator.stop()

    def test_apply_nodes_update_replaces_workers(self, orchestrator,
                                                 monkeypatch):
        monkeypatch.setattr(Node, "get_status",
                            lambda self: NodeStatus.IDLE)
        orchestrator.running = True
        with orchestrator._submit_lock:
            orchestrator._respawn_workers()
        old = dict(orchestrator._workers)
        assert len(old) == 3

        orchestrator.apply_nodes_update()

        assert set(orchestrator._workers) == set(old)
        for key, worker in orchestrator._workers.items():
            assert worker is not old[key]        # fresh worker
            assert worker.node is orchestrator.registry.get_node(key)
        for worker in old.values():
            assert worker._stop                  # old set signalled
            assert worker.greenlet is None or worker.greenlet.join(timeout=1) \
                is not None or worker.greenlet.dead
        orchestrator.stop()

    def test_replacement_worker_waits_for_predecessor(self, orchestrator,
                                                      monkeypatch):
        """A rebuild mid-cycle never puts two workers on one kotekan.

        The retired worker keeps running on the old Node object until
        its cycle ends; its replacement sits in HANDOVER and does not
        probe until then.
        """
        state = {"old": None}
        probes = []  # (greenlet, was the retired worker already dead?)

        def get_status(self):
            old = state["old"]
            probes.append((gevent.getcurrent(),
                           old is not None and old.greenlet.dead))
            if old is not None and self is old.node:
                gevent.sleep(0.5)          # a long cycle on the old node
            return NodeStatus.IDLE

        monkeypatch.setattr(Node, "get_status", get_status)
        monkeypatch.setattr(Node, "get_version_info", lambda self: {})
        orchestrator.running = True
        with orchestrator._submit_lock:
            orchestrator._respawn_workers()
        old = orchestrator._workers["cx/cx1"]
        state["old"] = old
        gevent.sleep(0.05)                  # old worker is now mid-probe
        assert not old.greenlet.dead

        orchestrator.apply_nodes_update()
        new = orchestrator._workers["cx/cx1"]
        assert new is not old and new.node is not old.node
        gevent.sleep(0.05)                  # let the new greenlet run
        assert new.phase is WorkerPhase.HANDOVER
        assert not old.greenlet.dead
        assert not any(g is new.greenlet for g, _ in probes)

        assert self._wait_until(lambda: new.cycles >= 1)
        assert old.greenlet.dead
        mine = [dead for g, dead in probes if g is new.greenlet]
        assert mine and all(mine)           # every probe came after the old exit
        assert new._predecessor is None     # no chain of retired workers
        assert orchestrator._retired == {}
        orchestrator.stop()

    def test_push_semaphore_bounds_concurrent_restarts(self, registry):
        orchestrator = Orchestrator(registry, poll_interval=1,
                                    max_concurrent_pushes=1)
        peak = {"now": 0, "max": 0}

        def make_node(key):
            node = registry.get_node(key)
            node.started = True

            def probing():
                peak["now"] += 1
                peak["max"] = max(peak["max"], peak["now"])
                gevent.sleep(0.02)
                peak["now"] -= 1
                return NodeStatus.IDLE
            node.get_status = MagicMock(side_effect=probing)
            node.start = MagicMock(return_value=True)
            return node

        nodes = [make_node("cx/cx1"), make_node("cx/cx2")]
        greenlets = [
            gevent.spawn(NodeWorker(n, orchestrator)._push_config, {"cfg": 1})
            for n in nodes
        ]
        gevent.joinall(greenlets, timeout=5)
        assert all(n.status == NodeStatus.STARTED for n in nodes)
        assert peak["max"] == 1


class TestRestartWait:
    def test_short_restart_timeout_still_sleeps_between_probes(self, registry, monkeypatch):
        """With restart_timeout < 10 the idle wait used integer division and
        slept 0 s, turning the wait loop into ten back-to-back probes."""
        orchestrator = Orchestrator(registry, poll_interval=1, restart_timeout=5)
        node = registry.get_node("cx/cx1")
        node.started = True
        node.get_status = MagicMock(side_effect=[
            NodeStatus.STARTED,   # _push_config probe (not idle, so kill)
            NodeStatus.IDLE,      # wait loop
            NodeStatus.IDLE,      # post-loop check
            NodeStatus.STARTED,   # after /start
        ])
        node.kill = MagicMock(return_value=True)
        node.start = MagicMock(return_value=True)
        sleeps = []
        monkeypatch.setattr("choco.sync.gevent.sleep", lambda s: sleeps.append(s))

        NodeWorker(node, orchestrator)._push_config({"cfg": 1})
        assert node.status == NodeStatus.STARTED and sleeps == [0.5]


class TestSharedConfigScan:
    """A library file's change re-renders the nodes that render or
    include it, and no other."""

    @pytest.fixture
    def shared(self, tmp_path):
        nodes = {
            "groups": {
                "cx": {
                    "cx1": {"host": "cx1.chord.ca", "config": "chord/pathfinder.j2"},
                    "cx2": {"host": "cx2.chord.ca", "config": "chord/pathfinder.j2"},
                    "cx3": {"host": "cx3.chord.ca"},
                },
            }
        }
        (tmp_path / "nodes.yaml").write_text(yaml.safe_dump(nodes))
        (tmp_path / "chord").mkdir()
        (tmp_path / "chord" / "pathfinder.j2").write_text(
            'num_elements: 128\n{% include "telescope.j2" %}\n')
        (tmp_path / "chord" / "telescope.j2").write_text("telescope: {name: a}\n")
        (tmp_path / "cx").mkdir()
        (tmp_path / "cx" / "cx3.yaml").write_text("num_elements: 64\n")
        reg = Registry(tmp_path)
        orch = Orchestrator(reg, poll_interval=1, max_concurrent_pushes=2)
        orch._file_mtimes = orch._config_file_mtimes()
        return tmp_path, reg, orch

    def _bump(self, path):
        future = time.time() + 10
        os.utime(path, (future, future))

    def test_include_change_reloads_its_users_only(self, shared):
        root, reg, orch = shared
        tel = root / "chord" / "telescope.j2"
        tel.write_text("telescope: {name: b}\n")
        self._bump(tel)

        orch.check_config_files()

        for key in ("cx/cx1", "cx/cx2"):
            node = reg.get_node(key)
            assert node.rendered_config["telescope"] == {"name": "b"}
            assert node.queue_pop().type == ChangeType.POLL
        assert reg.get_node("cx/cx3").queue_empty
        assert reg.get_node("cx/cx3").rendered_config == {"num_elements": 64}

    def test_shared_base_change_reloads_every_user(self, shared):
        root, reg, orch = shared
        pf = root / "chord" / "pathfinder.j2"
        pf.write_text("num_elements: 256\n")
        self._bump(pf)

        orch.check_config_files()

        for key in ("cx/cx1", "cx/cx2"):
            node = reg.get_node(key)
            assert node.rendered_config == {"num_elements": 256}
            assert node.dependencies == set()
            assert node.queue_pop().type == ChangeType.POLL
        assert reg.get_node("cx/cx3").queue_empty

    def test_unused_library_file_reloads_nobody(self, shared):
        root, reg, orch = shared
        (root / "chord" / "spare.j2").write_text("x: 1\n")

        orch.check_config_files()

        for node in reg.nodes.values():
            assert node.queue_empty

    def test_creating_a_missing_include_heals_the_node(self, shared):
        root, reg, orch = shared
        tel = root / "chord" / "telescope.j2"
        tel.unlink()
        orch.check_config_files()
        node = reg.get_node("cx/cx1")
        assert node.rendered_config is None and node.load_error
        node.queue_pop()

        tel.write_text("telescope: {name: back}\n")
        orch.check_config_files()
        assert node.rendered_config["telescope"] == {"name": "back"}
        assert node.load_error is None
        assert node.queue_pop().type == ChangeType.POLL

    def test_file_written_dispatches_once(self, shared):
        """A write choco made itself is dispatched immediately and the
        next scan does not take it for a second, external edit."""
        root, reg, orch = shared
        tel = root / "chord" / "telescope.j2"
        tel.write_text("telescope: {name: c}\n")
        self._bump(tel)
        orch.file_written(tel)
        node = reg.get_node("cx/cx1")
        assert node.rendered_config["telescope"] == {"name": "c"}
        assert node.queue_pop().type == ChangeType.POLL

        orch.check_config_files()
        assert node.queue_empty

    def test_legacy_node_still_matched_by_key(self, shared):
        root, reg, orch = shared
        # cx3's file goes away and comes back as .j2: matched by key.
        (root / "cx" / "cx3.yaml").unlink()
        orch.check_config_files()
        node = reg.get_node("cx/cx3")
        assert node.rendered_config is None
        node.queue_pop()
        (root / "cx" / "cx3.j2").write_text("num_elements: 32\n")
        orch.check_config_files()
        assert node.rendered_config == {"num_elements": 32}
        assert node.config_filename == "cx/cx3.j2"


class FakeKotekan:
    """One kotekan behind ``responses``: idle until ``/start``, idle again
    after ``/kill``, and counting both."""

    def __init__(self, host, idle_config):
        self.config = None              # running this config, or idle
        self.starts = self.kills = 0
        self._idle_config = idle_config  # what /config answers when idle
        base = f"http://{host}:12048"
        responses.add_callback(responses.GET, f"{base}/status", self._status)
        responses.add_callback(responses.GET, f"{base}/config", self._config)
        responses.add_callback(responses.GET, f"{base}/kill", self._kill)
        responses.add_callback(responses.POST, f"{base}/start", self._start)
        responses.add(responses.GET, f"{base}/version", json={"kotekan_version": "fake"})

    def _status(self, request):
        return 200, {}, json.dumps({"running": self.config is not None})

    def _config(self, request):
        if self.config is not None:
            return 200, {}, json.dumps(self.config)
        return self._idle_config

    def _start(self, request):
        self.starts += 1
        self.config = json.loads(request.body)
        return 200, {}, "{}"

    def _kill(self, request):
        self.kills += 1
        self.config = None
        return 200, {}, "{}"


class TestRestartEndToEnd:
    """Two runs of the sync loop on one state file, against kotekans that
    answer over HTTP: what a restart of choco does to a cluster."""

    def _run(self, configs_dir, state_file):
        orch = Orchestrator(Registry(configs_dir), poll_interval=0.02,
                            restart_timeout=0.1, state_file=lambda: state_file)
        return orch, gevent.spawn(orch.run)

    def _until(self, condition, what):
        deadline = time.time() + 5.0
        while not condition():
            assert time.time() < deadline, f"timed out waiting until {what}"
            gevent.sleep(0.01)

    # An idle kotekan's /config: an error status, or an empty config.
    @pytest.mark.parametrize("idle_config", [(404, {}, ""), (200, {}, "{}")])
    @responses.activate
    def test_a_restart_of_choco(self, configs_dir, tmp_path, idle_config):
        state_file = tmp_path / "state" / "server" / "node_state.json"
        fakes = {name: FakeKotekan(f"{name}.example", idle_config)
                 for name in ("cx1", "cx2", "recv1")}

        # The first run: an operator lifts maintenance and starts two nodes.
        orch, greenlet = self._run(configs_dir, state_file)
        self._until(lambda: len(orch._workers) == 3, "the workers run")
        nodes = orch.registry.nodes
        orch.lift(list(nodes.values()))
        orch.set_flag([nodes["cx/cx1"], nodes["recv/recv1"]], "started", True)
        self._until(lambda: fakes["cx1"].config and fakes["recv1"].config,
                    "choco has started cx1 and recv1")
        assert fakes["cx2"].starts == 0
        orch.stop()
        greenlet.join(timeout=3)

        # While choco is down: recv1's kotekan exits and waits for /start
        # (2026-12-10), and someone starts their own on cx2.
        fakes["recv1"].config = None
        fakes["cx2"].config = {"num_elements": 64}

        orch, greenlet = self._run(configs_dir, state_file)
        nodes = orch.registry.nodes
        self._until(lambda: fakes["recv1"].config is not None, "choco starts recv1 again")
        self._until(lambda: nodes["cx/cx2"].maintenance, "cx2 is held")
        self._until(lambda: not nodes["cx/cx1"].restored, "cx1 is seen as wanted")
        gevent.sleep(0.1)       # a few more cycles change nothing
        orch.stop()
        greenlet.join(timeout=3)

        assert [fakes[n].kills for n in ("cx1", "cx2", "recv1")] == [0, 0, 0]
        assert [fakes[n].starts for n in ("cx1", "cx2", "recv1")] == [1, 0, 2]
        assert fakes["cx2"].config == {"num_elements": 64}
        assert nodes["cx/cx1"].mode is Mode.NORMAL and nodes["recv/recv1"].mode is Mode.NORMAL
        assert nodes["cx/cx2"].hold == "after a restart of choco, it runs, and was last set idle"
        saved = json.loads(state_file.read_text())["nodes"]
        assert saved["cx/cx2"]["mode"] == "maintenance" and saved["cx/cx2"]["hold"]
