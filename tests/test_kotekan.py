"""Tests for the kotekan REST API methods on Node."""

import json

import pytest
from tests import fakehttp as responses

from choco.state import Mode, Node, NodeStatus

HOST = "localhost"
PORT = 12048
BASE = f"http://{HOST}:{PORT}"


@pytest.fixture
def node():
    return Node(name="test", group="test", host=HOST, port=PORT, timeout=1)


class TestGetStatus:
    @responses.activate
    def test_running(self, node):
        responses.get(f"{BASE}/status", json={"running": True})
        assert node.get_status() == NodeStatus.STARTED

    @responses.activate
    def test_not_running(self, node):
        responses.get(f"{BASE}/status", json={"running": False})
        assert node.get_status() == NodeStatus.IDLE

    @responses.activate
    def test_starting(self, node):
        # A build that starts the pipeline on its own thread says so.
        responses.get(f"{BASE}/status", json={"running": False, "starting": True})
        assert node.get_status() == NodeStatus.STARTING
        responses.get(f"{BASE}/status", json={"running": True, "starting": False})
        assert node.get_status() == NodeStatus.STARTED

    @responses.activate
    def test_unreachable(self, node):
        responses.get(f"{BASE}/status", body=ConnectionError("refused"))
        assert node.get_status() == NodeStatus.DOWN


class TestGetConfig:
    @responses.activate
    def test_returns_config(self, node):
        config = {"num_elements": 2048, "log_level": "info"}
        responses.get(f"{BASE}/config", json=config)
        result = node.get_config()
        assert result == config

    @responses.activate
    def test_unreachable(self, node):
        responses.get(f"{BASE}/config", body=ConnectionError())
        assert node.get_config() is None


class TestPushUpdatable:
    @responses.activate
    def test_success(self, node):
        responses.post(f"{BASE}/foo/bar", json={"status": "ok"})
        assert node.push_updatable("foo/bar", {"val": 42}) is True

    @responses.activate
    def test_failure(self, node):
        responses.post(f"{BASE}/foo/bar", body=ConnectionError())
        assert node.push_updatable("foo/bar", {"val": 42}) is False


class TestLifecycle:
    @responses.activate
    def test_start(self, node):
        responses.post(f"{BASE}/start", json={"status": "ok"})
        assert node.start({"config": "data"}) is True

    @responses.activate
    def test_start_blocked_in_maintenance(self, node):
        responses.post(f"{BASE}/start", json={"status": "ok"})
        node.mode = Mode.MAINTENANCE
        assert node.start({"config": "data"}) is False
        assert len(responses.calls) == 0

    @responses.activate
    def test_start_override_maintenance(self, node):
        """The one-off route's explicit override reaches kotekan; the
        default path above stays blocked."""
        responses.post(f"{BASE}/start", json={"status": "ok"})
        node.mode = Mode.MAINTENANCE
        assert node.start({"config": "data"},
                          override_maintenance=True) is True
        assert len(responses.calls) == 1
        assert json.loads(responses.calls[0].request.body) == {"config": "data"}

    @responses.activate
    def test_version_info_full(self, node):
        payload = {
            "kotekan_version": "2024.11",
            "branch": "main",
            "git_commit_hash": "abcdef1234567890",
            "cmake_build_settings": {"CMAKE_BUILD_TYPE": "Release"},
            "available_stages": ["stage_a", "stage_b"],
        }
        responses.get(f"{BASE}/version", json=payload)
        assert node.get_version_info() == payload

    @responses.activate
    def test_version_info_unreachable(self, node):
        responses.get(f"{BASE}/version", body=ConnectionError())
        assert node.get_version_info() is None

    @responses.activate
    def test_version_info_missing_fields(self, node):
        responses.get(f"{BASE}/version", json={"kotekan_version": "2024.11"})
        info = node.get_version_info()
        assert info == {"kotekan_version": "2024.11"}
        assert info.get("branch") is None


class TestGetBuffers:
    @responses.activate
    def test_returns_buffer_table(self, node):
        payload = {
            "n2_buffer": {
                "num_full_frame": 3, "frames": [1, 1, 1, 0],
                "frame_size": 100756, "peek_hold": True,
            },
            "ring_buf": {"consumers": {}, "producers": {}},
        }
        responses.get(f"{BASE}/buffers", json=payload)
        assert node.get_buffers() == payload

    @responses.activate
    def test_unreachable(self, node):
        responses.get(f"{BASE}/buffers", body=ConnectionError())
        assert node.get_buffers() is None

    @responses.activate
    def test_non_dict_reply(self, node):
        responses.get(f"{BASE}/buffers", json=["not", "a", "dict"])
        assert node.get_buffers() is None

    @responses.activate
    def test_404_means_no_buffer_table_not_unreachable(self, node):
        # An idle kotekan registers /buffers only once a pipeline runs;
        # the process being up must not read as "unreachable".
        responses.get(f"{BASE}/buffers", status=404)
        assert node.get_buffers() == {}

    @responses.activate
    def test_one_quick_retry_on_transport_failure(self, node):
        # A single dropped request must not read as an outage (the
        # service-monitor retry rule).
        payload = {"n2_buffer": {"num_full_frame": 1}}
        responses.get(f"{BASE}/buffers", body=ConnectionError())
        responses.get(f"{BASE}/buffers", json=payload)
        assert node.get_buffers() == payload
        assert len(responses.calls) == 2

    @responses.activate
    def test_retry_also_failing_returns_none(self, node):
        responses.get(f"{BASE}/buffers", body=ConnectionError())
        responses.get(f"{BASE}/buffers", body=ConnectionError())
        assert node.get_buffers() is None
        assert len(responses.calls) == 2


class TestGetBufferFrame:
    @responses.activate
    def test_returns_frame_reply(self, node):
        payload = {
            "buffer": "n2_buffer", "frame_id": 2, "frame_size": 100756,
            "data_length": 0, "metadata": {"fpga_seq": 12345},
            "frame_desc": {"frame_desc_type": "N2"},
        }
        responses.get(f"{BASE}/buffer_frame", json=payload)
        assert node.get_buffer_frame("n2_buffer", length=0) == payload
        url = responses.calls[0].request.url
        assert "name=n2_buffer" in url
        assert "len=0" in url

    @responses.activate
    def test_no_length_omits_len_param(self, node):
        responses.get(f"{BASE}/buffer_frame", json={"frame_id": 0})
        node.get_buffer_frame("n2_buffer")
        url = responses.calls[0].request.url
        assert "name=n2_buffer" in url
        assert "len=" not in url

    @responses.activate
    def test_no_full_frame_is_error_reply_not_none(self, node):
        # kotekan reports a peek miss as HTTP 402; that's a meaningful
        # reply ("try again" / "enable peek_hold"), not an outage.
        responses.get(f"{BASE}/buffer_frame", status=402)
        frame = node.get_buffer_frame("n2_buffer", length=0)
        assert frame is not None
        assert "no full frame" in frame["error"]

    @responses.activate
    def test_unknown_buffer_is_error_reply_not_none(self, node):
        # 404 = kotekan doesn't know the buffer (idle kotekan, stale
        # buffer name, or a kotekan predating /buffer_frame) — must not
        # masquerade as "unreachable".
        responses.get(f"{BASE}/buffer_frame", status=404)
        frame = node.get_buffer_frame("gone_buffer", length=0)
        assert frame is not None
        assert "no buffer named" in frame["error"]
        assert "gone_buffer" in frame["error"]

    @responses.activate
    def test_serialisation_failure_is_error_reply_not_none(self, node):
        # 500 = kotekan reached the frame but couldn't serialise it
        # (seen live on dpdk-produced buffers with an attached but
        # never-populated metadata object).  A reply about that frame,
        # not an outage — reporting it as "unreachable" sent operators
        # looking for a network problem that wasn't there.
        responses.get(f"{BASE}/buffer_frame", status=500)
        frame = node.get_buffer_frame("packet_bitmap", length=0)
        assert frame is not None
        assert "could not serialise" in frame["error"]
        assert "packet_bitmap" in frame["error"]

    @responses.activate
    def test_one_quick_retry_on_transport_failure(self, node):
        payload = {"buffer": "n2_buffer", "frame_id": 3}
        responses.get(f"{BASE}/buffer_frame", body=ConnectionError())
        responses.get(f"{BASE}/buffer_frame", json=payload)
        assert node.get_buffer_frame("n2_buffer", length=0) == payload
        assert len(responses.calls) == 2

    @responses.activate
    def test_unreachable(self, node):
        responses.get(f"{BASE}/buffer_frame", body=ConnectionError())
        assert node.get_buffer_frame("n2_buffer") is None


class TestGetPipelineDot:
    # kotekan's layout lines carry these; they are the whole reason the
    # decoding below has to be pinned rather than negotiated.
    DOT = ('digraph pipeline {\n'
           '  "host_buf" [label=<host_buf<BR/>int8 P:2 × D:64<BR/>'
           'ndarray · chordMetadata>];\n}\n')

    @responses.activate
    def test_returns_dot_text(self, node):
        responses.get(f"{BASE}/pipeline_dot", body=self.DOT,
                      content_type="text/vnd.graphviz; charset=utf-8")
        assert node.get_pipeline_dot() == self.DOT

    @responses.activate
    def test_asks_for_no_urls(self, node):
        # kotekan's per-buffer links are relative to the node, so they
        # would resolve against choco; the inline view has its own click
        # handler on those same nodes.
        responses.get(f"{BASE}/pipeline_dot", body=self.DOT)
        node.get_pipeline_dot()
        assert "urls=0" in responses.calls[0].request.url

    @responses.activate
    def test_asks_for_no_section_boxes(self, node):
        # A config section holds one copy of a stage per NUMA half; boxing
        # them tangles the two halves' edges.
        responses.get(f"{BASE}/pipeline_dot", body=self.DOT)
        node.get_pipeline_dot()
        assert "cluster=0" in responses.calls[0].request.url

    @responses.activate
    def test_decoded_as_utf8_without_a_charset(self, node):
        # kotekan before the charset fix labels the body `text/vnd.graphviz`
        # with no charset -- which HTTP defines as ISO-8859-1, and requests
        # believes it.  Left alone, every `×` and `·` arrives as mojibake.
        responses.get(f"{BASE}/pipeline_dot", body=self.DOT.encode("utf-8"),
                      content_type="text/vnd.graphviz")
        out = node.get_pipeline_dot()
        assert out == self.DOT
        assert "×" in out and "·" in out

    @responses.activate
    def test_unreachable(self, node):
        responses.get(f"{BASE}/pipeline_dot", body=ConnectionError())
        assert node.get_pipeline_dot() is None


class TestGetLogs:
    LINES = [
        {"time": 1793903562.9375, "level": "INFO", "msg": "Number of CUDA GPUs: 2"},
        {"time": 1793903565.2336, "level": "WARNING",
         "msg": "/dpdk: Port 0: NIC dropped 374536 packets"},
    ]

    @responses.activate
    def test_returns_the_lines(self, node):
        responses.get(f"{BASE}/logs", json=self.LINES)
        assert node.get_logs() == self.LINES

    @responses.activate
    def test_buffer_off_is_error_reply_not_none(self, node):
        # kotekan answers 404 when its config has no log_buffer: true,
        # and a build from before the endpoint answers 404 too: a fact
        # about the node, not an outage.
        responses.get(f"{BASE}/logs", status=404)
        reply = node.get_logs()
        assert reply is not None
        assert "log_buffer" in reply["error"]

    @responses.activate
    def test_one_quick_retry_on_transport_failure(self, node):
        responses.get(f"{BASE}/logs", body=ConnectionError())
        responses.get(f"{BASE}/logs", json=self.LINES)
        assert node.get_logs() == self.LINES
        assert len(responses.calls) == 2

    @responses.activate
    def test_unreachable(self, node):
        responses.get(f"{BASE}/logs", body=ConnectionError())
        responses.get(f"{BASE}/logs", body=ConnectionError())
        assert node.get_logs() is None

    @responses.activate
    def test_malformed_reply_is_none(self, node):
        responses.get(f"{BASE}/logs", json={"not": "a list"})
        assert node.get_logs() is None
