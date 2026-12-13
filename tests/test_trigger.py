"""Tests for the baseband trigger relay: ``choco.trigger`` and the route.

An outside telescope's request reaches choco through the site proxy.  The
route admits only the proxy (address and trigger secret), rebuilds the
request from strictly parsed values, and sends it to the running nodes.
"""

import copy
import json

import pytest
import responses

from choco import trigger
from choco.app import _DEFAULT_CONFIG, create_app, load_config
from choco.state import Mode, NodeStatus

PROXY = "10.220.1.13"
SECRET = "trigger-" * 5
NOW = 1_763_400_000.0
BLOCK = {"peer": PROXY, "secret": SECRET, "senders": ["chime"]}
CFG = trigger.parse_config(BLOCK)
BODY = {"event_id": 123456, "start_unix_seconds": int(NOW) - 20, "start_unix_nano": 250000000,
        "duration_nano": 100000000, "dm": 350.0, "dm_error": 0.5,
        "file_path": "2026/11/17/event_123456"}
HEADERS = {trigger.SECRET_HEADER: SECRET, trigger.SENDER_HEADER: "chime"}
FROM_PROXY = {"environ_base": {"REMOTE_ADDR": PROXY}}


def _parse(body=None, sender="chime", **changes):
    data = body if body is not None else json.dumps({**BODY, **changes}).encode()
    return trigger.parse_request(data, CFG, sender, NOW)


class TestParseConfig:
    def test_absent_is_off(self):
        assert trigger.parse_config({}) is None and trigger.parse_config(None) is None

    @pytest.mark.parametrize("change, word", [
        ({"peer": "127.0.0.1"}, "loopback"),
        ({"peer": "proxy"}, "IP address"),
        ({"secret": "short"}, "at least"),
        ({"senders": []}, "senders"),
        ({"senders": ["Bad Name"]}, "senders"),
        ({"max_duration_s": 0}, "max_duration_s"),
        ({"min_interval_s": -1}, "min_interval_s"),
        ({"typo": 1}, "unknown key"),
    ])
    def test_a_bad_block_is_refused(self, change, word):
        with pytest.raises(ValueError, match=word):
            trigger.parse_config({**BLOCK, **change})

    def test_the_secret_may_not_be_the_sign_in_secret(self):
        with pytest.raises(ValueError, match="must differ"):
            trigger.parse_config(BLOCK, proxy_secret=SECRET)


class TestParseRequest:
    def test_the_request_is_rebuilt_with_chocos_path(self):
        req = _parse()
        assert req == {**BODY, "file_path": "chime/2025/11/17/event_123456"}
        assert list(req) == list(trigger.FIELDS)

    def test_a_beam_dump_is_passed_on(self):
        req = _parse(beamformed=True, beams=[3, 0])
        assert req == {**BODY, "file_path": "chime/2025/11/17/event_123456",
                       "beamformed": True, "beams": [0, 3]}
        assert _parse(beamformed=True)["beamformed"] is True
        assert "beamformed" not in _parse(beamformed=False)

    @pytest.mark.parametrize("change", [
        {"beams": [0]}, {"beamformed": False, "beams": [0]}, {"beamformed": "yes"},
        {"beamformed": 1}, {"beamformed": True, "beams": []},
        {"beamformed": True, "beams": [1, 1]}, {"beamformed": True, "beams": [-1]},
        {"beamformed": True, "beams": [trigger.MAX_BEAM + 1]},
        {"beamformed": True, "beams": "0"}, {"beamformed": True, "beams": [True]},
        {"beamformed": True, "beams": [0.0]},
        {"beamformed": True, "beams": list(range(trigger.MAX_BEAMS + 1))},
    ])
    def test_a_bad_beam_request_is_refused(self, change):
        with pytest.raises(trigger.Refused):
            _parse(**change)

    @pytest.mark.parametrize("change", [
        {"event_id": 0}, {"event_id": 2 ** 64}, {"event_id": 1.0}, {"event_id": True},
        {"event_id": "1"}, {"start_unix_seconds": -1}, {"start_unix_nano": 10 ** 9},
        {"duration_nano": 0}, {"duration_nano": 10 ** 10 + 1}, {"dm": -1}, {"dm": 1e9},
        {"dm": "350"}, {"dm_error": 500.1}, {"dm_error": -0.1},
        {"file_path": "../x"}, {"file_path": "/abs"}, {"file_path": "a//b"},
        {"file_path": "a.b"}, {"file_path": 3}, {"file_path": "a" * 200},
        {"extra": 1},
    ])
    def test_a_bad_field_is_refused(self, change):
        with pytest.raises(trigger.Refused):
            _parse(**change)

    def test_the_limits_themselves_pass(self):
        req = _parse(duration_nano=10 ** 10, dm_error=500, dm=0)
        assert req["duration_nano"] == 10 ** 10 and req["dm_error"] == 500.0

    @pytest.mark.parametrize("body", [
        b"", b"[]", b"null", b"{", b"\xff\xfe",
        b'{"event_id": 1, "event_id": 2}',
        json.dumps({**BODY, "dm": 1}).encode().replace(b'"dm": 1', b'"dm": NaN'),
        json.dumps({**BODY, "dm": 1}).encode().replace(b'"dm": 1', b'"dm": 1e999'),
        b"[" * 1500,
        json.dumps({**BODY, "file_path": "x" * 3000}).encode(),
    ])
    def test_a_bad_body_is_refused(self, body):
        with pytest.raises(trigger.Refused):
            _parse(body=body)

    def test_a_missing_field_is_refused(self):
        body = {k: v for k, v in BODY.items() if k != "dm_error"}
        with pytest.raises(trigger.Refused):
            _parse(body=json.dumps(body).encode())

    @pytest.mark.parametrize("offset", [-121, 11])
    def test_a_start_outside_the_window_is_refused(self, offset):
        with pytest.raises(trigger.Refused) as e:
            _parse(start_unix_seconds=int(NOW) + offset, start_unix_nano=0)
        assert e.value.reason == "outside_window"

    def test_an_unknown_sender_is_refused(self):
        with pytest.raises(trigger.Refused) as e:
            _parse(sender="../etc")
        assert e.value.reason == "unknown_sender"


class TestTriggerLog:
    def test_a_forwarded_event_is_remembered_across_a_restart(self, tmp_path):
        log = trigger.TriggerLog(tmp_path / "t" / "log.jsonl")
        assert log.claim(7, NOW, 0) is None and log.claim(7, NOW, 0) == "duplicate"
        log.record("forwarded", sender="chime", event_id=7)
        log.record("malformed", sender="chime")
        assert log.counts == {**dict.fromkeys(trigger.RESULTS, 0),
                              "forwarded": 1, "malformed": 1}
        again = trigger.TriggerLog(tmp_path / "t" / "log.jsonl")
        # whoever sends it: kotekan's receiver names the files by the id alone
        assert again.claim(7, NOW, 0) == "duplicate" and again.claim(8, NOW, 0) is None

    def test_forwards_are_summarized_across_a_restart(self, tmp_path):
        path = tmp_path / "log.jsonl"
        log = trigger.TriggerLog(path)
        log.record("forwarded", sender="chime", event_id=7, request={**BODY, "event_id": 7},
                   nodes={"cx/a": {"1000": {}, "1001": {}}, "cx/b": {}, "cx/c": None})
        log.record("duplicate", sender="chime", event_id=7)
        for again in (log, trigger.TriggerLog(path)):
            fwd = again.forwards[7]
            assert fwd["sender"] == "chime" and fwd["dm"] == 350.0 and fwd["duration_s"] == 0.1
            assert fwd["dm_error"] == 0.5 and fwd["start_unix"] == int(NOW) - 20 + 0.25
            assert (fwd["asked"], fwd["answered"], fwd["files"]) == (3, 1, 2)
            assert fwd["unix"] is not None and list(again.forwards) == [7]

    def test_a_beam_dump_is_summarized_as_one(self, tmp_path):
        log = trigger.TriggerLog(tmp_path / "log.jsonl")
        log.record("forwarded", event_id=7, request={**BODY, "beamformed": True, "beams": [1]})
        log.record("forwarded", event_id=8, request=BODY)
        assert (log.forwards[7]["beamformed"], log.forwards[7]["beams"]) == (True, [1])
        assert (log.forwards[8]["beamformed"], log.forwards[8]["beams"]) == (False, None)

    def test_recent_records_newest_last_across_a_restart(self, tmp_path):
        path = tmp_path / "log.jsonl"
        # A forward every node answered: kotekan names 928 files each, and the
        # line is far longer than any tail a page would read.
        reply = {str(1000 + i): {"file_name": f"baseband_10106_{1000 + i}.data",
                                 "length_fpga": 35456, "start_fpga": 64091732844}
                 for i in range(928)}
        path.write_text(json.dumps({
            "time": "2026-12-07T16:48:56.499+00:00", "result": "forwarded", "sender": "chime",
            "event_id": 10106, "request": {"dm": 242.4},
            "nodes": {f"cx/cx{i}": reply for i in range(8)} | {"cx/cx9": None}}) + "\n"
            + "not json\n")
        assert path.stat().st_size > 512 * 1024
        log = trigger.TriggerLog(path)
        log.record("malformed", sender="chime", error="body too large")
        for again in (log, trigger.TriggerLog(path)):
            got = list(again.recent)
            assert [t["result"] for t in got] == ["forwarded", "malformed"]
            fwd = got[0]
            assert fwd["event_id"] == 10106 and fwd["dm"] == 242.4 and fwd["unix"] == 1796662136.499
            assert (fwd["answered"], fwd["asked"], fwd["files"]) == (8, 9, 8 * 928)
            assert got[1]["event_id"] is None and got[1]["asked"] is None
            assert again.forwards[10106] is fwd

    def test_a_trigger_while_the_nodes_are_busy_is_refused(self, tmp_path):
        log = trigger.TriggerLog(tmp_path / "log.jsonl")
        assert log.claim(1, NOW, 600) is None
        assert log.claim(2, NOW + 599, 600) == "too_soon"
        assert log.claim(2, NOW + 600, 600) is None

    def test_the_hold_off_survives_a_restart(self, tmp_path):
        log = trigger.TriggerLog(tmp_path / "log.jsonl")
        log.record("forwarded", sender="chime", event_id=1, busy_until=NOW + 600)
        again = trigger.TriggerLog(tmp_path / "log.jsonl")
        assert again.claim(2, NOW + 599, 0) == "too_soon"
        assert again.claim(2, NOW + 600, 0) is None

    def test_the_hold_off_grows_with_the_dm(self):
        assert trigger.busy_s(CFG, 0.0) == 600.0
        assert trigger.busy_s(CFG, 1000.0) == pytest.approx(758.0)
        assert trigger.busy_s(trigger.parse_config({**BLOCK, "min_interval_s": 0}), 1000.0) == 0.0


@pytest.fixture
def app(configs_dir, tmp_path, monkeypatch):
    cfg = copy.deepcopy(_DEFAULT_CONFIG)
    cfg["configs_dir"] = str(configs_dir)
    cfg["baseband_trigger"] = dict(BLOCK)
    app = create_app(config=cfg)
    app.config["TESTING"] = True
    app.config["state_dir"] = tmp_path / "state"
    monkeypatch.setattr("choco.web.time.time", lambda: NOW)
    for node in app.config["registry"].nodes.values():
        node.mode = Mode.NORMAL
        node.status = NodeStatus.STARTED
    return app


def _post(client, body=BODY, headers=HEADERS, **kw):
    return client.post("/trigger/baseband", data=json.dumps(body), headers=headers,
                       **(kw or FROM_PROXY))


def _kotekan(app, reply=None):
    for node in app.config["registry"].nodes.values():
        if node.group == "cx":
            responses.add(responses.POST, f"http://{node.host}:{node.port}/baseband",
                          json=reply if reply is not None else {})


def _sent():
    """The POSTs that left choco (the sync workers' probes are GETs)."""
    return [c for c in responses.calls if c.request.method == "POST"]


def _records(app):
    path = app.config["state_dir"] / "server" / "baseband_triggers.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()]


class TestRoute:
    def test_absent_without_the_block(self, configs_dir):
        client = create_app(configs_dir=configs_dir).test_client()
        assert _post(client).status_code == 404
        assert "choco_baseband_triggers_total" not in client.get("/metrics").get_data(as_text=True)

    @pytest.mark.parametrize("headers, addr", [
        (HEADERS, "10.222.0.54"),                                  # right secret, wrong peer
        ({**HEADERS, trigger.SECRET_HEADER: "x" * 40}, PROXY),     # wrong secret
        ({trigger.SENDER_HEADER: "chime"}, PROXY),                 # no secret
        (HEADERS, "127.0.0.1"),                                    # loopback is not the proxy
    ])
    @responses.activate
    def test_only_the_proxy_with_the_secret_gets_in(self, client, headers, addr):
        resp = _post(client, headers=headers, environ_base={"REMOTE_ADDR": addr})
        assert resp.status_code == 403 and not _sent()

    @responses.activate
    def test_a_trigger_goes_to_the_running_cx_nodes(self, app, client):
        _kotekan(app, {"12": {"file_name": "baseband_123456_12.h5"}})
        resp = _post(client)
        assert resp.status_code == 202
        assert resp.get_json() == {"event_id": 123456, "nodes": 2, "accepted": 2,
                                   "file_path": "chime/2025/11/17/event_123456"}
        sent = [json.loads(c.request.body) for c in _sent()]
        assert len(sent) == 2 and all(s == {**BODY, "file_path": "chime/2025/11/17/event_123456"}
                                      for s in sent)
        assert all("/cx" in c.request.url and "recv" not in c.request.url for c in _sent())
        (rec,) = _records(app)
        assert rec["result"] == "forwarded" and set(rec["nodes"]) == {"cx/cx1", "cx/cx2"}

    @responses.activate
    def test_a_node_in_maintenance_or_not_running_is_skipped(self, app, client):
        _kotekan(app)
        nodes = app.config["registry"].nodes
        nodes["cx/cx1"].mode = Mode.MAINTENANCE
        nodes["cx/cx2"].status = NodeStatus.IDLE
        resp = _post(client)
        assert resp.status_code == 202 and resp.get_json()["accepted"] == 0
        assert not _sent()

    @responses.activate
    def test_a_development_node_gets_the_trigger(self, app, client):
        _kotekan(app)
        app.config["registry"].nodes["cx/cx1"].mode = Mode.DEVELOPMENT
        assert _post(client).get_json()["accepted"] == 2

    @responses.activate
    def test_a_repeat_is_refused(self, app, client):
        _kotekan(app)
        assert _post(client).status_code == 202
        assert _post(client).status_code == 409
        assert len(_sent()) == 2
        assert [r["result"] for r in _records(app)] == ["forwarded", "duplicate"]

    @responses.activate
    def test_a_second_event_inside_the_hold_off_is_refused(self, app, client):
        _kotekan(app)
        assert _post(client).status_code == 202
        assert _post(client, body={**BODY, "event_id": 123457}).status_code == 429
        assert len(_sent()) == 2
        assert [r["result"] for r in _records(app)] == ["forwarded", "too_soon"]
        assert _records(app)[0]["busy_until"] == pytest.approx(NOW + 600 + 0.158 * BODY["dm"])

    @responses.activate
    def test_a_bad_request_is_refused_and_recorded(self, app, client):
        resp = _post(client, body={**BODY, "file_path": "../../etc"})
        assert resp.status_code == 400 and not _sent()
        assert _records(app)[0]["result"] == "malformed"
        assert _post(client, headers={**HEADERS, trigger.SENDER_HEADER: "nobody"}).status_code == 400
        assert client.post("/trigger/baseband", data=b"x" * 5000, headers=HEADERS,
                           **FROM_PROXY).status_code == 413

    @responses.activate
    def test_the_counts_reach_metrics(self, app, client):
        _kotekan(app)
        _post(client)
        text = client.get("/metrics").get_data(as_text=True)
        assert 'choco_baseband_triggers_total{result="forwarded"} 1' in text

    def test_every_result_counts_from_zero(self, client):
        """So a rule on the counter's increase sees the first trigger
        after a start."""
        text = client.get("/metrics").get_data(as_text=True)
        for result in trigger.RESULTS:
            assert f'choco_baseband_triggers_total{{result="{result}"}} 0' in text

    @responses.activate
    def test_no_result_is_outside_the_counted_ones(self, app, client):
        _kotekan(app)
        _post(client)                                              # forwarded
        _post(client)                                              # duplicate
        _post(client, body={**BODY, "event_id": 123457})           # too_soon
        _post(client, body={**BODY, "file_path": "../../etc"})     # malformed
        _post(client, body={**BODY, "dm": 1e9})                    # out_of_range
        _post(client, body={**BODY, "start_unix_seconds": 1})      # outside_window
        _post(client, headers={**HEADERS, trigger.SENDER_HEADER: "nobody"})
        assert {r["result"] for r in _records(app)} == set(trigger.RESULTS)


def test_load_config_checks_the_block(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text("server: {secret_key: " + "k" * 40 + "}\n"
                    "baseband_trigger: {peer: 10.220.1.13, secret: short, senders: [chime]}\n")
    with pytest.raises(ValueError, match="baseband_trigger.secret"):
        load_config(path)
