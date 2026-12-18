"""Tests for the baseband trigger relay: ``choco.trigger`` and the route.

An outside telescope's request reaches choco through the site proxy.  The
route admits only the proxy (address and trigger secret), rebuilds the
request from strictly parsed values, and sends it to the running nodes.
"""

import copy
import json
import math
import time

import pytest
from tests import fakehttp as responses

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


def _claim(log, event_id, now, size=0, raw=False, dm=0.0, cfg=CFG):
    return log.claim(event_id, now, cfg, size, raw, dm)[0]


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
        ({"min_interval_s": 600}, "min_interval_s"),
        ({"write_mb_s": 0}, "write_mb_s"),
        ({"sweep_s_per_dm": -1}, "sweep_s_per_dm"),
        ({"channels": 7424.0}, "channels"),
        ({"typo": 1}, "unknown key"),
    ])
    def test_a_bad_block_is_refused(self, change, word):
        with pytest.raises(ValueError, match=word):
            trigger.parse_config({**BLOCK, **change})

    def test_the_proxy_is_known_by_address_and_secret(self):
        assert trigger.authorized(CFG, PROXY, SECRET)
        assert trigger.authorized(CFG, f"::ffff:{PROXY}", SECRET)   # a dual-stack bind
        assert not trigger.authorized(CFG, "10.220.1.14", SECRET)
        assert not trigger.authorized(CFG, PROXY, "wrong")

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

    def test_a_target_stands_for_its_beam(self):
        held = {"B0531+21": {"slot": 9}, "fence 0": {"slot": 0, "fixed": [180.0, 60.9]}}
        req = trigger.parse_request(json.dumps({**BODY, "target": "B0531+21"}).encode(),
                                    CFG, "chime", NOW, held=held)
        assert (req["beamformed"], req["beams"], req["target"]) == (True, [9], "B0531+21")
        assert trigger.kotekan_request(req) == {
            **BODY, "file_path": req["file_path"], "beamformed": True, "beams": [9]}
        assert trigger.beam_targets(CFG, req, held) == ["B0531+21"]

    @pytest.mark.parametrize("held", [None, {}, {"B0531+21": {"slot": 16}}, {"Crab": {"slot": 1}}])
    def test_a_target_without_a_beam_is_refused(self, held):
        with pytest.raises(trigger.Refused) as e:
            trigger.parse_request(json.dumps({**BODY, "target": "B0531+21"}).encode(),
                                  CFG, "chime", NOW, held=held)
        assert e.value.reason == "no_beam"

    @pytest.mark.parametrize("change", [
        {"target": 9}, {"target": ""}, {"target": "a/b"}, {"target": None},
        {"target": "B0531+21", "beams": [9]}, {"target": "B0531+21", "beamformed": False},
        {"ra_deg": 83.6}, {"dec_deg": 22.0}, {"ra_deg": "83.6", "dec_deg": 22.0},
        {"ra_deg": True, "dec_deg": 22.0},
    ])
    def test_a_bad_target_or_position_is_malformed(self, change):
        with pytest.raises(trigger.Refused) as e:
            _parse(**change)
        assert e.value.reason == "malformed"

    def test_a_position_is_kept_and_not_sent(self):
        req = _parse(ra_deg=83.6331, dec_deg=-22)
        assert (req["ra_deg"], req["dec_deg"]) == (83.6331, -22.0)
        assert trigger.kotekan_request(req) == {**BODY, "file_path": req["file_path"]}
        brief = trigger.summarize({"request": req})
        assert (brief["ra_deg"], brief["dec_deg"], brief["target"]) == (83.6331, -22.0, None)
        for change in ({"ra_deg": 360.5, "dec_deg": 0}, {"ra_deg": 0, "dec_deg": 91}):
            with pytest.raises(trigger.Refused) as e:
                _parse(**change)
            assert e.value.reason == "out_of_range"

    @pytest.mark.parametrize("change", [
        {"beams": [0]}, {"beamformed": False, "beams": [0]}, {"beamformed": "yes"},
        {"beamformed": 1}, {"beamformed": True, "beams": []},
        {"beamformed": True, "beams": [1, 1]}, {"beamformed": True, "beams": [-1]},
        {"beamformed": True, "beams": [16]},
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
        {"dm": "350"}, {"dm_error": 5.1}, {"dm_error": -0.1},
        {"file_path": "../x"}, {"file_path": "/abs"}, {"file_path": "a//b"},
        {"file_path": "a.b"}, {"file_path": 3}, {"file_path": "a" * 200},
        {"extra": 1},
    ])
    def test_a_bad_field_is_refused(self, change):
        with pytest.raises(trigger.Refused):
            _parse(**change)

    def test_the_limits_themselves_pass(self):
        req = _parse(duration_nano=10 ** 10, dm_error=5, dm=0)
        assert req["duration_nano"] == 10 ** 10 and req["dm_error"] == 5.0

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

    def test_a_dump_larger_than_choco_ever_forwards_is_refused(self):
        _parse(duration_nano=10 ** 10, beamformed=True)          # every beam, 1.5 s: 143 GB
        cfg = trigger.parse_config({**BLOCK, "max_backlog_gb": 100})
        with pytest.raises(trigger.Refused, match="143 GB") as e:
            trigger.parse_request(json.dumps({**BODY, "duration_nano": 10 ** 10,
                                              "beamformed": True}).encode(), cfg, "chime", NOW)
        assert e.value.reason == "out_of_range"
        cfg = trigger.parse_config({**BLOCK, "max_gb_per_day": 10})
        with pytest.raises(trigger.Refused) as e:
            trigger.parse_request(json.dumps(BODY).encode(), cfg, "chime", NOW)
        assert e.value.reason == "out_of_range"


class TestDumpBytes:
    BEAM_FRAME = 1024 * 4 + 96              # a frame of one beam and its metadata
    RAW_FRAME = 4096 * 128 + 96

    def test_the_measured_beam_dump(self):
        """Two beams, 0.5 s: 97 frames of every frequency (13 of 8192 samples
        on 2026-12-13, 6.34 GB)."""
        req = {"duration_nano": 500_000_000, "dm_error": 0.0, "beamformed": True,
               "beams": [0, 1]}
        assert trigger.dump_bytes(CFG, req) == 7424 * 2 * 97 * self.BEAM_FRAME

    def test_the_longest_dumps(self):
        long = {"duration_nano": 10 ** 10, "dm_error": 0.0}
        assert trigger.dump_bytes(CFG, long) == 7424 * 73 * self.RAW_FRAME
        assert trigger.dump_bytes(CFG, {**long, "beamformed": True}) == \
            7424 * 288 * 16 * self.BEAM_FRAME

    def test_a_beam_the_nodes_lack_is_not_counted(self):
        req = {"duration_nano": 1000, "dm_error": 0.0, "beamformed": True,
               "beams": list(range(20))}
        assert trigger.dump_bytes(CFG, req) == 7424 * 16 * 2 * self.BEAM_FRAME

    def test_the_dm_error_widens_the_low_channels_as_kotekan_does(self):
        req = {"duration_nano": 1000, "beamformed": True, "beams": [0]}
        assert trigger.dump_bytes(CFG, {**req, "dm_error": 0.0}) == 7424 * 2 * self.BEAM_FRAME
        # 150 MHz: 2 x 4149 s MHz^2 x 5 x (1/150^2 - 1/400^2) = 1.58 s, cut to 1.5 s
        cfg = trigger.parse_config({**BLOCK, "channels": 1})
        assert trigger.dump_bytes(cfg, {**req, "dm_error": 5.0}) == 288 * self.BEAM_FRAME
        # 400 MHz, the reference: no widening
        cfg = trigger.parse_config({**BLOCK, "channels": 1, "min_freq_mhz": 400})
        assert trigger.dump_bytes(cfg, {**req, "dm_error": 5.0}) == 2 * self.BEAM_FRAME
        # the whole band: every channel but those near 400 MHz is wider
        wide = trigger.dump_bytes(CFG, {**req, "dm_error": 1.0})
        assert 7424 * 2 * self.BEAM_FRAME < wide < 7424 * 72 * self.BEAM_FRAME


class TestTriggerLog:
    def test_a_forwarded_event_is_remembered_across_a_restart(self, tmp_path):
        log = trigger.TriggerLog(tmp_path / "t" / "log.jsonl")
        assert _claim(log, 7, NOW) is None and _claim(log, 7, NOW) == "duplicate"
        log.record("forwarded", sender="chime", event_id=7)
        log.record("malformed", sender="chime")
        assert log.counts == {**dict.fromkeys(trigger.RESULTS, 0),
                              "forwarded": 1, "malformed": 1}
        again = trigger.TriggerLog(tmp_path / "t" / "log.jsonl")
        # whoever sends it: kotekan's receiver names the files by the id alone
        assert _claim(again, 7, NOW) == "duplicate" and _claim(again, 8, NOW) is None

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

    def test_beam_dumps_fill_the_backlog_and_it_drains(self, tmp_path):
        log = trigger.TriggerLog(tmp_path / "log.jsonl")
        gb = 10 ** 9
        assert _claim(log, 1, NOW, 100 * gb) is None
        reason, fields = log.claim(2, NOW, CFG, 50 * gb, False, 0.0)
        assert reason == "too_soon" and fields["retry_after_s"] == pytest.approx(5 * gb / 300e6)
        assert _claim(log, 2, NOW + 17, 50 * gb) is None        # 5.1 GB written by then
        assert _claim(log, 3, NOW + 17, 1 * gb) == "too_soon"

    def test_a_dump_of_the_inputs_waits_for_the_last_one(self, tmp_path):
        log = trigger.TriggerLog(tmp_path / "log.jsonl")
        gb = 10 ** 9
        reason, fields = log.claim(1, NOW, CFG, 60 * gb, True, 100.0)
        assert reason is None and fields == {"bytes": 60 * gb,
                                             "busy_until": pytest.approx(NOW + 15.8 + 200)}
        assert _claim(log, 2, NOW + 215, gb, raw=True) == "too_soon"
        assert _claim(log, 2, NOW + 216, gb, raw=True) is None

    def test_the_two_kinds_do_not_wait_for_each_other(self, tmp_path):
        """Each has its own buffers on the nodes; only the daily volume is shared."""
        log = trigger.TriggerLog(tmp_path / "log.jsonl")
        assert _claim(log, 1, NOW, 284 * 10 ** 9, raw=True) is None
        assert _claim(log, 2, NOW, 140 * 10 ** 9) is None
        assert _claim(log, 3, NOW, 10 ** 9, raw=True) == "too_soon"
        log = trigger.TriggerLog(tmp_path / "other.jsonl")
        assert _claim(log, 1, NOW, 140 * 10 ** 9) is None
        assert _claim(log, 2, NOW, 284 * 10 ** 9, raw=True) is None

    def test_the_daily_limit(self, tmp_path):
        log = trigger.TriggerLog(tmp_path / "log.jsonl")
        cfg = trigger.parse_config({**BLOCK, "max_gb_per_day": 2, "write_mb_s": 1e6})
        gb = 10 ** 9
        assert _claim(log, 1, NOW, gb, cfg=cfg) is None
        assert _claim(log, 2, NOW + 100, gb, cfg=cfg) is None
        reason, fields = log.claim(3, NOW + 200, cfg, gb, False, 0.0)
        assert reason == "daily_limit" and fields["retry_after_s"] == pytest.approx(86200)
        assert _claim(log, 3, NOW + 86400, gb, cfg=cfg) is None

    def test_the_limit_of_a_target(self, tmp_path):
        """By target, across a restart, and free again for the next transit."""
        path = tmp_path / "log.jsonl"
        log, now = trigger.TriggerLog(path), time.time()
        for i in range(100):
            reason, fields = log.claim(i, now, CFG, 1, False, 0.0, ["Crab"])
            assert reason is None
            log.record("forwarded", event_id=i, **fields)
        for log in (log, trigger.TriggerLog(path)):
            reason, fields = log.claim(200, now + 600, CFG, 1, False, 0.0, ["B1937+21", "Crab"])
            assert reason == "beam_limit"
            assert fields["retry_after_s"] == pytest.approx(43200 - 600, abs=5)
            assert log.claim(201, now + 600, CFG, 1, False, 0.0, ["B1937+21"])[0] is None
            assert log.claim(202, now + 86164, CFG, 1, False, 0.0, ["Crab"])[0] is None

    def test_the_targets_of_a_request(self):
        held = {"Crab": {"slot": 8}, "fence 0": {"slot": 0}}
        assert trigger.beam_targets(CFG, {"beamformed": True, "beams": [8, 9]}, held) \
            == ["Crab", "beam 9"]
        assert len(trigger.beam_targets(CFG, {"beamformed": True}, None)) == CFG["beams"]
        assert trigger.beam_targets(CFG, {}, held) == []

    def test_the_budget_survives_a_restart(self, tmp_path):
        path = tmp_path / "log.jsonl"
        log = trigger.TriggerLog(path)
        now = time.time()
        gb = 10 ** 9
        for event_id, size, raw in ((1, 100 * gb, True), (2, 140 * gb, False)):
            reason, fields = log.claim(event_id, now, CFG, size, raw, 0.0)
            log.record("forwarded", sender="chime", event_id=event_id, **fields)
        again = trigger.TriggerLog(path)
        assert _claim(again, 3, now + 1, 10 * gb) == "too_soon"
        assert _claim(again, 3, now + 1, gb, raw=True) == "too_soon"
        assert _claim(again, 3, now + 400, gb, raw=True) is None
        cfg = trigger.parse_config({**BLOCK, "max_gb_per_day": 250})
        assert _claim(again, 4, now + 1000, 20 * gb, cfg=cfg) == "daily_limit"


@pytest.fixture
def app(configs_dir, tmp_path, monkeypatch):
    cfg = copy.deepcopy(_DEFAULT_CONFIG)
    cfg["configs_dir"] = str(configs_dir)
    cfg["baseband_trigger"] = dict(BLOCK)
    app = create_app(config=cfg)
    app.config["TESTING"] = True
    app.config["state_dir"] = tmp_path / "state"
    monkeypatch.setattr("choco.web_beams.time.time", lambda: NOW)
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
    def test_a_second_dump_of_the_inputs_waits_for_the_first(self, app, client):
        _kotekan(app)
        assert _post(client).status_code == 202
        resp = _post(client, body={**BODY, "event_id": 123457})
        size = trigger.dump_bytes(app.config["trigger_cfg"], BODY)   # 0.1 s of every input
        assert 23e9 < size < 40e9                     # widened by its DM error of 0.5
        busy = 0.158 * BODY["dm"] + size / 300e6
        assert resp.status_code == 429 and int(resp.headers["Retry-After"]) == math.ceil(busy)
        assert len(_sent()) == 2
        assert [r["result"] for r in _records(app)] == ["forwarded", "too_soon"]
        rec = _records(app)[0]
        assert rec["bytes"] == size and "backlog_bytes" not in rec
        assert rec["busy_until"] == pytest.approx(NOW + busy)

    @responses.activate
    def test_a_dump_of_the_beams_goes_beside_it(self, app, client):
        _kotekan(app)
        assert _post(client).status_code == 202
        beams = {**BODY, "event_id": 123457, "beamformed": True, "beams": [0, 1]}
        assert _post(client, body=beams).status_code == 202
        assert "busy_until" not in _records(app)[1]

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
        app.config["trigger_cfg"] = trigger.parse_config({**BLOCK, "max_gb_per_day": 30,
                                                          "max_beam_dumps": 1})
        _post(client)                                              # forwarded, 28 GB
        _post(client)                                              # duplicate
        _post(client, body={**BODY, "event_id": 123457})           # too_soon
        _post(client, body={**BODY, "event_id": 123458, "duration_nano": 500_000_000,
                            "beamformed": True, "beams": [0, 1]})  # daily_limit, 7 GB
        for event_id in (123459, 123460):                          # forwarded, beam_limit
            _post(client, body={**BODY, "event_id": event_id, "duration_nano": 1_000_000,
                                "dm_error": 0.0, "beamformed": True, "beams": [2]})
        _post(client, body={**BODY, "file_path": "../../etc"})     # malformed
        _post(client, body={**BODY, "dm": 1e9})                    # out_of_range
        _post(client, body={**BODY, "start_unix_seconds": 1})      # outside_window
        _post(client, headers={**HEADERS, trigger.SENDER_HEADER: "nobody"})
        _post(client, body={**BODY, "target": "B0531+21"})         # no_beam
        assert {r["result"] for r in _records(app)} == set(trigger.RESULTS)


SCHEDULED = {**BODY, "event_id": 179610000000010, "dm": 71.0151, "dm_error": 0.0,
             "duration_nano": 4454000, "beamformed": True, "beams": [10]}


def _scheduled(client, body=SCHEDULED, **kw):
    return client.post("/api/trigger/scheduled", data=json.dumps(body),
                       content_type="application/json", **kw)


@pytest.fixture
def on_target(app):
    """The tracking job holds beam 10 on B1937+21."""
    d = app.config["state_dir"] / "tracking"
    d.mkdir(parents=True)
    (d / "state.json").write_text(json.dumps({"beams": {"B1937+21": {"slot": 10}}}))


class TestTarget:
    @responses.activate
    def test_a_named_target_gets_its_beam(self, app, client, on_target):
        _kotekan(app)
        body = {**BODY, "target": "B1937+21", "ra_deg": 294.9107, "dec_deg": 21.5831}
        assert _post(client, body=body).status_code == 202
        sent = json.loads(_sent()[0].request.body)
        assert sent["beams"] == [10] and sent["beamformed"] is True
        assert not set(sent) & set(trigger.CHOCO_FIELDS)
        rec, = _records(app)
        assert rec["targets"] == ["B1937+21"] and rec["request"]["target"] == "B1937+21"
        brief = client.get("/api/triggers").get_json()["forwards"][0]
        assert (brief["target"], brief["beams"], brief["ra_deg"]) == ("B1937+21", [10], 294.9107)

    @responses.activate
    def test_a_target_whose_beam_is_closed_is_refused(self, app, client, on_target):
        _kotekan(app)
        resp = _post(client, body={**BODY, "target": "B0531+21"})
        assert resp.status_code == 400 and "B0531+21" in resp.get_json()["error"]
        assert not _sent() and _records(app)[0]["result"] == "no_beam"


class TestScheduled:
    """choco's own dumps (the pulsardumps job): the loopback route."""

    @responses.activate
    def test_a_dump_goes_to_the_nodes_and_is_recorded_in_brief(self, app, client, on_target):
        _kotekan(app, reply={"12": {"file_name": "x"}})
        resp = _scheduled(client)
        assert resp.status_code == 202 and resp.get_json()["accepted"] == len(_sent()) > 0
        sent = json.loads(_sent()[0].request.body)
        assert sent["file_path"] == "scheduled/2025/11/17/event_179610000000010"
        assert sent["beams"] == [10] and sent["beamformed"] is True
        rec, = _records(app)
        assert rec["sender"] == "scheduled" and rec["targets"] == ["B1937+21"]
        assert "nodes" not in rec and rec["accepted"] == rec["frequencies"] == len(_sent())

    @responses.activate
    def test_it_is_apart_from_the_telescopes_triggers(self, app, client, on_target):
        """Not on the pages, not in the alerting counter, and against its own limit."""
        _kotekan(app)
        app.config["trigger_cfg"] = {**app.config["trigger_cfg"], "max_scheduled_dumps": 1,
                                     "max_beam_dumps": 1}
        assert _scheduled(client).status_code == 202
        resp = _scheduled(client, body={**SCHEDULED, "event_id": 5})
        assert resp.status_code == 429 and resp.get_json()["reason"] == "beam_limit"
        theirs = {**BODY, "beamformed": True, "beams": [10]}
        assert _post(client, body=theirs).status_code == 202
        log = app.config["trigger_log"]
        assert [r["sender"] for r in log.recent] == ["chime"] and list(log.forwards) == [123456]
        assert log.counts["forwarded"] == 1 and log.counts["beam_limit"] == 0
        assert log.scheduled_counts["forwarded"] == 1 and log.scheduled_counts["beam_limit"] == 1
        text = client.get("/metrics").get_data(as_text=True)
        assert 'choco_scheduled_dumps_total{result="forwarded"} 1' in text
        again = trigger.TriggerLog(log.path)
        assert again.claim(6, NOW, app.config["trigger_cfg"], 1, False, 0.0, ["B1937+21"],
                           scheduled=True)[0] == "beam_limit"

    @pytest.mark.parametrize("change", [
        {"beams": [3]},                 # on no target
        {"beams": [10, 11]},
        {"beamformed": False, "beams": None},
    ])
    @responses.activate
    def test_only_one_beam_that_is_on_a_target(self, app, client, on_target, change):
        body = {k: v for k, v in {**SCHEDULED, **change}.items() if v is not None}
        assert _scheduled(client, body=body).status_code == 400 and not _sent()

    def test_a_remote_peer_must_log_in(self, app, client):
        resp = _scheduled(client, environ_base={"REMOTE_ADDR": PROXY})
        assert resp.status_code == 302

    def test_no_telescope_is_named_as_chocos_own(self, app, client):
        with pytest.raises(ValueError, match="choco's own"):
            trigger.parse_config({**BLOCK, "senders": ["chime", "scheduled"]})
        resp = _post(client, headers={**HEADERS, trigger.SENDER_HEADER: "scheduled"})
        assert resp.status_code == 400


def test_load_config_checks_the_block(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text("server: {secret_key: " + "k" * 40 + "}\n"
                    "baseband_trigger: {peer: 10.220.1.13, secret: short, senders: [chime]}\n")
    with pytest.raises(ValueError, match="baseband_trigger.secret"):
        load_config(path)
