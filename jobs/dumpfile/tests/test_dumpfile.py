"""The dumpfile job: when a dump is whole, and the file made of it."""

import json
import os

import h5py
import numpy as np
import pytest

import dumpfile
from dumpfile import FRAME_BYTES, HDR, INPUTS, SAMPLE_NS, SAMPLES

T0 = 1796662132
FPGA0 = (T0 - 100) * 10 ** 9 + 3890
EVENT = 10106
LATE = T0 + 10 ** 6


@pytest.fixture
def setup(tmp_path, monkeypatch):
    """A dump of 1535-1537 (300 MHz) by two nodes, its DM error making
    each frequency another length, and everything the job reads."""
    cfg = dumpfile.load_config(None) | {
        "trigger_record": str(tmp_path / "triggers.jsonl"), "dump_root": str(tmp_path / "raw"),
        "dumpplot_state": str(tmp_path / "plots.json"), "n2_root": str(tmp_path / "subset"),
        "out_root": str(tmp_path / "out")}
    dm, rng = 242.4, np.random.default_rng(1)
    want, data = {}, {}
    for freq_id, length in ((1535, 9000), (1536, 8192), (1537, 8200)):
        mhz = freq_id * dumpfile.COARSE_CHANNEL_MHZ
        delay = 4148.808 * dm * (mhz ** -2 - 400.0 ** -2) / (SAMPLE_NS * 1e-9)
        want[freq_id] = (100 * 10 ** 9 // SAMPLE_NS + round(delay) - (length - 8000) // 2, length)
        data[freq_id] = rng.integers(1, 256, (length, INPUTS), np.uint8)
    dump = tmp_path / "raw" / f"baseband_raw_{EVENT}"
    dump.mkdir(parents=True)

    def raw(freq_id, drop=()):
        start, length = want[freq_id]
        with open(dump / f"baseband_{EVENT}_{freq_id}.data", "wb") as f:
            for k, at in enumerate(range(0, length, SAMPLES)):
                if k in drop:
                    continue
                h = np.zeros(1, HDR)
                h["event_id"], h["freq_id"], h["num_elements"] = EVENT, freq_id, INPUTS
                h["event_start_fpga"], h["event_end_fpga"] = start, start + length
                h["frame_fpga_seq"], h["fpga0_ns"] = start + at, FPGA0
                h["valid_to"] = min(SAMPLES, length - at)
                frame = np.full((SAMPLES, INPUTS), 77, np.uint8)        # junk past valid_to
                part = data[freq_id][at: at + SAMPLES]
                frame[:len(part)] = part
                f.write(h.tobytes() + frame.tobytes())
    for freq_id in want:
        raw(freq_id)
    with h5py.File(dump / "digital_gains.h5", "w") as f:
        f.attrs["notes"] = "x"
        f["gain_coeff"] = np.ones((1, 4, INPUTS), np.complex64)
        f.create_dataset("update_id", data=[b"digitalgain_1"], dtype=h5py.string_dtype())
        f["index_map/freq"] = np.arange(4.0)

    acq = tmp_path / "subset" / "acq_20261207_020415_362386921"
    for d in (acq, tmp_path / "subset" / "acq_20261208_020415_362386921"):
        d.mkdir(parents=True)
    with h5py.File(acq / "vis_1.h5", "w") as f:
        labels = [f"{r}{c:02d}{p}".encode() for p in "XY" for r in "ABCDEFGH" for c in range(1, 9)]
        f.create_dataset("index_map/label", data=labels, dtype=h5py.string_dtype())
        for name in dumpfile.INPUT_MAPS[1:]:
            f[f"index_map/{name}"] = np.arange(INPUTS)
        for name in dumpfile.GEOMETRY:
            f.attrs[name] = 1.5

    def reply(freq_id):
        return {str(freq_id): {"file_name": "x", "start_fpga": want[freq_id][0],
                               "length_fpga": want[freq_id][1]}}
    rec = {"event_id": EVENT, "result": "forwarded", "sender": "chime", "time": "2026-12-07",
           "nodes": {"cx/cx1": {**reply(1535), **reply(1537)}, "cx/cx2": reply(1536)},
           "request": {"dm": dm, "dm_error": 0.5, "duration_nano": 10 ** 8, "event_id": EVENT,
                       "start_unix_seconds": T0, "start_unix_nano": 5}}

    def record():
        (tmp_path / "triggers.jsonl").write_text(
            json.dumps({"event_id": EVENT, "result": "duplicate"}, sort_keys=True) + "\n"
            + json.dumps(rec, sort_keys=True) + "\n")
    record()
    (tmp_path / "plots.json").write_text(
        json.dumps({"events": {str(EVENT): {"status": "plotted"}}}))
    forwards = [{"event_id": EVENT, "files": 3, "unix": T0 + 5, "beamformed": False}]
    monkeypatch.setattr(dumpfile, "get_json", lambda url, path: {"forwards": forwards})
    state_dir = tmp_path / "state"
    state_dir.mkdir()

    class S:
        pass
    s = S()
    s.cfg, s.state_dir, s.want, s.data, s.dump, s.raw = cfg, state_dir, want, data, dump, raw
    s.rec, s.record, s.tmp, s.forwards = rec, record, tmp_path, forwards
    s.out = tmp_path / "out" / f"baseband_{EVENT}.h5"
    s.entry = lambda: json.loads((state_dir / "state.json").read_text())["events"][str(EVENT)]
    s.settled = max(p.stat().st_mtime for p in dump.iterdir()) + cfg["settle_s"] + 1
    return s


def test_every_sample_is_in_the_file_at_its_time(setup):
    s = setup
    before = {p.name: p.read_bytes() for p in s.dump.iterdir()}
    rc, facts = dumpfile.run(s.cfg, s.state_dir, now=s.settled)
    assert (rc, facts) == (0, {"assembled": EVENT, "waiting": []})
    assert s.entry()["status"] == "assembled" and s.entry()["bytes"] == s.out.stat().st_size
    with h5py.File(s.out) as f:
        b = f["baseband"]
        assert b.chunks == (1, b.shape[1], INPUTS) and b.shape[0] == 3
        assert 9000 <= b.shape[1] <= 9001                       # the longest, and a rounding
        for i, freq_id in enumerate((1535, 1536, 1537)):
            a, n = f["first_sample"][i], f["num_samples"][i]
            assert np.array_equal(b[i, a:a + n], s.data[freq_id])
            assert not b[i, :a].any() and not b[i, a + n:].any()
            assert (f["start_fpga"][i] + a, n) == s.want[freq_id]
        # Dedispersed: the middles of the windows line up.
        mid = f["first_sample"][:] + f["num_samples"][:] / 2
        assert np.ptp(mid) <= 2
        assert f.attrs["fpga0_unix_ns"] == FPGA0 and f.attrs["dm"] == 242.4
        assert f.attrs["missing"] == ""
        assert np.array_equal(f["samples_present"][:], f["num_samples"][:])
        assert f["index_map/freq"]["centre"][1] == 300.0
        assert f["index_map/label"][48] == b"G01X" and f["index_map/label"][127] == b"H08Y"
        assert f["digital_gains/update_id"][0] == b"digitalgain_1"
        assert f["telescope"].attrs["dish_coelev_deg"] == 1.5
        assert "acq_20261207_" in f.attrs["inputs_from"]
    assert {p.name: p.read_bytes() for p in s.dump.iterdir()} == before     # nothing deleted
    assert [p.name for p in s.out.parent.iterdir()] == [s.out.name]
    s.out.unlink()
    assert dumpfile.run(s.cfg, s.state_dir, now=LATE)[1]["assembled"] is None   # once


@pytest.mark.parametrize("spoil, said, came", [
    (lambda s: s.raw(1536, drop=(0,)), "1 of 3 files not the promised size (frequency 1536)",
     {1536: [(4096, 8192)]}),
    (lambda s: s.raw(1535, drop=(1,)), "not the promised size", {1535: [(0, 4096), (8192, 9000)]}),
    (lambda s: os.truncate(s.dump / f"baseband_{EVENT}_1537.data", FRAME_BYTES + 5000),
     "not the promised size", {1537: [(0, 4096)]}),
    (lambda s: (s.dump / f"baseband_{EVENT}_1537.data").unlink(), "1 of 3 files absent",
     {1537: []}),
    (lambda s: (s.dump / f"baseband_{EVENT}_1535.data").unlink(), "1 of 3 files absent",
     {1535: []}),
    (lambda s: (s.dump / ".baseband_1.lock").touch(), "lock file", {}),
    (lambda s: (s.dump / "digital_gains.h5").unlink(), "no digital_gains.h5", {}),
    (lambda s: (s.rec["nodes"].update({"cx/cx3": None}), s.record()), "nothing from cx/cx3", {}),
])
def test_what_did_not_come_is_zero(setup, spoil, said, came):
    s = setup
    spoil(s)
    assert dumpfile.run(s.cfg, s.state_dir, now=T0 + 100)[1] == {"assembled": None,
                                                                 "waiting": [EVENT]}
    assert said in s.entry()["lacks"][0] and not s.out.exists()         # it waits first
    assert dumpfile.run(s.cfg, s.state_dir, now=s.settled + LATE)[0] == 0
    assert s.entry()["status"] == "assembled" and said in s.entry()["missing"][0]
    with h5py.File(s.out) as f:
        assert said in f.attrs["missing"] and f.attrs["fpga0_unix_ns"] == FPGA0
        for i, freq_id in enumerate((1535, 1536, 1537)):
            a, n = f["first_sample"][i], f["num_samples"][i]
            expected = np.zeros_like(s.data[freq_id])
            for lo, hi in came.get(freq_id, [(0, n)]):
                expected[lo:hi] = s.data[freq_id][lo:hi]
            assert np.array_equal(f["baseband"][i, a:a + n], expected)
            assert f["samples_present"][i] == expected.any(axis=1).sum()
            assert (f["start_fpga"][i] + a, n) == s.want[freq_id]


def test_an_incomplete_entry_of_before_is_assembled(setup):
    """Such dumps got no file until 2026-12-16."""
    s = setup
    s.raw(1536, drop=(0,))
    (s.state_dir / "state.json").write_text(json.dumps(
        {"events": {str(EVENT): {"status": "incomplete", "lacks": ["x"]}}}))
    assert dumpfile.run(s.cfg, s.state_dir, now=s.settled + LATE)[1]["assembled"] == EVENT


def test_a_dump_without_any_frame_fails(setup):
    s = setup
    for path in s.dump.glob("*.data"):
        path.unlink()
    rc, facts = dumpfile.run(s.cfg, s.state_dir, now=s.settled + LATE)
    assert rc == 2 and "no frame" in facts["degraded"][0] and list(s.out.parent.iterdir()) == []


def test_it_waits_for_quiet_and_for_the_plot(setup):
    s = setup
    s.forwards[0]["unix"] = s.settled - 1200
    dumpfile.run(s.cfg, s.state_dir, now=s.settled - 60)
    assert "stopped changing" in s.entry()["lacks"][0]
    (s.tmp / "plots.json").write_text('{"events": {}}')
    dumpfile.run(s.cfg, s.state_dir, now=s.settled)
    assert "plot" in s.entry()["lacks"][0] and not s.out.exists()


def test_a_frame_that_is_not_the_promised_one_fails(setup):
    s = setup
    path = s.dump / f"baseband_{EVENT}_1536.data"
    raw = bytearray(path.read_bytes())
    raw[FRAME_BYTES:FRAME_BYTES + 96] = raw[:96]                # the first header twice
    path.write_bytes(raw)
    rc, facts = dumpfile.run(s.cfg, s.state_dir, now=LATE * 2)
    assert rc == 2 and "frame_fpga_seq" in facts["degraded"][0]
    assert s.entry()["status"] == "failed" and list(s.out.parent.iterdir()) == []


@pytest.mark.parametrize("spoil", [
    lambda f: f["baseband"].__setitem__((1, 4000, 5), f["baseband"][1, 4000, 5] ^ 1),
    lambda f: f["first_sample"].__setitem__(0, 1),
    lambda f: f["start_fpga"].__setitem__(2, 1),
    lambda f: f["samples_present"].__setitem__(1, 1),
    lambda f: f["digital_gains/gain_coeff"].__setitem__((0, 0, 0), 2),
])
def test_the_verification_finds_a_difference(setup, monkeypatch, spoil):
    s = setup
    write = dumpfile.write

    def wrong(path, *args):
        write(path, *args)
        with h5py.File(path, "r+") as f:
            spoil(f)
    monkeypatch.setattr(dumpfile, "write", wrong)
    rc, facts = dumpfile.run(s.cfg, s.state_dir, now=LATE * 2)
    assert rc == 2 and "verification" in facts["degraded"][0]
    assert list(s.out.parent.iterdir()) == []


def test_dry_run_writes_nothing(setup, capsys):
    s = setup
    rc, facts = dumpfile.run(s.cfg, s.state_dir, dry_run=True, now=LATE * 2)
    assert facts["events"][str(EVENT)]["status"] == "ready"
    assert list(s.state_dir.iterdir()) == [] and not s.out.exists()


def test_config_is_checked(tmp_path):
    path = tmp_path / "c.yaml"
    for text in ("out_root: here\n", "settle_s: 0\n", "remove: true\n"):
        path.write_text(text)
        with pytest.raises(ValueError):
            dumpfile.load_config(path)
