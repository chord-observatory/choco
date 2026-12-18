"""The dumpplot job: the raw files' reduction, the dedispersed plot, and when a dump is plotted."""

import json
import os

import numpy as np
import pytest

import dumpplot

T0 = 1796662132.0
PNG = b"\x89PNG\r\n\x1a\n"


def frames(path, freq_id, seqs, data, time0_fpga=1000, time0_ctime=T0 - 10.0, valid_to=4096):
    """A raw dump file: a frame per FPGA seq, each of *data* (4096 x 128 bytes)."""
    with open(path, "wb") as f:
        for seq in seqs:
            h = np.zeros(1, dumpplot.HDR)
            h["event_id"], h["freq_id"], h["frame_fpga_seq"] = 7, freq_id, seq
            h["time0_fpga"], h["time0_ctime"], h["valid_to"] = time0_fpga, time0_ctime, valid_to
            f.write(h.tobytes())
            f.write(np.asarray(data, np.uint8).tobytes())


def forward(event_id=7, files=2, dm=56.8, start=T0, unix=T0 + 5):
    return {"event_id": event_id, "files": files, "dm": dm, "start_unix": start, "unix": unix,
            "duration_s": 0.1, "sender": "chime"}


class TestReduce:
    def test_power_flags_and_valid_to(self, tmp_path):
        data = np.full((4096, 128), 0x99, np.uint8)        # 1 + 1j: |x|^2 = 2
        data[:, :64] = 0x00                                # half the inputs flagged
        data[8:16] = 0xA8                                  # 2 + 0j: |x|^2 = 4
        data[16:24] = 0x00                                 # every input flagged
        path = tmp_path / "f.data"
        frames(path, 1234, [5000, 9096], data, valid_to=4000)
        freq_id, seq0, pw, ctime, t0f = dumpplot.reduce_file(path)
        assert (freq_id, seq0, ctime, t0f) == (1234, 5000, T0 - 10.0, 1000)
        assert pw.size == (4096 + 4000) // dumpplot.DS
        assert pw[0] == 2.0 and pw[1] == 4.0 and np.isnan(pw[2]) and pw[3] == 2.0
        assert np.isnan(pw[4000 // 8 + 1])                 # past valid_to, before the next frame

    def test_empty_file(self, tmp_path):
        (tmp_path / "f.data").write_bytes(b"\0" * 100)
        assert dumpplot.reduce_file(tmp_path / "f.data") is None

    def test_rows_g_and_h_alone_below_300_mhz(self, tmp_path):
        data = np.full((4096, 128), 0x99, np.uint8)        # |x|^2 = 2
        data[:, 48:64] = data[:, 112:128] = 0xA8           # rows G and H: 4
        for fid in (1535, 1536):                           # 299.8 and 300 MHz
            frames(tmp_path / f"baseband_7_{fid}.data", fid, [5000], data)
        red = dumpplot.reduce_dump(sorted(str(p) for p in tmp_path.iterdir()), 1)
        assert np.all(red["power"][0] == 4) and np.all(red["power"][1] == 2.5)
        assert list(red["inputs"]) == [32, 128]

    def test_dump_by_frequency(self, tmp_path):
        data = np.full((4096, 128), 0x99, np.uint8)
        for fid in (2001, 2000):
            frames(tmp_path / f"baseband_7_{fid}.data", fid, [1000 + fid], data)
        red = dumpplot.reduce_dump(sorted(str(p) for p in tmp_path.iterdir()), 2)
        assert list(red["freq_mhz"]) == [2000 * 0.1953125, 2001 * 0.1953125]
        # A unix time near 1.8e9 s resolves 0.24 us.
        assert red["t_start"][1] - red["t_start"][0] == pytest.approx(5.12e-6, abs=3e-7)
        assert red["power"].shape == (2, 512)


def beam_frames(path, frames_):
    """A beam dump file: a frame per ``(freq_id, beam, seq, value)``, every
    sample of both polarizations ``value + 0j``."""
    from choco import beamdump
    with open(path, "wb") as f:
        for freq_id, beam, seq, value in frames_:
            fr = np.zeros(1, beamdump.FRAME)
            m = fr["meta"]
            m["event_id"], m["freq_id"], m["frame_fpga_seq"] = 7, freq_id, seq
            m["time0_fpga"], m["time0_ctime"], m["valid_to"] = 1000, T0 - 10.0, beamdump.SAMPLES
            m["num_elements"], m["beam_plus_one"] = 4, beam + 1
            m["event_start_fpga"], m["event_end_fpga"] = seq, seq + beamdump.SAMPLES
            fr["data"][..., 0] = value
            f.write(fr.tobytes())


class TestReduceBeams:
    def test_each_beam_by_frequency(self, tmp_path):
        path = tmp_path / "baseband_7_0.data"
        beam_frames(path, [(2001, 0, 3000, 2), (2000, 3, 3000, 1), (2000, 0, 3000, 3),
                           (2001, 3, 3000, 1)])
        red = dumpplot.reduce_beam_dump([path])
        assert list(red) == [0, 3]
        assert list(red[0]["freq_mhz"]) == [2000 * 0.1953125, 2001 * 0.1953125]
        assert red[0]["power"].shape == (2, dumpplot.beamdump.SAMPLES // dumpplot.DS)
        # |X|^2 + |Y|^2
        assert np.all(red[0]["power"][0] == 18) and np.all(red[0]["power"][1] == 8)
        assert np.all(red[3]["power"] == 2)
        assert red[0]["t_start"][0] == pytest.approx(T0 - 10 + 2000 * dumpplot.SAMPLE_S)


class TestPlot:
    def test_a_dispersed_pulse_lines_up(self, tmp_path):
        """A pulse 50 ms after the start at 400 MHz, swept at the DM, as
        kotekan would cut it (each channel's window follows the sweep)."""
        rng = np.random.default_rng(1)
        dm, nt, dt = 100.0, 2000, dumpplot.DS * dumpplot.SAMPLE_S
        f = np.linspace(400, 800, 256)
        delay = dumpplot.KDM_S * dm * (f ** -2 - dumpplot.REF_FREQ_MHZ ** -2)
        t_start = T0 - 0.02 + delay
        power = 100 + rng.normal(0, 1, (f.size, nt)).astype(np.float32)
        k = np.rint((T0 + 0.05 + delay - t_start) / dt).astype(int)
        power[np.arange(f.size), k] += 3.0
        red = {"freq_mhz": f, "t_start": t_start, "power": power}
        facts = dumpplot.plot(red, tmp_path / "p.png", dm, T0, 0.1, "test")
        assert facts["peak_ms"] == pytest.approx(50.0, abs=2 * dt * 1e3)
        assert facts["peak_snr"] > 20 and facts["channels"] == 256
        assert (tmp_path / "p.png").read_bytes()[:8] == PNG

    def test_fewer_inputs_are_not_taken_for_rfi(self, tmp_path):
        """The radiometer level of a channel goes with its number of inputs."""
        rng = np.random.default_rng(1)
        inputs = np.r_[np.full(64, 32), np.full(192, 128)]
        power = (100 + rng.normal(0, 1, (256, 2000)) * np.sqrt(128 / inputs)[:, None]).astype(np.float32)
        red = {"freq_mhz": np.linspace(200, 600, 256), "t_start": np.full(256, T0), "power": power,
               "inputs": inputs}
        assert dumpplot.plot(red, tmp_path / "p.png", 0.0, T0, 0.1, "test")["clean"] == 256


class TestRun:
    @pytest.fixture
    def setup(self, tmp_path, monkeypatch):
        root = tmp_path / "raw"
        state_dir = tmp_path / "state"
        state_dir.mkdir()
        replies = {"forwards": [forward()]}
        monkeypatch.setattr(dumpplot, "get_json", lambda url, path: replies)
        cfg = dumpplot.load_config(None) | {"dump_root": str(root), "procs": 1}

        def dump(event_id=7, fids=(2000, 2001)):
            d = root / f"baseband_raw_{event_id}"
            d.mkdir(parents=True, exist_ok=True)
            for fid in fids:
                frames(d / f"baseband_{event_id}_{fid}.data", fid, [1000 + fid],
                       np.full((4096, 128), 0x99, np.uint8))
            (d / "not_a_dump.txt").write_text("x")
            return d
        return cfg, state_dir, replies, dump

    def events(self, state_dir):
        return json.loads((state_dir / "state.json").read_text())["events"]

    def test_waits_for_the_files_to_settle(self, setup):
        cfg, state_dir, _, dump = setup
        assert dumpplot.run(cfg, state_dir, now=T0 + 60)[1] == {"plotted": None, "waiting": [7]}
        assert self.events(state_dir)["7"]["status"] == "waiting"
        dump()
        newest = max(p.stat().st_mtime for p in (state_dir.parent / "raw").rglob("*.data"))
        dumpplot.run(cfg, state_dir, now=newest + 10)
        assert self.events(state_dir)["7"] == {"files": 2, "expected": 2, "status": "arriving"}
        rc, facts = dumpplot.run(cfg, state_dir, now=newest + cfg["settle_s"] + 1)
        assert rc == 0 and facts == {"plotted": 7, "waiting": []}
        ev = self.events(state_dir)["7"]
        assert ev["status"] == "plotted" and ev["channels"] == 2
        assert (state_dir / "7.png").read_bytes()[:8] == PNG
        os.unlink(state_dir / "7.png")
        dumpplot.run(cfg, state_dir, now=newest + 10 * cfg["settle_s"])
        assert not (state_dir / "7.png").exists()             # plotted once

    def test_an_incomplete_dump_is_plotted_and_says_so(self, setup):
        cfg, state_dir, replies, dump = setup
        replies["forwards"] = [forward(files=3)]
        dump()
        dumpplot.run(cfg, state_dir, now=T0 + 10 ** 6)
        assert self.events(state_dir)["7"]["status"] == "plotted"
        assert self.events(state_dir)["7"]["files"] == 2

    def test_an_incomplete_dump_waits_longer(self, setup):
        cfg, state_dir, replies, dump = setup
        replies["forwards"] = [forward(files=3)]
        dump()
        newest = max(p.stat().st_mtime for p in (state_dir.parent / "raw").rglob("*.data"))
        assert cfg["settle_s"] < dumpplot.INCOMPLETE_SETTLE_S
        dumpplot.run(cfg, state_dir, now=newest + cfg["settle_s"] + 1)
        assert self.events(state_dir)["7"]["status"] == "arriving"
        dumpplot.run(cfg, state_dir, now=newest + dumpplot.INCOMPLETE_SETTLE_S + 1)
        assert self.events(state_dir)["7"]["status"] == "plotted"

    def test_gives_up_on_files_that_never_come(self, setup):
        cfg, state_dir, replies, _ = setup
        replies["forwards"] = [forward(), forward(event_id=8, files=0)]
        dumpplot.run(cfg, state_dir, now=T0 + cfg["give_up_s"] + 10)
        assert self.events(state_dir) == {"7": {"files": 0, "expected": 2, "status": "no_files"}}

    def test_one_dump_a_run_oldest_first(self, setup):
        cfg, state_dir, replies, dump = setup
        replies["forwards"] = [forward(), forward(event_id=9, unix=T0 + 100)]
        dump()
        dump(event_id=9)
        rc, facts = dumpplot.run(cfg, state_dir, now=T0 + 10 ** 6)
        assert facts == {"plotted": 7, "waiting": [9]}
        rc, facts = dumpplot.run(cfg, state_dir, now=T0 + 10 ** 6)
        assert facts == {"plotted": 9, "waiting": []}

    def test_a_trigger_without_dm_fails_once(self, setup):
        cfg, state_dir, replies, dump = setup
        replies["forwards"] = [forward(dm=None)]
        dump()
        rc, facts = dumpplot.run(cfg, state_dir, now=T0 + 10 ** 6)
        assert rc == 2 and "no DM" in facts["degraded"][0]
        assert self.events(state_dir)["7"]["status"] == "failed"
        assert dumpplot.run(cfg, state_dir, now=T0 + 10 ** 6)[0] == 0

    def test_a_beam_dump_is_plotted_a_beam_at_a_time(self, setup, tmp_path):
        cfg, state_dir, replies, _ = setup
        cfg["beam_root"] = str(tmp_path / "beams")
        replies["forwards"] = [{**forward(files=928), "beamformed": True}]
        d = tmp_path / "beams" / "baseband_raw_7"
        d.mkdir(parents=True)
        (d / dumpplot.DUMP_GAINS_NAME).write_text("x")
        beam_frames(d / "baseband_7_0.data", [(f, b, 3000, 1 + f % 3) for f in range(2000, 2016)
                                              for b in (1, 4)])
        rc, facts = dumpplot.run(cfg, state_dir, now=T0 + 10 ** 6)
        assert rc == 0 and facts["plotted"] == 7
        ev = self.events(state_dir)["7"]
        assert ev["status"] == "plotted" and ev["files"] == 1 and set(ev["beams"]) == {"1", "4"}
        assert ev["beams"]["4"]["channels"] == 16
        for b in (1, 4):
            assert (state_dir / f"7_{b}.png").read_bytes()[:8] == PNG
        assert not (state_dir / "7.png").exists()

    def test_a_plot_of_an_older_version_is_drawn_again_after_the_new_dumps(self, setup):
        cfg, state_dir, replies, dump = setup
        old = {"files": 2, "expected": 2, "status": "plotted", "peak_snr": 1.0}
        (state_dir / "state.json").write_text(json.dumps({"events": {"7": old, "8": old}}))
        replies["forwards"] = [forward(), forward(event_id=8), forward(event_id=9)]
        dump()
        dump(event_id=9)
        now = T0 + 10 ** 6
        assert dumpplot.run(cfg, state_dir, now=now)[1] == {"plotted": 9, "waiting": []}
        assert self.events(state_dir)["7"] == old
        assert dumpplot.run(cfg, state_dir, now=now)[1] == {"plotted": 7, "waiting": []}
        assert self.events(state_dir)["7"]["version"] == dumpplot.PLOT_VERSION
        # 8's files are gone: its old plot stays.
        assert dumpplot.run(cfg, state_dir, now=now)[1] == {"plotted": None, "waiting": []}
        assert self.events(state_dir)["8"] == old

    def test_a_beam_dump_without_gains_is_reported(self, setup, tmp_path):
        cfg, state_dir, replies, _ = setup
        cfg["beam_root"] = str(tmp_path / "beams")
        replies["forwards"] = [{**forward(files=928), "beamformed": True}]
        (tmp_path / "beams" / "baseband_raw_7").mkdir(parents=True)
        assert "degraded" not in dumpplot.run(cfg, state_dir, now=T0 + 60)[1]   # not copied yet
        rc, facts = dumpplot.run(cfg, state_dir, now=T0 + 10 ** 6)
        assert rc == 2
        assert facts["degraded"] == ["event 7: no digital_gains.h5 (choco-dumpgains.service)"]

    def test_choco_down_is_degraded(self, setup, monkeypatch):
        cfg, state_dir, _, _ = setup

        def down(url, path):
            raise OSError("refused")
        monkeypatch.setattr(dumpplot, "get_json", down)
        with pytest.raises(dumpplot.Degraded):
            dumpplot.run(cfg, state_dir)

    def test_dry_run_writes_nothing(self, setup):
        cfg, state_dir, _, dump = setup
        dump()
        assert dumpplot.run(cfg, state_dir, dry_run=True, now=T0 + 10 ** 6) == \
            (0, {"ready": [7], "waiting": [7]})
        assert os.listdir(state_dir) == []


def test_config_is_checked(tmp_path):
    path = tmp_path / "dumpplot.yaml"
    path.write_text("dump_root: relative\n")
    with pytest.raises(ValueError):
        dumpplot.load_config(path)
    path.write_text("settle_s: 0\n")
    with pytest.raises(ValueError):
        dumpplot.load_config(path)
