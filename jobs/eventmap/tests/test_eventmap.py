"""The eventmap job: what it reads from the candidate file, what it keeps, and the map."""

import json
import os

import numpy as np
import pytest

import eventmap

T0 = 1796605200.0  # 2026-12-07T01:00:00Z


def line(unix, dm=100.0, snr=7.0, width=4, flags=()):
    return json.dumps({"unix_time": unix, "dm": dm, "snr": snr, "width": width,
                       "flags": list(flags), "block_snr": [0.0] * 16}) + "\n"


@pytest.fixture
def cand(tmp_path):
    path = tmp_path / "candidates.jsonl"
    path.write_text("".join(line(T0 + 60 * i, dm=10 + i) for i in range(5)))
    return path


def run(cand, state_dir):
    return eventmap.run({"candidate_file": str(cand)}, state_dir)


class TestParse:
    def test_a_line(self):
        assert eventmap.parse_line(line(T0, 56.8, 9.5, 8, ["low_dm", "one_band", "new"]).encode()) \
            == (T0, 56.8, 9.5, 8, 2 | 8)

    @pytest.mark.parametrize("text", ['not json', '[1, 2]', '{"dm": 1, "snr": 7}',
                                      '{"unix_time": "x", "dm": 1, "snr": 7}',
                                      '{"unix_time": 1, "dm": NaN, "snr": 7}'])
    def test_not_an_event(self, text):
        assert eventmap.parse_line(text.encode()) is None

    def test_a_line_being_written_is_left(self, tmp_path):
        path = tmp_path / "c.jsonl"
        whole = line(T0) + "garbage\n"
        path.write_text(whole + '{"unix_time": 17')
        events, offset, bad = eventmap.read_new(path, 0)
        assert len(events) == 1 and bad == 1 and offset == len(whole)

    def test_reads_across_pieces(self, tmp_path, monkeypatch):
        monkeypatch.setattr(eventmap, "READ_CHUNK", 7)
        path = tmp_path / "c.jsonl"
        path.write_text("".join(line(T0 + i) for i in range(4)))
        events, offset, bad = eventmap.read_new(path, 0)
        assert list(events["unix"]) == [T0 + i for i in range(4)]
        assert offset == path.stat().st_size and bad == 0


class TestRun:
    def test_first_run_keeps_and_draws(self, cand, tmp_path):
        state_dir = tmp_path / "state"
        rc, facts = run(cand, state_dir)
        assert rc == 0 and facts["read"] == 5 and facts["events"] == 5
        assert facts["days_written"] == ["2026-12-07"]
        for name in ("eventmap.png", "eventmap-small.png"):
            assert (state_dir / name).read_bytes()[:8] == b"\x89PNG\r\n\x1a\n"
        state = json.loads((state_dir / "state.json").read_text())
        assert state["offset"] == cand.stat().st_size and state["days"] == 1

    def test_reads_only_what_was_added(self, cand, tmp_path):
        state_dir = tmp_path / "state"
        run(cand, state_dir)
        with open(cand, "a") as f:
            f.write(line(T0 + 86400, dm=300))
        rc, facts = run(cand, state_dir)
        assert facts["read"] == 1 and facts["events"] == 6
        assert facts["days_written"] == ["2026-12-08"]

    def test_a_replaced_file_is_read_again_without_repeats(self, cand, tmp_path):
        state_dir = tmp_path / "state"
        run(cand, state_dir)
        new = cand.with_name("new.jsonl")
        new.write_text(cand.read_text() + line(T0 + 3600))
        new.replace(cand)
        rc, facts = run(cand, state_dir)
        assert facts["read"] == 6 and facts["events"] == 6

    def test_a_shorter_file_is_read_again(self, cand, tmp_path):
        state_dir = tmp_path / "state"
        run(cand, state_dir)
        with open(cand, "r+") as f:
            f.truncate(0)
            f.write(line(T0 + 7200))
        rc, facts = run(cand, state_dir)
        assert facts["read"] == 1 and facts["events"] == 6

    def test_no_file_is_degraded(self, tmp_path):
        with pytest.raises(eventmap.Degraded):
            run(tmp_path / "none.jsonl", tmp_path / "state")

    def test_main_writes_run_json(self, cand, tmp_path, scratch_state_dir):
        cfg = tmp_path / "eventmap.yaml"
        cfg.write_text(f"candidate_file: {cand}\n")
        assert eventmap.main(["--config", str(cfg)]) == 0
        assert json.loads((scratch_state_dir / "run.json").read_text())["status"] == "ok"
        cfg.write_text("candidate_file: relative.jsonl\n")
        assert eventmap.main(["--config", str(cfg)]) == 1

    def test_dry_run_writes_nothing(self, cand, tmp_path):
        state_dir = tmp_path / "state"
        state_dir.mkdir()
        assert eventmap.run({"candidate_file": str(cand)}, state_dir, dry_run=True)[0] == 0
        assert os.listdir(state_dir) == []


class TestStack:
    def test_per_day_and_undispersed_left_out(self):
        sday = eventmap.SIDEREAL_DAY_S
        rows = [(T0, 56.8, 8.0, 4, 0), (T0 + sday, 56.8, 6.0, 4, 0),
                (T0 + 10, 56.8, 50.0, 4, eventmap.FLAG_BITS["undispersed"])]
        events = np.array(rows, dtype=eventmap.EVENT_DTYPE)
        h, t_edges, dm_edges, ndays = eventmap.stack(events)
        assert ndays == 2
        i = np.searchsorted(t_edges, eventmap.local_sidereal_h(np.array([T0]))[0]) - 1
        j = np.searchsorted(dm_edges, 56.8) - 1
        assert h[i, j] == pytest.approx(7.0)               # (8 + 6) / 2 days
        assert np.nansum(h) == pytest.approx(7.0)
        assert np.isnan(h).sum() == h.size - h.shape[1]    # one sidereal time has data

    def test_sidereal_time_matches_tracking(self):
        from choco import tracking
        from choco.observatory import SITE_LON_DEG
        for unix in (T0, T0 + 12345.6, 1.9e9):
            lst = (tracking.gmst_deg(unix) + SITE_LON_DEG) % 360 / 15
            assert eventmap.local_sidereal_h(np.array([unix]))[0] == pytest.approx(lst, abs=1e-9)
