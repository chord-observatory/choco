"""Tests for the tracking job: the beams a run puts in force, what it
sends through a stubbed choco and when, and the pointing against astropy."""

import json
from unittest.mock import patch

import pytest
import yaml

import tracking as job
from choco import tracking
from choco.jobclient import Degraded
from choco.observatory import SITE_LON_DEG

NOW = 1796100000.0


def target(name="Tau A", ra=83.63308, dec=22.0145, half=10.0, enabled=True, write=True,
           sum_bins=1, truncation=0.1):
    return {"name": name, "ra_deg": ra, "dec_deg": dec, "half_window_min": half,
            "enabled": enabled, "write": write, "sum_bins": sum_bins, "truncation": truncation}


#: The output of a target with the defaults, as kotekan takes it
OUTPUT = {"write": True, "num_times_per_output": 1, "truncation": 0.1}


def fake_cirs(ra, dec, unix):
    return [round(ra + 0.1, 6), round(dec + 0.01, 6)]


@pytest.fixture
def state_dir(scratch_state_dir):
    scratch_state_dir.mkdir(parents=True, exist_ok=True)
    return scratch_state_dir


@pytest.fixture
def pushes():
    """Every ``push_updatable`` call of the run, as (endpoint, values)."""
    sent = []
    with patch.object(job, "push_updatable",
                      side_effect=lambda url, group, endpoint, values, timeout: sent.append(
                          (group, endpoint, values))):
        yield sent


def run_at(state_dir, now, **kw):
    return job.run(dict(job.DEFAULTS), state_dir, now, to_cirs=fake_cirs, **kw)


class TestCirs:
    def test_against_astropy_and_the_shared_transit(self):
        """The pointing is the apparent place, and the page's transit time
        is when that place crosses the meridian."""
        from astropy.time import Time

        t = target()
        transit = tracking.next_transit(t, NOW)
        ra, dec = job.cirs_of_date(t["ra_deg"], t["dec_deg"], transit)
        # precession since J2000 is a few arcminutes: larger than a beam
        assert ra == pytest.approx(83.6997, abs=2e-3) and dec == pytest.approx(22.0329, abs=2e-3)
        era = Time(transit, format="unix").earth_rotation_angle(longitude=0).deg
        hour_angle = (era + SITE_LON_DEG - ra + 180) % 360 - 180
        assert abs(hour_angle) * 240 < 5          # seconds of time


class TestBeams:
    def test_block_has_every_beam(self):
        block = job.beams_block({"A": {"slot": 2, "cirs": [10.0, 20.0]}})
        rows = block["tracking_beams"]
        assert [r["id"] for r in rows] == list(range(tracking.NUM_BEAMS))
        assert rows[2] == {"id": 2, "ra_cirs_deg": 10.0, "dec_cirs_deg": 20.0, "active": True}
        assert all(not r["active"] for r in rows if r["id"] != 2)

    def test_a_held_target_keeps_its_beam_and_pointing(self):
        ts = [target("A", half=720), target("B", 200.0, half=720)]
        held = {"B": {"slot": 0, "icrs": [200.0, 22.0145], "cirs": [1.0, 2.0], "output": OUTPUT}}
        beams, left = job.beams_now(ts, held, NOW, fake_cirs)
        assert not left
        assert beams["B"] == held["B"]
        assert beams["A"] == {"slot": 1, "icrs": [83.63308, 22.0145], "cirs": [83.73308, 22.0245],
                              "output": OUTPUT}

    def test_outputs_block_has_every_beam(self):
        slow = {"write": True, "num_times_per_output": 32, "truncation": 0.5}
        block = job.outputs_block({"A": {"slot": 2, "output": slow}})
        rows = block["beam_outputs"]
        assert len(rows) == tracking.NUM_BEAMS and rows[2] == slow
        assert all(r == job.NOT_WRITTEN for i, r in enumerate(rows) if i != 2)

    def test_an_edited_position_is_pointed_again(self):
        held = {"A": {"slot": 3, "icrs": [1.0, 2.0], "cirs": [1.1, 2.01]}}
        beams, _ = job.beams_now([target("A", half=720)], held, NOW, fake_cirs)
        assert beams["A"]["slot"] == 3 and beams["A"]["cirs"] == [83.73308, 22.0245]

    def test_disabled_and_closed_targets_have_no_beam(self):
        ts = [target("off", half=720, enabled=False), target("later", 300.0)]
        assert job.beams_now(ts, {}, tracking.next_transit(target(), NOW), fake_cirs) == ({}, [])


class TestRun:
    def test_no_targets_sends_every_beam_off_once(self, state_dir, pushes):
        rc, facts = run_at(state_dir, NOW)
        assert rc == 0 and facts["beams"] == {} and facts["written"] == []
        # a first run records the off state: beams, then their outputs
        assert [(g, e) for g, e, _ in pushes] == [
            ("cx", "updatable_config/bb_tracking_beams"), ("cx", "updatable_config/bb_beam_outputs")]
        assert pushes[1][2] == {"beam_outputs": [job.NOT_WRITTEN] * tracking.NUM_BEAMS}
        assert not any(r["active"] for r in pushes[0][2]["tracking_beams"])
        del pushes[:]
        run_at(state_dir, NOW + 60)
        assert pushes == []

    def test_a_window_opens_and_closes(self, state_dir, pushes):
        t = target()
        tracking.write_targets(state_dir / tracking.TARGETS_NAME, [t])
        transit = tracking.next_transit(t, NOW)
        run_at(state_dir, transit - 3600)
        del pushes[:]

        # the run before the window opens switches the beam on, and its output
        rc, facts = run_at(state_dir, transit - 600 - 30)
        assert rc == 0 and facts["beams"] == {"0": "Tau A"} and facts["written"] == ["0"]
        assert [e for _, e, _ in pushes] == ["updatable_config/bb_tracking_beams",
                                             "updatable_config/bb_beam_outputs"]
        assert pushes[0][2]["tracking_beams"][0] == {
            "id": 0, "ra_cirs_deg": 83.73308, "dec_cirs_deg": 22.0245, "active": True}
        assert pushes[1][2]["beam_outputs"][0] == OUTPUT
        assert pushes[1][2]["beam_outputs"][1] == job.NOT_WRITTEN
        state = json.loads((state_dir / "state.json").read_text())
        assert state["beams"]["Tau A"]["slot"] == 0 and state["written"] == ["0"]
        mtime = (state_dir / "state.json").stat().st_mtime_ns

        # nothing is sent or written while the window stays open
        del pushes[:]
        for dt in (0, 60, 300, 599):
            run_at(state_dir, transit + dt)
        assert pushes == [] and (state_dir / "state.json").stat().st_mtime_ns == mtime

        # at its end the beam goes off, and its output
        rc, facts = run_at(state_dir, transit + 601)
        assert facts["beams"] == {} and facts["written"] == []
        assert [e for _, e, _ in pushes] == ["updatable_config/bb_tracking_beams",
                                             "updatable_config/bb_beam_outputs"]
        assert pushes[1][2]["beam_outputs"][0] == job.NOT_WRITTEN
        history = [json.loads(line) for line in
                   (state_dir / job.HISTORY_NAME).read_text().splitlines()]
        assert [h["beams"] for h in history] == [{}, {"0": "Tau A"}, {}]
        assert [h["written"] for h in history] == [[], ["0"], []]
        assert history[1]["outputs"] == {"0": OUTPUT}

    def test_a_failed_push_is_sent_again(self, state_dir):
        tracking.write_targets(state_dir / tracking.TARGETS_NAME, [target(half=720)])
        with patch.object(job, "push_updatable", side_effect=OSError("choco is down")):
            with pytest.raises(OSError):
                run_at(state_dir, NOW)
        assert not (state_dir / "state.json").exists()
        sent = []
        with patch.object(job, "push_updatable",
                          side_effect=lambda u, g, e, v, timeout: sent.append(e)):
            run_at(state_dir, NOW + 60)
        assert sent == ["updatable_config/bb_tracking_beams", "updatable_config/bb_beam_outputs"]

    def test_dry_run_sends_and_writes_nothing(self, state_dir, pushes):
        tracking.write_targets(state_dir / tracking.TARGETS_NAME, [target(half=720)])
        rc, facts = run_at(state_dir, NOW, dry_run=True)
        assert rc == 0 and facts["beams"] == {"0": "Tau A"}
        assert pushes == [] and not (state_dir / "state.json").exists()

    def test_more_open_than_beams_is_degraded_but_the_rest_run(self, state_dir, pushes):
        ts = [target(f"t{i:02d}", 10.0 * i, half=720) for i in range(17)]
        (state_dir / tracking.TARGETS_NAME).write_text(yaml.safe_dump({"targets": ts}))
        with pytest.raises(Degraded, match="no beam left for t16"):
            run_at(state_dir, NOW)
        assert sum(r["active"] for r in pushes[0][2]["tracking_beams"]) == 16

    def test_a_bad_targets_file_changes_nothing(self, state_dir, pushes):
        (state_dir / tracking.TARGETS_NAME).write_text("targets: [{name: x}]\n")
        with pytest.raises(ValueError):
            run_at(state_dir, NOW)
        assert pushes == []


class TestMain:
    def test_run_record(self, state_dir, tmp_path, pushes):
        with patch.object(job, "cirs_of_date", fake_cirs):
            assert job.main([]) == 0
        run = json.loads((state_dir / "run.json").read_text())
        assert run["status"] == "ok" and run["beams"] == {} and run["written"] == []

    def test_bad_targets_is_failed_and_bad_config_too(self, state_dir, tmp_path, pushes):
        (state_dir / tracking.TARGETS_NAME).write_text("- nope\n")
        assert job.main([]) == 1
        assert "expected a mapping" in json.loads((state_dir / "run.json").read_text())["reason"]
        cfg = tmp_path / "tracking.yaml"
        cfg.write_text("grup: cx\n")
        assert job.main(["--config", str(cfg)]) == 1
        assert "unknown key grup" in json.loads((state_dir / "run.json").read_text())["reason"]

    def test_choco_down_is_degraded(self, state_dir):
        with patch.object(job, "push_updatable", side_effect=OSError("refused")):
            assert job.main([]) == 2
        assert json.loads((state_dir / "run.json").read_text())["status"] == "degraded"

    def test_the_example_config_loads(self):
        cfg = job.load_config("tracking.example.yaml")
        assert cfg == job.DEFAULTS


def fixed(name="fence 0", ha=0.0, dec=22.0, write=True):
    return {"name": name, "kind": "fixed", "ha_deg": ha, "dec_deg": dec, "enabled": True,
            "write": write, "sum_bins": 32, "truncation": 0.1}


class TestFixedPointings:
    def test_block_has_the_azimuth_and_elevation(self):
        block = job.beams_block({"F": {"slot": 1, "fixed": [180.0, 62.7]},
                                 "A": {"slot": 0, "cirs": [10.0, 20.0]}})
        rows = block["tracking_beams"]
        assert rows[1] == {"id": 1, "az_deg": 180.0, "el_deg": 62.7, "active": True}
        assert rows[0]["ra_cirs_deg"] == 10.0 and len(rows) == tracking.NUM_BEAMS

    def test_not_sent_unless_the_config_says_so(self, state_dir, pushes):
        tracking.write_targets(state_dir / tracking.TARGETS_NAME, [fixed()])
        with pytest.raises(Degraded, match="fence 0"):
            run_at(state_dir, NOW)
        assert all("az_deg" not in r for r in pushes[0][2]["tracking_beams"])
        assert not any(r["active"] for r in pushes[0][2]["tracking_beams"])

    def test_on_and_written_all_the_time(self, state_dir, pushes):
        t = target()
        tracking.write_targets(state_dir / tracking.TARGETS_NAME,
                               [fixed(), fixed("fence 1", dec=30.0, write=False), t])
        cfg = {**job.DEFAULTS, "fixed_pointings": True}
        transit = tracking.next_transit(t, NOW)
        rc, facts = job.run(cfg, state_dir, transit - 3600, to_cirs=fake_cirs)
        assert rc == 0 and facts["beams"] == {"0": "fence 0", "1": "fence 1"}
        # a fixed pointing is written unless its row says not
        assert facts["written"] == ["0"]
        beams = next(v for _, e, v in pushes if e.endswith("bb_tracking_beams"))
        az, el = tracking.az_el(fixed())
        assert beams["tracking_beams"][0] == {"id": 0, "az_deg": az, "el_deg": el, "active": True}
        # their outputs are in the second list, and not written in the first
        outputs = next(v for _, e, v in pushes if e.endswith("bb_fixed_outputs"))["beam_outputs"]
        assert outputs[0] == {"write": True, "num_times_per_output": 32, "truncation": 0.1}
        assert outputs[1] == {"write": False, "num_times_per_output": 32, "truncation": 0.1}
        assert outputs[2] == job.NOT_WRITTEN
        first = next(v for _, e, v in pushes if e.endswith("bb_beam_outputs"))["beam_outputs"]
        assert first == [job.NOT_WRITTEN] * tracking.NUM_BEAMS
        del pushes[:]

        # a window opens beside them: the target takes the next beam, at its own cadence
        rc, facts = job.run(cfg, state_dir, transit, to_cirs=fake_cirs)
        assert facts["beams"] == {"0": "fence 0", "1": "fence 1", "2": "Tau A"}
        assert facts["written"] == ["0", "2"]
        # the target's output is in the first list; the second does not change
        assert [e for _, e, _ in pushes] == ["updatable_config/bb_tracking_beams",
                                             "updatable_config/bb_beam_outputs"]
        assert pushes[-1][2]["beam_outputs"][2] == OUTPUT
        assert pushes[-1][2]["beam_outputs"][0] == job.NOT_WRITTEN
        del pushes[:]

        # and closes: the fixed pointings keep their beams
        rc, facts = job.run(cfg, state_dir, transit + 3600, to_cirs=fake_cirs)
        assert facts["beams"] == {"0": "fence 0", "1": "fence 1"} and facts["written"] == ["0"]
        del pushes[:]
        job.run(cfg, state_dir, transit + 3660, to_cirs=fake_cirs)
        assert pushes == []

    def test_an_edited_output_is_sent_while_the_window_is_open(self, state_dir, pushes):
        path = state_dir / tracking.TARGETS_NAME
        tracking.write_targets(path, [target(half=720)])
        run_at(state_dir, NOW)
        del pushes[:]
        tracking.write_targets(path, [target(half=720, sum_bins=32, truncation=0.5)])
        run_at(state_dir, NOW + 60)
        assert [e for _, e, _ in pushes] == ["updatable_config/bb_beam_outputs"]
        assert pushes[0][2]["beam_outputs"][0] == {
            "write": True, "num_times_per_output": 32, "truncation": 0.5}
