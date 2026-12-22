"""Tests for the pulsardumps job: which dumps a run asks a stubbed choco
for, and what it makes of choco's answers."""

import json
from unittest.mock import patch

import pytest
import yaml

import pulsardumps as job
from choco import tracking
from choco.jobclient import STATE_NAME, Degraded

NOW = 1796100000.0
TARGET = {"name": "B1937+21", "ra_deg": 294.9107, "dec_deg": 21.5831, "half_window_min": 10.0,
          "enabled": True, "write": True, "sum_bins": 1, "truncation": 0.1}
SPEC = {"B1937+21": {"window_ms": 4.454, "dm": 71.0151}}
CRAB_TIMING = {"ra_deg": 83.6330565, "dec_deg": 22.014498, "epoch_mjd": 61328, "epoch_s": 0.018819,
               "f0": 29.533132252, "f1": -3.6575991e-10, "f2": 1.1147e-20, "phase": 0.923,
               "lead_ms": 2.3}
#: A dump of each night: its start, as the arrival time of infinite frequency,
#: and the phase there.
DUMPED = [
    (1797579436.046201, 0.0258),
    (1797924076.057198, 0.7453),
]
TRANSIT = tracking.next_transit(TARGET, NOW)


@pytest.fixture
def state_dir(scratch_state_dir):
    """The job's directory, with the tracking job's beside it: the target
    on beam 10."""
    track = scratch_state_dir.parent / "tracking"
    track.mkdir(parents=True)
    tracking.write_targets(track / tracking.TARGETS_NAME, [TARGET])
    (track / STATE_NAME).write_text(json.dumps({"beams": {"B1937+21": {"slot": 10}}}))
    scratch_state_dir.mkdir(parents=True, exist_ok=True)
    return scratch_state_dir


@pytest.fixture
def asked():
    """Every request of the run; ``asked.answers`` are choco's, in order
    (the default: taken by 8 nodes)."""
    class Asked(list):
        answers = []
    bodies = Asked()
    bodies.answers = []

    def send(cfg, body):
        bodies.append(body)
        return bodies.answers.pop(0) if bodies.answers else ("sent", {"accepted": 8})
    with patch.object(job, "send", side_effect=send):
        yield bodies


def run_at(state_dir, now, **kw):
    return job.run({**job.DEFAULTS, "targets": SPEC}, state_dir, now, **kw)


def test_a_run_inside_the_window_asks_for_its_dumps(state_dir, asked):
    rc, facts = run_at(state_dir, TRANSIT)
    assert rc == 0 and facts == {"sent": {"B1937+21": 5}, "at_limit": []}
    starts = [b["start_unix_seconds"] + b["start_unix_nano"] / 1e9 for b in asked]
    assert starts == pytest.approx([TRANSIT - 13, TRANSIT - 10, TRANSIT - 7, TRANSIT - 4,
                                    TRANSIT - 1], abs=1e-3)
    body = asked[0]
    assert body["beams"] == [10] and body["beamformed"] is True and body["dm"] == 71.0151
    assert body["duration_nano"] == 4454000 and body["dm_error"] == 0.0
    assert body["event_id"] == round(starts[0] * 1000) * 100 + 10
    assert len({b["event_id"] for b in asked}) == 5
    held = json.loads((state_dir / STATE_NAME).read_text())["targets"]["B1937+21"]
    assert held["sent"] == 5 and held["last_event"] == asked[-1]["event_id"]


def test_no_dump_outside_the_window_or_without_a_beam(state_dir, asked):
    assert run_at(state_dir, TRANSIT + 700)[1]["sent"] == {}
    # before the window the beam is already on (the tracking job's lead)
    assert run_at(state_dir, TRANSIT - 601)[1]["sent"] == {}
    (state_dir.parent / "tracking" / STATE_NAME).write_text(json.dumps({"beams": {}}))
    assert run_at(state_dir, TRANSIT)[1]["sent"] == {} and not asked


def test_only_the_dumps_inside_the_window_at_its_start(state_dir, asked):
    assert run_at(state_dir, TRANSIT - 600 + 5)[1]["sent"] == {"B1937+21": 2}


def test_the_count_is_of_one_window(state_dir, asked):
    run_at(state_dir, TRANSIT)
    run_at(state_dir, TRANSIT + 60)
    held = json.loads((state_dir / STATE_NAME).read_text())["targets"]["B1937+21"]
    assert held["sent"] == 10
    run_at(state_dir, TRANSIT + 86164)
    held = json.loads((state_dir / STATE_NAME).read_text())["targets"]["B1937+21"]
    assert held["sent"] == 5


def test_the_limit_of_the_night_ends_the_target_quietly(state_dir, asked):
    asked.answers = [("sent", {"accepted": 8}), ("beam_limit", {"error": "full"})]
    rc, facts = run_at(state_dir, TRANSIT)
    assert rc == 0 and facts == {"sent": {"B1937+21": 1}, "at_limit": ["B1937+21"]}
    assert len(asked) == 2


@pytest.mark.parametrize("answer, word", [
    (("too_soon", {"error": "busy"}), "too_soon"),
    (("refused", {"error": "beam 10 is on no target"}), "on no target"),
    (("sent", {"accepted": 0}), "no node took"),
])
def test_a_dump_choco_or_the_nodes_do_not_take_is_degraded(state_dir, asked, answer, word):
    asked.answers = [answer]
    with pytest.raises(Degraded, match=word):
        run_at(state_dir, TRANSIT)


def test_a_dry_run_sends_and_writes_nothing(state_dir, asked):
    assert run_at(state_dir, TRANSIT, dry_run=True)[0] == 0
    assert not asked and not (state_dir / STATE_NAME).exists()


@pytest.mark.parametrize("change, word", [
    ({"dumps_per_run": 0}, "dumps_per_run"),
    ({"dumps_per_run": 8}, "ring"),
    ({"targets": {"B1937+21": {"window_ms": 4.454}}}, "window_ms and dm"),
    ({"targets": {"B1937+21": {"window_ms": 0, "dm": 71}}}, "window_ms"),
    ({"targets": {"bad/name": {"window_ms": 1, "dm": 1}}}, "target name"),
    ({"typo": 1}, "typo"),
    ({"targets": {"B1937+21": {"window_ms": 1, "dm": 1, "timing": {"f0": 1.0}}}}, "timing must"),
    ({"targets": {"CRAB": {"window_ms": 1, "dm": 1, "timing": {**CRAB_TIMING, "f1": "-1e-10"}}}},
     "must be a number"),
])
def test_a_bad_config_is_refused(tmp_path, change, word):
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump(change))
    with pytest.raises(ValueError, match=word):
        job.load_config(path)


def test_the_example_config_loads():
    assert job.load_config("pulsardumps.example.yaml") == job.DEFAULTS


@pytest.mark.parametrize("arrival, phase", DUMPED)
def test_the_phase_model_agrees_with_the_folded_dumps(arrival, phase):
    """Phases that the analysis of the dumps of 12-18 and 12-22 found."""
    off = job.rotations(CRAB_TIMING, arrival) - phase
    assert abs((off + 0.5) % 1 - 0.5) < 0.002


def test_a_timed_dump_starts_just_before_a_pulse():
    spec = {"window_ms": 18.405, "dm": 56.711, "timing": CRAB_TIMING}
    period = 1 / CRAB_TIMING["f0"]
    for now in (DUMPED[1][0], DUMPED[1][0] + 0.02, DUMPED[1][0] + 600):
        start = job.timed_start(now, spec)
        assert now - period - 1e-3 < start < now + 1e-3
        pulse = start + 2.3e-3 - job.K_DM * 56.711 / 400 ** 2
        off = (job.rotations(CRAB_TIMING, pulse) - 0.923 + 0.5) % 1 - 0.5
        assert abs(off) * period < 0.6e-3          # the start is in whole ms


def test_a_run_times_the_dumps_of_a_target_with_timing(state_dir, asked):
    spec = {"B1937+21": {**SPEC["B1937+21"], "timing": CRAB_TIMING}}
    with patch.object(job, "timed_start", side_effect=lambda start, spec: start - 0.01):
        job.run({**job.DEFAULTS, "targets": spec}, state_dir, TRANSIT)
    assert asked[-1]["start_unix_seconds"] + asked[-1]["start_unix_nano"] / 1e9 \
        == pytest.approx(TRANSIT - 1.01, abs=1e-3)


@pytest.mark.parametrize("state, dumps", [
    ({"in_force": None, "withdrawn": {"why": "x"}}, 0),
    ({"in_force": {"update_id": "calibration_x"}}, 5),
    ({"name": "a state from before in_force"}, 5),
])
def test_no_dumps_while_the_gains_are_withdrawn(state_dir, asked, state, dumps):
    calibration = state_dir.parent / "calibration"
    calibration.mkdir()
    (calibration / STATE_NAME).write_text(json.dumps(state))
    rc, facts = run_at(state_dir, TRANSIT)
    assert rc == 0 and len(asked) == dumps and facts.get("no_gains", False) is (dumps == 0)
