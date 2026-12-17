"""choco.tones: a state's tone and word, the one rule for templates and Python."""
import pytest

from choco.tones import data_tone, data_word, job_label, job_tone, monitor_label, monitor_tone, node_tone


@pytest.mark.parametrize("status, tone", [
    ("started", "ok"), ("down", "bad"), ("syncing", "info"), ("starting", "info"),
    ("idle", "off"), ("unknown", "off"), (None, "off")])
def test_a_nodes_tone_idle_is_neutral(status, tone):
    assert node_tone(status) == tone


def test_a_monitors_own_degraded_states_warn():
    assert [monitor_tone(h) for h in ("ok", "down", "unconfigured", None, "no_timing")] == [
        "ok", "bad", "off", "off", "warn"]
    assert [monitor_label(h) for h in ("ok", "unconfigured", "no_timing")] == ["up", "not configured", "no timing"]


def test_a_job_with_no_verdict_yet_says_running():
    assert (job_tone("never_run", True), job_label("never_run", True)) == ("info", "running")
    assert (job_tone("ok", True), job_label("ok", True)) == ("ok", "ok")
    assert (job_tone("failed"), job_label("never_run")) == ("bad", "not run")


class TestDataTag:
    OK, FAILED, DEGRADED = {"health": "ok"}, {"health": "failed"}, {"health": "degraded"}

    def test_the_worst_part_shows_with_the_jobs_word(self):
        jobs = [("waterfall", self.FAILED), ("notes", self.DEGRADED)]
        assert (data_tone(self.OK, jobs), data_word(self.OK, jobs)) == ("bad", "waterfall failed")

    def test_the_mounts_win_a_tie(self):
        jobs = [("waterfall", self.FAILED)]
        assert (data_tone({"health": "down"}, jobs), data_word({"health": "down"}, jobs)) == ("bad", "down")

    def test_a_missing_part_does_not_count(self):
        assert (data_tone(None, [("notes", None)]), data_word(None, [("notes", None)])) == ("off", "unknown")
        assert data_word(None, [("", self.DEGRADED)]) == "degraded"
        assert data_word(self.OK, [("waterfall", self.OK)]) == "up"
