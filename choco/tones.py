"""Status as a tone (``ok``, ``warn``, ``bad``, ``info``, ``maint``, ``dev``,
``off``) and a word: the one rule for the menu's tags, the pages' tags and
the front page's cards.  ``web`` registers these as template globals, so a
template and Python code call the same function.  Stdlib only.
"""

from __future__ import annotations

_MODE_WORD = {"normal": "normal", "maintenance": "maint", "development": "dev"}
_MODE_TONE = {"normal": "info", "maintenance": "maint", "development": "dev"}
#: How much a tone of the DATA tag's parts matters: the worst part shows.
_DATA_RANK = {"bad": 3, "warn": 2, "off": 1, "info": 0, "ok": 0}


def monitor_tone(health: str | None) -> str:
    """A monitor's health (FPGA, PDB, the data scan, ...) as a tone: ok,
    down, not configured or not yet known, and every degraded state of a
    monitor's own (``no_timing``, ``no_states``) as warn."""
    if health == "ok":
        return "ok"
    if health == "down":
        return "bad"
    if health in (None, "unconfigured", "unknown"):
        return "off"
    return "warn"


def monitor_label(health: str | None) -> str:
    """A monitor's health in words: ``up``, ``not configured``, else the state."""
    if health == "ok":
        return "up"
    if health == "unconfigured":
        return "not configured"
    return (health or "unknown").replace("_", " ")


def node_tone(status: str | None) -> str:
    """A node's status (a ``state.NodeStatus`` value) as a tone.  Idle is a
    chosen state, not a warning, so it is neutral like unknown; the menu's
    roll-up (``web._nodes_health``) still reports an all-idle cluster as
    warn."""
    if status == "started":
        return "ok"
    if status == "down":
        return "bad"
    if status in ("syncing", "starting"):
        return "info"
    return "off"


def mode_word(mode: str) -> str:
    """A node mode's word on a control or a card."""
    return _MODE_WORD[mode]


def mode_tone(mode: str) -> str:
    return _MODE_TONE[mode]


def job_tone(health: str | None, running: bool = False) -> str:
    """A job's health as a tone: ok; degraded (a dependency or an input,
    exit 2) and stale warn; failed (config or bug) bad; never run or
    unknown off, unless a run is in flight with no verdict yet (info)."""
    if running and health in ("unknown", "never_run"):
        return "info"
    if health == "ok":
        return "ok"
    if health in ("degraded", "stale"):
        return "warn"
    if health in ("never_run", "unknown", None):
        return "off"
    return "bad"


def job_label(health: str | None, running: bool = False) -> str:
    """A job's health in a word.  The health shown is the last completed
    run's, so only a job with no verdict yet says ``running``.  Jobs say
    ok and failed, not up and down: those are for the monitors."""
    if running and health in ("unknown", "never_run"):
        return "running"
    return "not run" if health == "never_run" else health or "unknown"


def _data_pick(data: dict | None, jobs) -> int:
    """Which part the DATA tag shows: the index into *jobs* of the worst
    job, or -1 for the mounts, which win a tie (a dead mount is what
    explains a degraded job).  A missing part does not count."""
    pick, rank = -1, _DATA_RANK[monitor_tone(data["health"])] if data else -1
    for i, (_word, job) in enumerate(jobs):
        if job:
            r = _DATA_RANK[job_tone(job["health"], job.get("running"))]
            if r > rank:
                pick, rank = i, r
    return pick


def data_tone(data: dict | None, jobs) -> str:
    """The DATA tag's tone: the data mounts (``datafiles.DataFileScan``)
    and the jobs that read them, which fail together.  *jobs* is a list of
    ``(word, snapshot)``."""
    i = _data_pick(data, jobs)
    if i >= 0:
        return job_tone(jobs[i][1]["health"], jobs[i][1].get("running"))
    return monitor_tone(data["health"]) if data else "off"


def data_word(data: dict | None, jobs) -> str:
    """The DATA tag's word.  A job's word goes before its state, so a red
    tag that says ``waterfall failed`` is not read as a dead mount."""
    i = _data_pick(data, jobs)
    if i >= 0:
        word, job = jobs[i]
        return f"{word} {job_label(job['health'], job.get('running'))}".strip()
    return monitor_label(data["health"]) if data else "unknown"


def worst_tone(tones) -> str:
    """The tone that matters most: bad, warn, running, ok, off."""
    order = ("bad", "warn", "info", "ok", "off")
    tones = [t for t in tones if t in order] or ["off"]
    return min(tones, key=order.index)


def ago(ts, now: float) -> str:
    """``12 s ago``, ``5 min ago``, ``3 h ago``; ``never`` without a time."""
    if not ts:
        return "never"
    d = max(0, now - ts)
    return f"{d:.0f} s ago" if d < 120 else f"{d / 60:.0f} min ago" if d < 7200 else f"{d / 3600:.0f} h ago"
