"""Status as a tone (``ok``, ``warn``, ``bad``, ``info``, ``off``) and a word:
the one rule for the menu's tags and the front page's cards.  Stdlib only.
"""

from __future__ import annotations



def health_tone(health: str | None) -> str:
    """A monitor's health as a tone, as ``monitor_tone`` in the templates."""
    if health == "ok":
        return "ok"
    if health == "down":
        return "bad"
    if health in (None, "unconfigured", "unknown"):
        return "off"
    return "warn"


def node_tone(state: dict | None) -> str:
    status = (state or {}).get("status")
    return {"started": "ok", "starting": "info", "down": "bad", "unknown": "off",
            None: "off"}.get(status, "warn")


def job_tone(health: str | None, running: bool = False) -> str:
    """A job's health as a tone, as ``job_tone`` in the templates."""
    if running and health in ("unknown", "never_run"):
        return "info"
    if health == "ok":
        return "ok"
    if health in ("degraded", "stale"):
        return "warn"
    if health in ("never_run", "unknown", None):
        return "off"
    return "bad"


def job_word(health: str | None, running: bool = False) -> str:
    """A job's health in a word, as ``job_label`` in the templates."""
    if running and health in ("unknown", "never_run"):
        return "running"
    return "not run" if health == "never_run" else health or "unknown"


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
