"""Times and durations as the pages write them.  Stdlib only."""

from __future__ import annotations

import time
from datetime import datetime, timezone


def fmt_utc(ts) -> str | None:
    """A unix time as 'YYYY-MM-DD HH:MM:SS UTC'; None for no time."""
    if not ts:
        return None
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(ts))


def utc_minute(ts, short: bool = False) -> str:
    """An mtime as 'YYYY-MM-DD HH:MM' UTC (``short``: 'MM-DD HH:MM')."""
    if not ts:
        return "—"
    return time.strftime("%m-%d %H:%M" if short else "%Y-%m-%d %H:%M", time.gmtime(ts))


def fmt_hm(ts, tz=None) -> str:
    """``HH:MM`` in *tz* (UTC when None)."""
    return datetime.fromtimestamp(ts, tz or timezone.utc).strftime("%H:%M")


def fmt_length(seconds) -> str:
    """``42 min``, ``1 h 05 min``, ``50 s``."""
    seconds = max(0.0, float(seconds))
    if seconds < 90:
        return f"{seconds:.0f} s"
    minutes = int(round(seconds / 60))
    if minutes < 60:
        return f"{minutes} min"
    return f"{minutes // 60} h {minutes % 60:02d} min"


def ago(ts, now: float) -> str:
    """``12 s ago``, ``5 min ago``, ``3 h ago``; ``never`` without a time."""
    if not ts:
        return "never"
    d = max(0, now - ts)
    return f"{d:.0f} s ago" if d < 120 else f"{d / 60:.0f} min ago" if d < 7200 else f"{d / 3600:.0f} h ago"
