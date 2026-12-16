"""The tracking beams' targets and their schedule: what choco's Beams page
edits and draws and the tracking job runs, by one rule on both sides.

kotekan forms ``NUM_BEAMS`` tracking beams on the X-engines.  A target is a
point on the sky and a window around its transit; while the window is
open the job gives the target one of the beams and the beam's power is
written.  A fixed pointing (``kind: fixed``) is a direction of the
telescope, an hour angle and a declination, that the sky drifts through:
it holds a beam all the time and opens no window.  Each has its
output: whether the beam is written, how many of kotekan's 1.31 ms bins
one output sample sums, and a truncation.  The dishes do not move, so a
target transits once a sidereal
day and its window stands still in sidereal time: whether more targets
than beams are ever open together is one question about the list
(``occupancy``), asked when the list is edited, never while it runs.

Stdlib and yaml only: the web process imports this.  Times are Unix
seconds; angles are degrees, ICRS for a target as it is stored.  Transit
times use the mean position of date and mean sidereal time, good to a few
seconds; the pointing a beam is given is the job's, from astropy.
"""

from __future__ import annotations

import datetime as dt
import math
import re
from pathlib import Path

import yaml

from .jobclient import write_text_atomic
from .observatory import SITE_LAT_DEG, SITE_LON_DEG, SOURCES

#: The tracking beams kotekan forms (``bb_num_beams`` in its
#: ``telescope.j2``: the count the generated beamformer kernel is built
#: for).  The job always sends this many.
NUM_BEAMS = 16

#: The targets, in the tracking job's state directory: written by the
#: Beams page, read by the job every run.
TARGETS_NAME = "targets.yaml"

#: The job's period.  A run switches a beam on when its window opens
#: before the next run, so a window is open for up to this long before
#: its start; ``occupancy`` counts that lead.
TICK_S = 60.0

SIDEREAL_DAY_S = 86164.0905

DEFAULT_HALF_WINDOW_MIN = 10.0
#: Half a sidereal day and more is a beam that never goes off.
MAX_HALF_WINDOW_MIN = 720.0
MAX_TARGETS = 200
#: What a beam's output sums: kotekan's baseband beam power has one time
#: bin per 256 samples of 5.12 us, in int32 for each of FREQUENCIES
#: channels and 4 polarization products.
INPUT_BIN_S = 256 * 5.12e-6
FREQUENCIES = 7424
BYTES_PER_SAMPLE = FREQUENCIES * 4 * 4
#: The most bins one output sample sums: kotekan's sumBBBeamPower refuses
#: more (kotekan PR #2018), and a refused update stops kotekan.
MAX_SUM_BINS = 32768
#: Bins per output sample when none is given: every bin for a target,
#: one sample per 42 ms frame for a fixed pointing.
DEFAULT_SUM_BINS = 1
DEFAULT_FIXED_SUM_BINS = 32
#: The largest rounding error of a written value, as a fraction of its
#: noise; 0 keeps every bit.  At 0.1 the rounding adds under 0.4 % to the
#: variance.
DEFAULT_TRUNCATION = 0.1
MAX_TRUNCATION = 2.0
#: For the size on disk, an estimate until files are measured: the mean
#: |J|^2 of a bin in counts, and the bits a compressed value takes beyond
#: the entropy of its noise.
MEAN_BIN_COUNTS = 32.0
OVERHEAD_BITS = 2.0

#: The lowest a fixed pointing may be.  kotekan refuses one at the horizon,
#: and stops on what it refuses.
MIN_FIXED_EL_DEG = 5.0

NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 +._*-]{0,31}$")

TARGETS_HEADER = (
    "# The tracking beams' targets: ICRS positions in degrees and half the\n"
    "# window around transit in minutes; kind: fixed is a fixed pointing, an\n"
    "# hour angle and a declination.  write, sum_bins (1.31 ms bins summed\n"
    "# per output sample) and truncation (rounding error over the noise)\n"
    "# are the beam's output.  Edited by choco's Beams page, which\n"
    "# refuses a list that needs more beams than kotekan forms; an edit by\n"
    "# hand is checked by the job, which then leaves the latest windows off.\n"
)


# --- the list ---------------------------------------------------------------

_SEX_RE = re.compile(r"^([+-]?)(\d{1,3})[:h d°\s]\s*(\d{1,2})[:m'′\s]\s*(\d{1,2}(?:\.\d*)?)\s*[s\"″]?$")


def parse_angle(text, *, hours: bool) -> float:
    """Degrees from *text*: a decimal number of degrees, or sexagesimal
    (``05:34:31.9``, ``05h34m31.9s``, ``+22 00 52``), which is hours of
    right ascension when *hours*.  ``ValueError`` on anything else."""
    s = str(text).strip()
    try:
        value = float(s)
    except ValueError:
        m = _SEX_RE.match(s)
        if not m or int(m.group(3)) >= 60 or float(m.group(4)) >= 60:
            raise ValueError(f"cannot read {s!r} as an angle") from None
        value = int(m.group(2)) + int(m.group(3)) / 60 + float(m.group(4)) / 3600
        value *= (-1 if m.group(1) == "-" else 1) * (15 if hours else 1)
    if not math.isfinite(value):
        raise ValueError(f"cannot read {s!r} as an angle")
    return value


def check_output(raw: dict, name: str, fixed: bool) -> dict:
    """The output keys of a target: ``write``, ``sum_bins`` and
    ``truncation``, each with its default when *raw* has none."""
    write = raw.get("write", True)
    if not isinstance(write, bool):
        raise ValueError(f"{name}: write must be true or false")
    default = DEFAULT_FIXED_SUM_BINS if fixed else DEFAULT_SUM_BINS
    try:
        sum_bins = int(str(raw.get("sum_bins", default)).strip() or default)
    except ValueError:
        raise ValueError(f"{name}: the bins summed must be a whole number") from None
    if not 1 <= sum_bins <= MAX_SUM_BINS:
        raise ValueError(f"{name}: the bins summed must be 1 to {MAX_SUM_BINS}")
    try:
        truncation = float(str(raw.get("truncation", DEFAULT_TRUNCATION)).strip()
                           or DEFAULT_TRUNCATION)
    except ValueError:
        raise ValueError(f"{name}: the truncation must be a number") from None
    if not 0 <= truncation <= MAX_TRUNCATION:
        raise ValueError(f"{name}: the truncation must be 0 to {MAX_TRUNCATION:g}")
    return {"write": write, "sum_bins": sum_bins, "truncation": truncation}


def check_target(raw) -> dict:
    """*raw* as a target: ``name``, ``ra_deg``, ``dec_deg``,
    ``half_window_min``, ``enabled``; or, with ``kind: fixed``, ``name``,
    ``ha_deg``, ``dec_deg``, ``enabled``; and the output keys of
    ``check_output``.  ``ValueError`` names what is wrong."""
    if not isinstance(raw, dict):
        raise ValueError("a target must be a mapping")
    name = str(raw.get("name", "")).strip()
    if not NAME_RE.match(name):
        raise ValueError(f"name {name!r}: 1 to 32 letters, digits, spaces and + . _ * -, "
                         "starting with a letter or digit")
    enabled = raw.get("enabled", True)
    if not isinstance(enabled, bool):
        raise ValueError(f"{name}: enabled must be true or false")
    kind = raw.get("kind", "track")
    if kind == "fixed":
        ha = parse_angle(raw.get("ha_deg", ""), hours=False)
        dec = parse_angle(raw.get("dec_deg", ""), hours=False)
        if not -180 <= ha <= 180:
            raise ValueError(f"{name}: hour angle {ha:g} is not in [-180, 180] degrees")
        if not -90 <= dec <= 90:
            raise ValueError(f"{name}: declination {dec:g} is not in [-90, 90] degrees")
        fixed = {"name": name, "kind": "fixed", "ha_deg": round(ha, 6),
                 "dec_deg": round(dec, 6), "enabled": enabled,
                 **check_output(raw, name, True)}
        if az_el(fixed)[1] < MIN_FIXED_EL_DEG:
            raise ValueError(f"{name}: that pointing is {az_el(fixed)[1]:.1f} degrees above the "
                             f"horizon; a fixed pointing must be at least {MIN_FIXED_EL_DEG:g}")
        return fixed
    if kind != "track":
        raise ValueError(f"{name}: kind must be track or fixed")
    ra = parse_angle(raw.get("ra_deg", ""), hours=True)
    dec = parse_angle(raw.get("dec_deg", ""), hours=False)
    if not 0 <= ra < 360:
        raise ValueError(f"{name}: right ascension {ra:g} is not in [0, 360) degrees")
    if not -90 <= dec <= 90:
        raise ValueError(f"{name}: declination {dec:g} is not in [-90, 90] degrees")
    try:
        half = float(raw.get("half_window_min", DEFAULT_HALF_WINDOW_MIN))
    except (TypeError, ValueError):
        raise ValueError(f"{name}: the window must be a number of minutes") from None
    if not 0 < half <= MAX_HALF_WINDOW_MIN:
        raise ValueError(f"{name}: the window must be more than 0 and at most "
                         f"±{MAX_HALF_WINDOW_MIN:g} min")
    return {"name": name, "ra_deg": round(ra, 6), "dec_deg": round(dec, 6),
            "half_window_min": half, "enabled": enabled, **check_output(raw, name, False)}


def check_targets(raw) -> list[dict]:
    """A list of targets, each checked, with no name twice."""
    if not isinstance(raw, list):
        raise ValueError("targets must be a list")
    if len(raw) > MAX_TARGETS:
        raise ValueError(f"{len(raw)} targets; at most {MAX_TARGETS}")
    targets = [check_target(t) for t in raw]
    names = [t["name"] for t in targets]
    twice = sorted({n for n in names if names.count(n) > 1})
    if twice:
        raise ValueError(f"listed twice: {', '.join(twice)}")
    return targets


def read_targets(path: Path | str) -> list[dict]:
    """The targets in *path*; none when there is no file.  ``ValueError``
    on a file that does not parse or check."""
    p = Path(path)
    if not p.exists():
        return []
    try:
        data = yaml.safe_load(p.read_text() or "")
    except (OSError, yaml.YAMLError) as e:
        raise ValueError(f"{p}: {e}") from e
    if data is None:
        return []
    if not isinstance(data, dict):
        raise ValueError(f"{p}: expected a mapping with a targets list")
    try:
        return check_targets(data.get("targets") or [])
    except ValueError as e:
        raise ValueError(f"{p}: {e}") from None


def write_targets(path: Path | str, targets: list[dict]) -> None:
    """Write *targets* (checked) as the whole file, atomically: the job
    reads it every run and never sees a torn one."""
    write_text_atomic(path, TARGETS_HEADER + yaml.safe_dump(
        {"targets": check_targets(targets)}, default_flow_style=False, sort_keys=False))


# --- what a beam writes ------------------------------------------------------

def cadence_s(target: dict) -> float:
    """The time between two output samples of *target*'s beam."""
    return target["sum_bins"] * INPUT_BIN_S


def output_rate(target: dict) -> tuple[float, float]:
    """``(sent, on disk)`` in bytes a second while *target*'s beam is
    written, over the whole array; ``(0, 0)`` for one that is not written.

    What is sent is exact.  The size on disk is an estimate: a value
    compresses to about the entropy of its noise in units of the rounding
    step, ``log2(4.13 sigma / step)`` bits, and ``OVERHEAD_BITS``.  The
    noise of a sum of k bins of mean m, each the mean of 256 samples, is
    ``m sqrt(k) / 16``; kotekan rounds to a power of two between the
    truncation times the noise and twice that.
    """
    if not target["write"]:
        return 0.0, 0.0
    sent = BYTES_PER_SAMPLE / cadence_s(target)
    sigma = MEAN_BIN_COUNTS * math.sqrt(target["sum_bins"]) / 16
    step = max(1.0, 1.5 * target["truncation"] * sigma)
    bits = min(32.0, max(1.0, math.log2(4.13 * sigma / step)) + OVERHEAD_BITS)
    return sent, sent * bits / 32


def fmt_cadence(seconds: float) -> str:
    return f"{seconds * 1e3:.3g} ms" if seconds < 1 else f"{seconds:.3g} s"


def fmt_per_min(bytes_per_s: float) -> str:
    per_min = bytes_per_s * 60
    return f"{per_min / 1e9:.2f} GB/min" if per_min >= 1e9 else f"{per_min / 1e6:.3g} MB/min"


# --- when a target transits -------------------------------------------------

_J2000_UNIX = 946728000.0          # 2000-01-01 12:00 UTC (JD 2451545.0)


def _centuries(unix: float) -> float:
    return (unix - _J2000_UNIX) / (36525 * 86400)


def gmst_deg(unix: float) -> float:
    """Greenwich mean sidereal time (IAU 1982; UT1 taken as UTC)."""
    t = _centuries(unix)
    return (280.46061837 + 360.98564736629 * (unix - _J2000_UNIX) / 86400
            + 0.000387933 * t * t - t ** 3 / 38710000) % 360


def mean_position(ra_deg: float, dec_deg: float, unix: float) -> tuple[float, float]:
    """An ICRS position precessed to the mean equator and equinox of
    *unix* (IAU 1976 angles): what mean sidereal time is measured against."""
    t = _centuries(unix)
    arcsec = math.radians(1 / 3600)
    zeta = (2306.2181 * t + 0.30188 * t * t + 0.017998 * t ** 3) * arcsec
    z = (2306.2181 * t + 1.09468 * t * t + 0.018203 * t ** 3) * arcsec
    theta = (2004.3109 * t - 0.42665 * t * t - 0.041833 * t ** 3) * arcsec
    ra, dec = math.radians(ra_deg), math.radians(dec_deg)
    a = math.cos(dec) * math.sin(ra + zeta)
    b = math.cos(theta) * math.cos(dec) * math.cos(ra + zeta) - math.sin(theta) * math.sin(dec)
    c = math.sin(theta) * math.cos(dec) * math.cos(ra + zeta) + math.cos(theta) * math.sin(dec)
    return (math.degrees(math.atan2(a, b) + z) % 360,
            math.degrees(math.asin(max(-1.0, min(1.0, c)))))


def next_transit(target: dict, after: float, lon_deg: float = SITE_LON_DEG) -> float:
    """The first time at or after *after* when *target* crosses the
    site's meridian."""
    ra, _dec = mean_position(target["ra_deg"], target["dec_deg"], after)
    hour_angle = (gmst_deg(after) + lon_deg - ra) % 360
    return after + (360 - hour_angle) % 360 / 360 * SIDEREAL_DAY_S


def is_fixed(target: dict) -> bool:
    """Whether *target* is a fixed pointing and not a point on the sky."""
    return target.get("kind") == "fixed"


def az_el(target: dict, lat_deg: float = SITE_LAT_DEG) -> tuple[float, float]:
    """The azimuth (from north through east) and elevation of a fixed
    pointing, in degrees: what kotekan takes."""
    h, dec, lat = (math.radians(v) for v in (target["ha_deg"], target["dec_deg"], lat_deg))
    up = math.sin(dec) * math.sin(lat) + math.cos(dec) * math.cos(lat) * math.cos(h)
    east = -math.cos(dec) * math.sin(h)
    north = math.sin(dec) * math.cos(lat) - math.cos(dec) * math.sin(lat) * math.cos(h)
    return (round(math.degrees(math.atan2(east, north)) % 360, 6),
            round(math.degrees(math.asin(max(-1.0, min(1.0, up)))), 6))


def _half_s(target: dict) -> float:
    return target["half_window_min"] * 60


def always_on(target: dict) -> bool:
    """A fixed pointing, or a window that, with its lead, leaves no gap in
    the sidereal day."""
    return is_fixed(target) or 2 * _half_s(target) + TICK_S >= SIDEREAL_DAY_S


def window(target: dict, now: float) -> tuple[float, float]:
    """``(start, end)`` of the window of *target* that is open at *now*,
    else of its next one.  A fixed pointing has none: ``(now, now)``."""
    if is_fixed(target):
        return now, now
    half = _half_s(target)
    transit = next_transit(target, now - half)
    return transit - half, transit + half


def is_open(target: dict, now: float) -> bool:
    """Whether the job holds a beam on *target* at *now*: from one tick
    before its window to the window's end."""
    if always_on(target):
        return True
    start, end = window(target, now)
    return start - TICK_S <= now < end


def windows(target: dict, t0: float, t1: float) -> list[tuple[float, float]]:
    """Every window of *target* that touches ``[t0, t1)``."""
    if always_on(target):
        return [(t0, t1)]
    half = _half_s(target)
    out = []
    transit = next_transit(target, t0 - half)
    while transit - half < t1:
        out.append((transit - half, transit + half))
        transit += SIDEREAL_DAY_S
    return out


# --- how many beams the list needs ------------------------------------------

def occupancy(targets: list[dict], now: float) -> tuple[int, list[str]]:
    """The most windows the enabled *targets* ever hold open together,
    and the targets of one such moment.

    Each window, with the tick's lead, is an arc of the sidereal day that
    starts where the target's next one does; the arcs do not move against
    each other, so the count of a sweep over one day holds for every day.
    An arc that ends where another starts does not meet it.
    """
    day = SIDEREAL_DAY_S
    events = []                    # (position, +1 opens / -1 closes, name)
    always = []
    for t in targets:
        if not t["enabled"]:
            continue
        if always_on(t):
            always.append(t["name"])
            continue
        start = (window(t, now)[0] - TICK_S - now) % day
        end = start + 2 * _half_s(t) + TICK_S
        if end <= day:
            events += [(start, 1, t["name"]), (end, -1, t["name"])]
        else:                      # the arc runs past the day's end
            events += [(start, 1, t["name"]), (day, -1, t["name"]),
                       (0.0, 1, t["name"]), (end - day, -1, t["name"])]
    events.sort(key=lambda e: (e[0], e[1]))
    held: list[str] = []
    best = list(always)
    for _pos, step, name in events:
        if step > 0:
            held.append(name)
            if len(held) + len(always) > len(best):
                best = always + held
        else:
            held.remove(name)
    return len(best), sorted(best)


def refusal(targets: list[dict], now: float, num: int = NUM_BEAMS) -> str | None:
    """Why *targets* cannot run on *num* beams, or None when they can."""
    count, names = occupancy(targets, now)
    if count <= num:
        return None
    return (f"{count} windows would be open together and there are {num} beams: "
            f"{', '.join(names)}")


def assign(held: dict[str, int], open_names: list[str],
           num: int = NUM_BEAMS) -> tuple[dict[str, int], list[str]]:
    """The beam of every open target: one that has a beam keeps it, and
    the others take the lowest free beam in the order given.  Returns the
    new map and the targets left without a beam, which a list
    ``refusal`` passes never has."""
    slots = {name: slot for name, slot in held.items()
             if name in open_names and 0 <= slot < num}
    free = sorted(set(range(num)) - set(slots.values()))
    left = []
    for name in open_names:
        if name in slots:
            continue
        if free:
            slots[name] = free.pop(0)
        else:
            left.append(name)
    return slots, left


# --- the page ----------------------------------------------------------------

TL_WIDTH = 1000
TL_GUTTER = 190
TL_LANE_H = 20
TL_AXIS_H = 34
TL_TOP = 20             # room for the names of the bright sources
#: The sources whose transits the timeline marks: Sgr A* stays 12 degrees
#: above the horizon.
TL_SOURCES = ("Tau A", "Vir A", "Cyg A", "Cas A")
TL_SPAN_S = 86400.0
TL_LOOKBACK_S = 3600.0
TL_TICK_S = 7200


def fmt_hm(ts: float, tz=None) -> str:
    return dt.datetime.fromtimestamp(ts, tz or dt.timezone.utc).strftime("%H:%M")


def rows(targets: list[dict], now: float, slots: dict[str, int] | None = None,
         tz=None) -> list[dict]:
    """The targets as the page lists them, in the order of their next
    transit: each with its window now or next and, when it is open, the
    beam the job's state gives it."""
    out = []
    for t in targets:
        start, end = window(t, now)
        on = t["enabled"] and is_open(t, now)
        sent, disk = output_rate(t)
        out.append({
            **t, "open": on, "always": always_on(t), "fixed": is_fixed(t),
            "cadence_fmt": fmt_cadence(cadence_s(t)), "sent": sent, "disk": disk,
            "sent_fmt": fmt_per_min(sent), "disk_fmt": fmt_per_min(disk),
            "az_el": az_el(t) if is_fixed(t) else None,
            "slot": (slots or {}).get(t["name"]) if on else None,
            "transit": (start + end) / 2, "start": start, "end": end,
            "transit_fmt": fmt_hm((start + end) / 2),
            "transit_local": fmt_hm((start + end) / 2, tz) if tz is not None else None,
        })
    out.sort(key=lambda r: (r["transit"], r["name"]))
    return out


def timeline(targets: list[dict], now: float, tz=None, num: int = NUM_BEAMS) -> dict:
    """The next day as lanes for the page's SVG: the count of beams in use
    on top, then a lane per enabled target with its windows, and the
    transits of the bright sources (Tau A's gives the night's gains) as
    marks across them.  Positions are SVG x coordinates; the axis is UTC, with the site's zone under it
    given *tz*."""
    t0, t1 = now - TL_LOOKBACK_S, now - TL_LOOKBACK_S + TL_SPAN_S
    plot_w = TL_WIDTH - TL_GUTTER - 10

    def x(t):
        return TL_GUTTER + plot_w * min(1.0, max(0.0, (t - t0) / (t1 - t0)))

    lanes, edges = [], []
    enabled = sorted((t for t in targets if t["enabled"]),
                     key=lambda t: (sum(window(t, t0)) / 2, t["name"]))
    for t in enabled:
        bars = []
        for a, b in windows(t, t0, t1):
            edges += [(max(a, t0), 1), (min(b, t1), -1)]
            x0, x1 = x(a), x(b)
            if x1 - x0 < 3:
                mid = (x0 + x1) / 2
                x0, x1 = mid - 1.5, mid + 1.5
            bars.append({"x0": x0, "x1": x1, "open": a - TICK_S <= now < b,
                         "title": f"{t['name']}: {fmt_hm(a)}–{fmt_hm(b)} UTC"})
        lanes.append({"label": t["name"], "bars": bars})
    # The count of open windows between consecutive edges
    use, count, last = [], 0, t0
    for pos, step in sorted(edges, key=lambda e: (e[0], e[1])):
        if pos > last and count:
            use.append({"x0": x(last), "x1": x(pos), "count": count,
                        "label": str(count) if x(pos) - x(last) > 14 else "",
                        "kind": "full" if count >= num else "some"})
        count, last = count + step, max(last, pos)
    ticks = []
    t = math.ceil(t0 / TL_TICK_S) * TL_TICK_S
    while t <= t1:
        ticks.append({"x": x(t), "label": fmt_hm(t),
                      "local": fmt_hm(t, tz) if tz is not None else None})
        t += TL_TICK_S
    marks = []
    for name in TL_SOURCES:
        ra, dec = SOURCES[name]
        transit = next_transit({"ra_deg": ra, "dec_deg": dec}, t0)
        if transit <= t1:
            marks.append({"x": x(transit), "label": name,
                          "title": f"{name} transits at {fmt_hm(transit)} UTC"})
    n = len(lanes) + 1
    for i, lane in enumerate(lanes):
        lane["y"] = TL_TOP + (i + 1) * TL_LANE_H
    return {
        "width": TL_WIDTH, "height": TL_TOP + n * TL_LANE_H + TL_AXIS_H,
        "gutter": TL_GUTTER, "lane_h": TL_LANE_H, "plot_x1": TL_GUTTER + plot_w,
        "top": TL_TOP, "axis_y": TL_TOP + n * TL_LANE_H,
        "now_x": x(now), "ticks": ticks, "use": use, "lanes": lanes,
        "marks": marks,
        "t0_fmt": fmt_hm(t0), "t1_fmt": fmt_hm(t1),
        "tz_name": dt.datetime.fromtimestamp(now, tz).strftime("%Z") if tz is not None else None,
    }
