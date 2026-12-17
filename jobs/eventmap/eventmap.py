#!/usr/bin/env python3
"""The incoherent search's events stacked by sidereal time.

kotekan's ``IncoherentBeamSearch`` appends a JSON line per candidate to
its ``candidate_file`` (some 48 000 a day, down to S/N 5.5).  Each run
reads the lines added since the last run, keeps them in compact form, a
file per UTC day (``events/<YYYY-MM-DD>.npy``), and draws every day kept
as one map, twice: ``eventmap.png`` at full size with the catalogue
pulsars named, and ``eventmap-small.png``, the page's view beside the
event list, with no names.  Sidereal time across, DM up, each cell the
sum of the S/N of its events divided by the number of days with data at
that sidereal time.  A source is at a fixed sidereal time every day, so
the days add up on it; the dishes do not move.  Lines flagged
``undispersed`` are left out of the map.

The read position is a byte offset (``state.json``).  When the file is
replaced or shorter than the offset, it is read again from the start;
the events already kept are not counted twice, because a day file holds
each event once (``merge``).  Nothing is pushed to choco or kotekan.
"""
import argparse
import json
import logging
import os
import sys
import time
from pathlib import Path

import numpy as np
import yaml

from choco.jobclient import (STATE_NAME, Degraded, atomic_output, failure, job_state_dir,
                             refuse_unknown, setup_logging, single_run, write_json_atomic,
                             write_run)
from choco.observatory import SIDEREAL_DAY_S, SITE_LON_DEG

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import LogNorm  # noqa: E402

log = logging.getLogger("eventmap")

REQUIRED_KEYS = ("candidate_file",)
IMAGE_NAME = "eventmap.png"
SMALL_IMAGE_NAME = "eventmap-small.png"
EVENTS_DIR = "events"

#: One event: when, DM, S/N, width (samples) and the search's flags as bits.
EVENT_DTYPE = np.dtype([("unix", "<f8"), ("dm", "<f4"), ("snr", "<f4"), ("width", "<u2"),
                        ("flags", "u1")])
FLAG_BITS = {"undispersed": 1, "low_dm": 2, "low_snr": 4, "one_band": 8}

#: The read is done in pieces of this size, so memory stays bounded on the
#: first run (the whole file).
READ_CHUNK = 64 * 1024 * 1024

#: The map: 3 min of sidereal time by 4 % in DM.
TBIN_MIN = 3
DM_RANGE = (3.0, 1500.0)
NDM = 160

#: Catalogue pulsars within 8 deg of the pointing (Dec +22), from the
#: 2026-11 study of a week of the log: those seen in the stack and those
#: with S400 >= 20 or S600 >= 15 mJy.  Name, RA (h), DM and where the label
#: goes (sidereal h, DM), placed by hand so that none overlap.
PULSARS = [
    ("Crab (B0531+21)", 5.576, 56.77, (4.5, 80)),
    ("B0525+21", 5.481, 50.87, (4.5, 36)),
    ("B0540+23", 5.719, 77.70, (5.5, 150)),
    ("J0302+2252", 3.042, 18.99, (2.6, 27)),
    ("B0823+26", 8.448, 19.48, (7.9, 28)),
    ("B1133+16", 11.601, 4.84, (10.8, 4.0)),
    ("B1237+25", 12.661, 9.25, (13.6, 7.0)),
    ("B1919+21", 19.362, 12.44, (18.9, 8.5)),
    ("B0940+16", 9.727, 20.34, (10.2, 28)),
    ("B1937+21", 19.661, 71.02, (20.4, 95)),
    ("B0301+19", 3.076, 15.66, (2.6, 11)),
    ("B0611+22", 6.238, 96.91, (6.8, 150)),
    ("B0626+24", 6.485, 84.18, (7.1, 68)),
    ("J1246+2253", 12.780, 17.79, (13.6, 24)),
    ("J1810+1744", 18.177, 39.66, (17.4, 58)),
    ("B1842+14", 18.749, 41.49, (18.4, 105)),
    ("B1918+19", 19.351, 153.85, (18.5, 140)),
    ("B1920+21", 19.382, 217.09, (18.5, 330)),
    ("B1929+20", 19.536, 211.15, (20.4, 330)),
    ("B1933+16", 19.597, 158.64, (20.4, 140)),
    ("B1944+17", 19.781, 16.14, (18.9, 21)),
    ("B1957+20", 19.994, 29.11, (21.0, 36)),
    ("B2016+28", 20.301, 14.20, (21.0, 12.5)),
    ("B2020+28", 20.377, 24.63, (21.0, 21)),
    ("J2139+2242", 21.657, 44.16, (22.1, 62)),
]


def load_config(path) -> dict:
    cfg = {}
    if path:
        with open(path) as f:
            loaded = yaml.safe_load(f) or {}
        if not isinstance(loaded, dict):
            raise ValueError(f"{path}: top level must be a mapping")
        refuse_unknown(loaded, REQUIRED_KEYS, path)
        cfg.update({k: v for k, v in loaded.items() if v is not None})
    missing = [k for k in REQUIRED_KEYS if not cfg.get(k)]
    if missing:
        raise ValueError(f"missing config key(s): {', '.join(missing)}")
    if not isinstance(cfg["candidate_file"], str) or not cfg["candidate_file"].startswith("/"):
        raise ValueError("candidate_file must be an absolute path")
    return cfg


def read_state(state_dir) -> dict:
    try:
        with open(Path(state_dir) / STATE_NAME) as f:
            state = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        raise Degraded(f"cannot read {STATE_NAME}: {e}") from None
    return state if isinstance(state, dict) else {}


def parse_line(line: bytes):
    """One candidate line as ``(unix, dm, snr, width, flags)``, or None
    when it is not one."""
    try:
        rec = json.loads(line)
        flags = 0
        for name in rec.get("flags") or ():
            flags |= FLAG_BITS.get(name, 0)
        row = (float(rec["unix_time"]), float(rec["dm"]), float(rec["snr"]),
               min(max(int(rec.get("width") or 0), 0), 65535), flags)
    except (ValueError, TypeError, KeyError, AttributeError):
        return None
    return row if all(np.isfinite(row[:3])) else None


def read_new(path, offset: int) -> tuple[np.ndarray, int, int]:
    """The events in *path* from byte *offset* to its last complete line:
    ``(events, new offset, lines that were not events)``.  A line still
    being written is left for the next run."""
    rows, bad = [], 0
    with open(path, "rb") as f:
        f.seek(offset)
        tail = b""                                  # starts at byte offset
        while True:
            chunk = f.read(READ_CHUNK)
            if not chunk:
                break
            data = tail + chunk
            end = data.rfind(b"\n")
            if end < 0:
                tail = data
                continue
            for line in data[:end].split(b"\n"):
                if not line.strip():
                    continue
                row = parse_line(line)
                if row is None:
                    bad += 1
                else:
                    rows.append(row)
            offset += end + 1
            tail = data[end + 1:]
    return np.array(rows, dtype=EVENT_DTYPE), offset, bad


def day_name(unix: float) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(unix))


def merge(events_dir: Path, events: np.ndarray) -> list[str]:
    """Add *events* to their UTC days' files, each event once; the days
    written."""
    if not len(events):
        return []
    days = np.array([day_name(u) for u in events["unix"]])
    written = []
    for day in np.unique(days):
        new = events[days == day]
        path = events_dir / f"{day}.npy"
        if path.exists():
            new = np.concatenate([np.load(path), new])
        new = np.unique(new)                        # sorted by time, repeats dropped
        with atomic_output(path, suffix=".npy") as tmp:
            np.save(tmp, new)
        written.append(str(day))
    return written


def load_events(events_dir: Path) -> np.ndarray:
    files = sorted(events_dir.glob("*.npy"))
    if not files:
        return np.zeros(0, dtype=EVENT_DTYPE)
    return np.concatenate([np.load(p) for p in files])


def local_sidereal_h(unix: np.ndarray) -> np.ndarray:
    """Local mean sidereal time in hours (IAU 1982 GMST, UT1 taken as UTC;
    ``choco.tracking.gmst_deg`` over arrays)."""
    d = unix - 946728000.0
    t = d / (36525 * 86400)
    gmst = 280.46061837 + 360.98564736629 * d / 86400 + 0.000387933 * t * t - t ** 3 / 38710000
    return ((gmst + SITE_LON_DEG) % 360) / 15


def stack(events: np.ndarray):
    """The map: ``(S/N per day, sidereal-time edges, DM edges, days)``.
    A cell with no day of data at its sidereal time is NaN."""
    nt = 24 * 60 // TBIN_MIN
    t_edges = np.linspace(0, 24, nt + 1)
    dm_edges = np.geomspace(*DM_RANGE, NDM + 1)
    lst = local_sidereal_h(events["unix"])
    tb = np.minimum((lst * 60 / TBIN_MIN).astype(int), nt - 1)
    # A sidereal time has data on a day when any event, flagged or not,
    # fell in it: the search lists thousands a day.
    day = np.floor((events["unix"] - events["unix"].min()) / SIDEREAL_DAY_S).astype(int)
    cover = np.zeros(nt)
    for d in np.unique(day):
        cover[np.unique(tb[day == d])] += 1
    keep = (events["flags"] & FLAG_BITS["undispersed"]) == 0
    h, _, _ = np.histogram2d(lst[keep], events["dm"][keep], bins=[t_edges, dm_edges],
                             weights=events["snr"][keep])
    h = h / np.maximum(cover, 1)[:, None]
    h[cover == 0] = np.nan
    return h, t_edges, dm_edges, len(np.unique(day))


def render(state_dir, events: np.ndarray) -> int:
    """Draw the map of *events*, full size and small, into *state_dir*;
    the number of days in it."""
    h, t_edges, dm_edges, ndays = stack(events)
    pos = h[np.isfinite(h) & (h > 0)]
    if not len(pos):
        raise Degraded("no event to draw")
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": "#0b0b0b",
                         "axes.labelcolor": "#52514e", "xtick.color": "#52514e",
                         "ytick.color": "#52514e", "figure.facecolor": "#fcfcfb",
                         "axes.facecolor": "#0b0b0b"})
    first, last = day_name(events["unix"].min()), day_name(events["unix"].max())
    full_title = (f"Incoherent search, {first} to {last} ({ndays} sidereal days) stacked by "
             f"sidereal time: {TBIN_MIN} min × {100 * (dm_edges[1] / dm_edges[0] - 1):.0f} % "
             f"DM cells, lines flagged undispersed left out")
    # The small map is drawn for its size, about 600 px on the page, at
    # 2 pixels to the CSS pixel, so its text reads without a click.
    for name, figsize, dpi, ticks, title, labels in (
            (IMAGE_NAME, (17, 7.5), 150, 1, full_title, True),
            (SMALL_IMAGE_NAME, (6, 2.7), 200, 3, f"{first} to {last}, {ndays} sidereal days", False)):
        fig, ax = plt.subplots(figsize=figsize, constrained_layout=True)
        try:
            im = ax.pcolormesh(t_edges, dm_edges, h.T, cmap="inferno", shading="flat",
                               norm=LogNorm(vmin=np.percentile(pos, 5), vmax=pos.max()))
            ax.set_yscale("log")
            ax.set_xlim(0, 24)
            ax.set_xticks(range(0, 25, ticks))
            ax.set_xlabel("Local sidereal time (h)")
            ax.set_ylabel("DM (pc cm$^{-3}$)")
            fig.colorbar(im, ax=ax, pad=0.01, label="sum of S/N per day in the cell")
            ax.set_title(title, loc="left")
            # A leader line that stops short of the position, so it never
            # hides what the map shows there.
            for psr, ra, dm, at in PULSARS if labels else ():
                ax.annotate(psr, (ra, dm), xytext=at, textcoords="data", color="#7fd4ff",
                            fontsize=9, ha="right" if at[0] < ra else "left", va="center",
                            arrowprops=dict(arrowstyle="-", color="#7fd4ff", lw=0.7, ls=":",
                                            shrinkA=2, shrinkB=5))
            with atomic_output(Path(state_dir) / name, suffix=".png") as tmp:   # 0644: choco reads it
                fig.savefig(tmp, dpi=dpi)
        finally:
            plt.close(fig)
    return ndays


def run(cfg: dict, state_dir, dry_run: bool = False) -> tuple[int, dict]:
    """One run: ``(exit code, facts for run.json)``."""
    state_dir = Path(state_dir)
    state = read_state(state_dir)
    path = cfg["candidate_file"]
    try:
        st = os.stat(path)
    except OSError as e:
        raise Degraded(f"candidate file: {e}") from None
    offset = state.get("offset") if isinstance(state.get("offset"), int) else 0
    if state.get("file") != path or state.get("inode") != st.st_ino or offset > st.st_size:
        if offset:
            log.info("%s was replaced or cut short: read from the start", path)
        offset = 0
    events, new_offset, bad = read_new(path, offset)
    log.info("%d events from byte %d to %d%s", len(events), offset, new_offset,
             f", {bad} lines not events" if bad else "")
    if dry_run:
        return 0, {}
    days = merge(state_dir / EVENTS_DIR, events)
    state.update({"file": path, "inode": st.st_ino, "offset": new_offset})
    write_json_atomic(state_dir / STATE_NAME, state)
    kept = load_events(state_dir / EVENTS_DIR)
    if not len(kept):
        raise Degraded("no event in the candidate file yet")
    ndays = render(state_dir, kept)
    state.update({"events": int(len(kept)), "first": float(kept["unix"].min()),
                  "last": float(kept["unix"].max()), "days": ndays, "rendered": time.time()})
    write_json_atomic(state_dir / STATE_NAME, state)
    return 0, {"read": int(len(events)), "not_events": bad, "days_written": days,
               "events": int(len(kept)), "days": ndays}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", default=None, help="eventmap.yaml")
    parser.add_argument("--state-dir", default=None,
                        help="the kept events, the map, state.json and run.json (default: "
                             "systemd's $STATE_DIRECTORY, else /var/lib/choco/eventmap)")
    parser.add_argument("-n", "--dry-run", action="store_true",
                        help="read the new lines and say how many; write nothing")
    parser.add_argument("-v", "--verbose", action="count", default=0)
    args = parser.parse_args(argv)
    setup_logging(args.verbose, log)
    state_dir = job_state_dir("eventmap", args.state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)

    try:
        cfg = load_config(args.config)
    except (ValueError, yaml.YAMLError) as e:
        rc, reason = failure(e, log)
        write_run(state_dir, rc, reason=reason)
        return rc

    with single_run(state_dir / "eventmap.lock") as acquired:
        if not acquired:
            log.warning("another run holds the lock; nothing done")
            return 0
        try:
            rc, facts = run(cfg, state_dir, dry_run=args.dry_run)
        except (Degraded, OSError, ValueError) as e:
            rc, reason = failure(e, log)
            facts = {"reason": reason}
        if not args.dry_run:
            write_run(state_dir, rc, **facts)
    return rc


if __name__ == "__main__":
    sys.exit(main())
