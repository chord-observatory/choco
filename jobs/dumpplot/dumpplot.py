#!/usr/bin/env python3
"""A plot of each triggered baseband dump, dedispersed at its DM.

choco relays a trigger to the X-engines, and kotekan's receiver writes
the dump as a file per frequency, ``baseband_raw_<event_id>/
baseband_<event_id>_<freq_id>.data``, under ``dump_root``.  The files
arrive over minutes (the nodes send over 1 GbE, one event at a time).
Each run asks choco for the forwarded triggers (``/api/triggers``) and
looks at the directory of each that is not yet plotted.  When no file
has changed for ``settle_s``, the dump is complete or will not become
so, and the run plots it: the summed power of the inputs per frequency
and time sample, each channel shifted by the DM delay to 400 MHz, so
the requested window lines up at every frequency (the margins kotekan
adds for the DM error widen it at low frequencies: the hourglass).
One dump per run: reading one is minutes of NFS.

A trigger with ``beamformed`` asked for the formed beams in place of the
inputs.  Their dump is a directory of the same name under
``beam_root``, read with ``choco.beamdump``, and each beam is drawn the
same way from the power of its two polarizations: ``<event_id>_<beam>.png``.

A trigger whose nodes named no files is not looked at; one whose files
do not appear in ``give_up_s`` is recorded as ``no_files``; a dump that
cannot be read or drawn is recorded as ``failed`` and not tried again.
``state.json`` holds every event's outcome; ``<event_id>.png`` the plot.

Below 300 MHz only the dishes of rows G and H see the sky, so the power
there is that of their inputs alone.  A dump drawn by an older version of
the plot (``PLOT_VERSION``) is drawn again while its files are there.
"""
import json
import logging
import multiprocessing
import os
import sys
import time
import urllib.error
import warnings
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import yaml

from choco import beamdump
from choco.acqtree import COARSE_CHANNEL_MHZ, DUMP_GAINS_NAME, RAW_DUMP_FILE_RE
from choco.beamdump import HDR, RAW_FRAME_BYTES, RAW_INPUTS, RAW_SAMPLES
from choco.jobclient import (STATE_NAME, Degraded, atomic_output, get_json, refuse_unknown, run_job,
                             write_json_atomic)
from choco.observatory import KDM_S, REF_FREQ_MHZ, SAMPLE_S

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

log = logging.getLogger("dumpplot")

DEFAULTS = {
    "choco_url": "https://localhost:5000",
    "dump_root": "/mnt/cs00/data/baseband_raw",
    "beam_root": "/mnt/cs00/data/beams/triggered",
    "settle_s": 120,
    "give_up_s": 3600,
    "procs": 2,
}

#: Below LOW_MHZ only rows G and H have sky signal: dishes 48-63 of
#: kotekan's [P][D] inputs, before and after the re-cabling of 2026-12-15.
#: The digital gains bring the other rows' noise to the same level, so in
#: the mean of all the inputs it would hide three quarters of the signal.
LOW_MHZ = 300.0
LOW_INPUTS = np.r_[48:64, 112:128]
_b = np.arange(256)
#: |x|^2 of a byte; a flagged byte adds nothing.
POWER_LUT = (((_b >> 4) - 8) ** 2 + ((_b & 15) - 8) ** 2).astype(np.float32)
POWER_LUT[0] = 0.0

#: Samples averaged in the reduction (41 us), and the plot's rows (1.56 MHz)
#: and columns (0.33 ms).
DS, FBIN, TBIN = 8, 8, 8
#: A dump with fewer files than the nodes named waits at least this long
#: without a change, whatever ``settle_s``: a plot is final, and the rest
#: may still come.
INCOMPLETE_SETTLE_S = 300.0
#: 2: rows G and H alone below LOW_MHZ (2026-12-16).
PLOT_VERSION = 2


def load_config(path) -> dict:
    cfg = dict(DEFAULTS)
    if path:
        with open(path) as f:
            loaded = yaml.safe_load(f) or {}
        if not isinstance(loaded, dict):
            raise ValueError(f"{path}: top level must be a mapping")
        # gain_root is dumpgains.py's, which reads the same file
        refuse_unknown(loaded, (*DEFAULTS, "gain_root"), path)
        cfg.update({k: v for k, v in loaded.items() if v is not None})
    for key in ("choco_url", "dump_root", "beam_root"):
        if not isinstance(cfg[key], str) or not cfg[key]:
            raise ValueError(f"{key} must be a string")
    for key in ("dump_root", "beam_root"):
        if not cfg[key].startswith("/"):
            raise ValueError(f"{key} must be an absolute path")
    for key in ("settle_s", "give_up_s", "procs"):
        if isinstance(cfg[key], bool) or not isinstance(cfg[key], (int, float)) or cfg[key] <= 0:
            raise ValueError(f"{key} must be a positive number")
    return cfg


# --- the reduction ------------------------------------------------------------

def reduce_file(path):
    """One frequency's file: ``(freq_id, first sample's FPGA seq, power per
    DS samples, time0_ctime, time0_fpga)``, or None when it holds no frame.
    Power is the mean |x|^2 over the inputs not flagged (below LOW_MHZ
    those of LOW_INPUTS); samples past a frame's ``valid_to`` are dropped."""
    raw = np.fromfile(path, np.uint8)
    n = raw.size // RAW_FRAME_BYTES
    if n == 0:
        return None
    fr = raw[: n * RAW_FRAME_BYTES].reshape(n, RAW_FRAME_BYTES)
    h = fr[:, : HDR.itemsize].copy().view(HDR).ravel()
    low = int(h["freq_id"][0]) * COARSE_CHANNEL_MHZ < LOW_MHZ
    seq0 = int(h["frame_fpga_seq"][0])
    nt = int(h["frame_fpga_seq"][-1] - seq0) + int(h["valid_to"][-1])
    pw = np.full(nt, np.nan, np.float32)
    for i in range(n):
        v = int(h["valid_to"][i])
        d = fr[i, HDR.itemsize:].reshape(RAW_SAMPLES, RAW_INPUTS)[:v]
        if low:
            d = d[:, LOW_INPUTS]
        p = POWER_LUT[d].sum(axis=1)
        cnt = (d != 0).sum(axis=1)
        off = int(h["frame_fpga_seq"][i] - seq0)
        with np.errstate(invalid="ignore", divide="ignore"):
            pw[off: off + v] = np.where(cnt > 0, p / cnt, np.nan)
    m = nt // DS
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)          # an all-flagged block
        pw = np.nanmean(pw[: m * DS].reshape(m, DS), axis=1)
    return (int(h["freq_id"][0]), seq0, pw, float(h["time0_ctime"][0]), int(h["time0_fpga"][0]))


def reduce_dump(files, procs: int) -> dict:
    """Every file of a dump through :func:`reduce_file`, in *procs*
    processes: ``freq_mhz``, ``t_start`` (unix of each channel's first
    sample), ``power`` (channel x sample, NaN-padded) and ``inputs`` (how
    many inputs each channel's power is the mean of), by frequency."""
    with multiprocessing.get_context("fork").Pool(procs) as pool:
        res = [(r[0], r[3] + (r[1] - r[4]) * SAMPLE_S, r[2])
               for r in pool.imap_unordered(reduce_file, files, chunksize=4) if r]
    red = _stack(res)
    red["inputs"] = np.where(red["freq_mhz"] < LOW_MHZ, LOW_INPUTS.size, RAW_INPUTS)
    return red


def _stack(res) -> dict:
    """``(freq_id, unix of the first sample, power)`` per channel, as
    :func:`reduce_dump` returns them.  Empties *res*: each channel's power
    is let go when it is copied, so the dump is held once and not twice."""
    if not res:
        raise ValueError("no file of the dump holds a frame")
    res.sort(key=lambda r: r[0])
    nt = max(r[2].size for r in res)
    freq = np.array([r[0] for r in res]) * COARSE_CHANNEL_MHZ
    start = np.array([r[1] for r in res])
    power = np.full((len(res), nt), np.nan, np.float32)
    for i in range(len(res)):
        power[i, : res[i][2].size] = res[i][2]
        res[i] = None
    res.clear()
    return {"freq_mhz": freq, "t_start": start, "power": power}


def reduce_beam_dump(files) -> dict:
    """Every frequency of a beam dump's files, by beam: ``{beam: ...}``,
    each as :func:`reduce_dump` returns it.  Power is |X|^2 + |Y|^2 per
    sample, averaged over DS samples; a sample the file lacks is NaN."""
    rows: dict[int, list] = {}
    for path in files:
        opened = beamdump.open_file(path)
        for freq_id in opened["freq_ids"]:
            d = beamdump.read_frequency(opened, freq_id)
            p = (np.abs(d["voltage"]) ** 2).sum(axis=1)
            p[~d["valid"]] = np.nan
            m = p.shape[1] // DS
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", RuntimeWarning)      # an empty block
                pw = np.nanmean(p[:, : m * DS].reshape(p.shape[0], m, DS), axis=2)
            for i, beam in enumerate(d["beams"]):
                rows.setdefault(beam, []).append((freq_id, d["t0_unix"], pw[i]))
    if not rows:
        raise ValueError("no file of the dump holds a frame")
    return {beam: _stack(res) for beam, res in sorted(rows.items())}


# --- the plot -----------------------------------------------------------------

def _tbin(w, n):
    m = w.shape[1] // n
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        return np.nanmean(w[:, : m * n].reshape(w.shape[0], m, n), axis=2)


def plot(red: dict, path, dm: float, t400: float, duration_s: float, title: str) -> dict:
    """The dump dedispersed at *dm* to 400 MHz, times from *t400* (the
    request's start): the band sum of the clean channels on top, the
    waterfall below (FBIN channels a row, TBIN samples a column, each
    channel in units of its own robust sigma, nothing masked) and each
    row's noise against the radiometer level beside it.  Returns the
    facts for ``state.json``."""
    f, P = red["freq_mhz"], red["power"]
    dt = DS * SAMPLE_S
    nf, nt = P.shape
    inputs = np.broadcast_to(red.get("inputs", 1), (nf,))

    # A channel at a time: the memory is the reduced dump and one row of
    # it, whatever the dump's length (a 0.4 s dump of the inputs is 91 GB
    # on disk and 0.4 GB here; as whole float64 arrays the plot took 8 GB).
    def scaled(i):
        """Channel *i* less its median, in units of its robust sigma, with
        the two (float64, as the whole-array arithmetic was)."""
        p = P[i].astype(np.float64)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            med = np.nanmedian(p)
            sig = np.nanmedian(np.abs(p - med)) * 1.4826
            with np.errstate(invalid="ignore", divide="ignore"):
                return (p - med) / sig, med, sig

    rel, power2 = np.empty(nf), np.empty(nf)
    for i in range(nf):
        x, med, sig = scaled(i)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            with np.errstate(invalid="ignore", divide="ignore"):
                rel[i] = sig / med * np.sqrt(inputs[i])
            power2[i] = np.nanmean(x ** 2)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        rel /= np.nanmedian(rel)                    # 1 = the band's radiometer level
    # The band sum uses the clean channels only; the waterfall shows all.
    clean = np.isfinite(rel) & (rel < 1.5) & (rel > 0.5) & (power2 < 3)

    t0 = red["t_start"] - t400 - KDM_S * dm * (f ** -2 - REF_FREQ_MHZ ** -2)
    g0 = np.floor(t0.min() / dt)
    idx = np.rint(t0 / dt - g0).astype(int)
    ncol = idx.max() + nt
    tt = (g0 + np.arange(ncol)) * dt * 1e3                 # ms
    # The waterfall in TBIN columns, and the band sum of the clean channels
    # at the reduction's own columns (its peak is to 41 us)
    Wt = np.full((nf, ncol // TBIN), np.nan, np.float32)
    total, count = np.zeros(ncol), np.zeros(ncol, np.int64)
    row = np.empty(ncol, np.float32)
    for i in range(nf):
        row.fill(np.nan)
        row[idx[i]: idx[i] + nt] = scaled(i)[0]
        Wt[i] = _tbin(row[None], TBIN)[0]
        if clean[i]:
            ok = np.isfinite(row)
            total[ok] += row[ok]
            count += ok

    def band_sum(total, count):
        p = total / np.sqrt(np.maximum(count, 1))
        p[count < 0.9 * clean.sum()] = np.nan
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", RuntimeWarning)
            return p - np.nanmedian(p)

    prof = band_sum(total, count)
    fbin = min(FBIN, nf)                    # a dump of a few files: a row each
    nr = nf // fbin
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        R = np.nanmean(Wt[: nr * fbin].reshape(nr, fbin, -1), axis=1) * np.sqrt(fbin * TBIN)
        relr = np.nanmax(rel[: nr * fbin].reshape(nr, fbin), axis=1)
    fr = f[: nr * fbin].reshape(nr, fbin).mean(axis=1)
    ttb = tt[: Wt.shape[1] * TBIN].reshape(-1, TBIN).mean(axis=1)
    wc = Wt[clean]
    pb = band_sum(np.nansum(wc, axis=0, dtype=np.float64),
                  np.sum(np.isfinite(wc), axis=0)) * np.sqrt(TBIN)

    fig = plt.figure(figsize=(13, 12))
    try:
        gs = fig.add_gridspec(2, 2, height_ratios=[1, 4.5], width_ratios=[5, 1], hspace=0.06,
                              wspace=0.04)
        ax0 = fig.add_subplot(gs[0, 0])
        ax0.plot(ttb, pb, lw=0.7, color="k")
        ax0.set_ylabel("S/N")
        ax0.text(0.01, 0.95, "band sum of the %d clean channels, where 90 %% of them have data"
                 % clean.sum(), transform=ax0.transAxes, va="top", fontsize=8)
        ax0.set_title(title)
        ax0.tick_params(labelbottom=False)
        ax1 = fig.add_subplot(gs[1, 0], sharex=ax0)
        finite = R[np.isfinite(R)]
        v = np.percentile(finite, [1, 99]) if finite.size else (None, None)
        ax1.imshow(R, aspect="auto", origin="lower", cmap="viridis", vmin=v[0], vmax=v[1],
                   extent=[ttb[0], ttb[-1], fr[0] - fbin * COARSE_CHANNEL_MHZ / 2,
                           fr[-1] + fbin * COARSE_CHANNEL_MHZ / 2], interpolation="nearest")
        ax1.set_facecolor("0.85")
        ax1.set_ylabel("frequency (MHz), %.2f MHz rows" % (fbin * COARSE_CHANNEL_MHZ))
        ax1.set_xlabel("ms from the requested start, dedispersed to 400 MHz (%.2f ms columns)"
                       % (TBIN * dt * 1e3))
        axr = fig.add_subplot(gs[1, 1], sharey=ax1)
        axr.semilogx(relr, fr, lw=0.6, color="k")
        axr.axvline(1, color="0.6", lw=0.5)
        top = np.nanmax(relr) if np.isfinite(relr).any() else 2
        axr.axvspan(1.5, max(top, 2), color="C3", alpha=0.12)
        axr.set_xlabel("noise / radiometer\n(row max; shaded: RFI-like)")
        axr.tick_params(labelleft=False)
        if np.ptp(red.get("inputs", 1)):
            ax1.axhline(LOW_MHZ, color="w", lw=0.6, ls=":")
            axr.axhline(LOW_MHZ, color="0.6", lw=0.6, ls=":")
            axr.text(0.97, LOW_MHZ, "rows G, H\nonly below", transform=axr.get_yaxis_transform(),
                     ha="right", va="top", fontsize=7)
        for ax in (ax0, ax1):
            for x in (0, duration_s * 1e3):
                ax.axvline(x, color="w" if ax is ax1 else "C3", lw=0.6, ls="--")
        cols = np.flatnonzero(np.isfinite(R).any(axis=0))
        if cols.size:
            ax0.set_xlim(ttb[cols[0]], ttb[cols[-1]])
        with atomic_output(path, suffix=".png") as tmp:     # 0644: choco reads it
            fig.savefig(tmp, dpi=100, bbox_inches="tight")
    finally:
        plt.close(fig)
    k = int(np.nanargmax(prof)) if np.isfinite(prof).any() else None
    return {"channels": int(nf), "clean": int(clean.sum()),
            "peak_snr": round(float(prof[k]), 2) if k is not None else None,
            "peak_ms": round(float(tt[k]), 3) if k is not None else None}


# --- the run ------------------------------------------------------------------

def read_events(state_dir: Path) -> dict:
    """``state.json``'s outcome per event.  An unreadable state file is
    refused, not guessed: the dumps it marks final would be read again."""
    try:
        with open(state_dir / STATE_NAME) as f:
            state = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        raise Degraded(f"cannot read {STATE_NAME}: {e}") from None
    events = state.get("events") if isinstance(state, dict) else None
    return events if isinstance(events, dict) else {}


def dump_root(cfg: dict, fwd: dict) -> str:
    """Where the receiver writes the dump of *fwd*: the beams' root or
    the inputs'."""
    return cfg["beam_root"] if fwd.get("beamformed") else cfg["dump_root"]


def dump_files(root, event_id: int) -> tuple[list[str], float | None]:
    """The files of a dump and the newest one's mtime (None without any)."""
    d = Path(root) / f"baseband_raw_{event_id}"
    try:
        entries = [e for e in os.scandir(d) if RAW_DUMP_FILE_RE.match(e.name) and e.is_file()]
    except FileNotFoundError:
        return [], None
    newest = max((e.stat().st_mtime for e in entries), default=None)
    return sorted(e.path for e in entries), newest


def utc(unix: float) -> str:
    return datetime.fromtimestamp(unix, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def run(cfg: dict, state_dir, dry_run: bool = False, now: float | None = None) -> tuple[int, dict]:
    """One run: ``(exit code, facts for run.json)``."""
    now = time.time() if now is None else now
    state_dir = Path(state_dir)
    try:
        forwards = get_json(cfg["choco_url"], "/api/triggers")["forwards"]
    except (urllib.error.URLError, OSError, ValueError, KeyError, TypeError) as e:
        raise Degraded(f"choco's trigger list: {e}") from None
    events = read_events(state_dir)
    ready, redraws, no_gains = [], [], []
    for fwd in forwards:
        event_id = fwd.get("event_id")
        if not isinstance(event_id, int) or not fwd.get("files"):
            continue
        held = events.get(str(event_id), {})
        since = fwd.get("unix") or fwd.get("start_unix") or now
        d = Path(dump_root(cfg, fwd)) / f"baseband_raw_{event_id}"
        if (fwd.get("beamformed") and now - since > cfg["give_up_s"] and d.is_dir()
                and not (d / DUMP_GAINS_NAME).exists()):
            no_gains.append(event_id)
        redraw = (held.get("status") == "plotted" and not fwd.get("beamformed")
                  and held.get("version", 1) < PLOT_VERSION)
        if held.get("status") in ("plotted", "no_files", "failed") and not redraw:
            continue
        files, newest = dump_files(dump_root(cfg, fwd), event_id)
        if redraw:
            # The entry stays as it is, with its plot, until the new one is drawn.
            if files:
                redraws.append((fwd, files))
            continue
        entry = {"files": len(files), "expected": fwd["files"]}
        if not files:
            entry["status"] = "no_files" if now - since > cfg["give_up_s"] else "waiting"
        elif now - newest < (cfg["settle_s"] if len(files) >= fwd["files"]
                             else max(cfg["settle_s"], INCOMPLETE_SETTLE_S)):
            entry["status"] = "arriving"
        else:
            entry["status"] = "ready"
            ready.append((fwd, files))
        events[str(event_id)] = {**held, **entry}
    ready += redraws
    plotted = None
    if ready and not dry_run:
        fwd, files = ready[0]
        plotted = fwd["event_id"]
        events[str(plotted)] = plot_event(cfg, state_dir, fwd, files)
    waiting = sorted(int(k) for k, e in events.items()
                     if e.get("status") in ("waiting", "arriving", "ready"))
    if dry_run:
        return 0, {"ready": [f["event_id"] for f, _ in ready], "waiting": waiting}
    # plot_version: dumpclean keeps the raw files of a dump that waits to be drawn again
    write_json_atomic(state_dir / STATE_NAME, {"events": events, "plot_version": PLOT_VERSION})
    facts = {"plotted": plotted, "waiting": waiting}
    degraded = [f"event {e}: no {DUMP_GAINS_NAME} (choco-dumpgains.service)" for e in no_gains]
    if plotted is not None and events[str(plotted)]["status"] == "failed":
        degraded.append(f"event {plotted}: {events[str(plotted)]['error']}")
    if degraded:
        facts["degraded"] = degraded
        return 2, facts
    return 0, facts


def plot_event(cfg: dict, state_dir: Path, fwd: dict, files: list[str]) -> dict:
    """Reduce and plot one dump: its ``state.json`` entry."""
    event_id = fwd["event_id"]
    entry = {"files": len(files), "expected": fwd["files"]}
    if fwd.get("dm") is None or fwd.get("start_unix") is None:
        return {**entry, "status": "failed", "error": "the trigger has no DM or start time"}
    started = time.monotonic()
    log.info("event %d: reducing %d of %d files", event_id, len(files), fwd["files"])
    title = (f"event {event_id} ({fwd.get('sender') or '?'}, {utc(fwd['start_unix'])}), "
             f"DM {fwd['dm']:.1f}")
    args = (fwd["dm"], fwd["start_unix"], fwd.get("duration_s") or 0.0)
    try:
        if fwd.get("beamformed"):
            beams = reduce_beam_dump(files)
            reduced = time.monotonic() - started
            facts = {"beams": {str(beam): plot(red, state_dir / f"{event_id}_{beam}.png", *args,
                                               f"{title}, beam {beam}")
                               for beam, red in beams.items()}}
        else:
            red = reduce_dump(files, int(cfg["procs"]))
            reduced = time.monotonic() - started
            if len(files) < fwd["files"]:
                title += f": {len(files)} of {fwd['files']} files"
            facts = plot(red, state_dir / f"{event_id}.png", *args, title)
    except (OSError, ValueError, MemoryError) as e:
        log.error("event %d: %s", event_id, e)
        return {**entry, "status": "failed", "error": str(e)}
    for beam, f in facts.get("beams", {"-": facts}).items():
        log.info("event %d%s: plotted, band sum peak %s at %s ms", event_id,
                 "" if beam == "-" else f" beam {beam}", f["peak_snr"], f["peak_ms"])
    return {**entry, **facts, "status": "plotted", "version": PLOT_VERSION, "plotted": time.time(),
            "reduce_s": round(reduced, 1), "total_s": round(time.monotonic() - started, 1)}


def main(argv=None) -> int:
    return run_job("dumpplot", load_config, run, log, argv,
                   description=__doc__.splitlines()[0],
                   state_help="the plots, state.json and run.json",
                   dry_help="say which dumps are ready; read and write nothing")


if __name__ == "__main__":
    sys.exit(main())
