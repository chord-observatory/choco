#!/usr/bin/env python3
"""waterfall — render kotekan N² visibility files as growing waterfall images.

Run once per invocation; a systemd timer sets the cadence and the script
self-gates, exiting immediately when nothing new has landed.  Each run
folds newly-arrived source files into their acquisition's triangle of
PNGs, one image per correlation product, appended in place.

Acquisitions are visited **newest first** and each run is capped
(``max_files_per_run``), so the live acquisition always keeps up while a
backfill of the archive makes steady progress behind it — a backfill is
~24 h of work and must not be allowed to starve the night's data.

kotekan writes into ``.partial/`` and *renames* the finished file into
the acquisition directory, so anything matching ``*.h5`` there is
complete and immutable and the file list only ever grows.  That is what
makes this append-only: nothing is ever recomputed.

    python waterfall.py --config waterfall.example.yaml -n

Exit codes: 0 = success or nothing to do; 2 = degraded (a mount or file
was unavailable — retries self-heal); 1 = config error or bug.
"""

from __future__ import annotations

import argparse
import functools
import logging
import os
import re
import sys
import time
import urllib.request
from pathlib import Path

import numpy as np
import yaml

from choco.acqtree import file_index, list_acquisitions, normalize_roots, source_files
from choco.jobclient import (STATE_NAME, Degraded, get_json, job_state_dir, refuse_retired,
                             refuse_unknown, setup_logging, single_run, write_json_atomic)

import expire
import reduce as R
import wfpng
from store import AcquisitionStore

log = logging.getLogger("waterfall")

DEFAULTS = {
    "waterfalls_dir": "/mnt/cs00/data/kotekan_vis_files/waterfalls",
    "level": wfpng.DEFAULT_LEVEL,
    # ~5 min of work: enough to stay ahead of the ~3.2 min file cadence
    # with room left over for backfill, while still returning promptly.
    "max_files_per_run": 40,
    "roots": [],
    # what of a file becomes pixels, fixed per acquisition when it starts:
    # None renders every product; a mapping names the autos, reference
    # elements and pairs to keep (reduce.select).  freq_stride keeps one
    # chunk of channels in that many.
    "products": None,
    "freq_stride": 1,
    # fold one file in this many (by kotekan's file index); the overview
    # (every product at a cell per column and row, per-element coherence,
    # the element x element matrix per band, the array's coherence at full
    # resolution), its band count and its split: a chunk's channels in this
    # many columns, a file's bins in this many rows
    "file_stride": 1,
    "overview": True,
    "matrix_bands": 8,
    "overview_split": 2,
    # divide the F-engine's digital gains out of |V| (reduce.gain_weights),
    # fixed per acquisition when it starts
    "divide_gains": True,
    # choco's API and the node group, to name the X-engine node behind
    # each stream of a file that has just landed ({url, group}; None: no
    # names)
    "choco": None,
    # remove the cross products' images, and everything, of an acquisition
    # that ended this many days ago (expire.py); None keeps them
    "keep_cross_days": None,
    "keep_days": None,
    # state.json and the run lock live in the job's state directory
    # (/var/lib/choco/waterfall; --state-dir overrides), not here.
}

#: Keys that named state paths; refused, not read (the paths are the
#: job's convention, shared with choco).
_RETIRED_KEYS = ("state_file", "lock_file")


def load_config(path) -> dict:
    with open(path) as f:
        raw = yaml.safe_load(f) or {}
    if not isinstance(raw, dict):
        raise ValueError("config must be a mapping")
    refuse_retired(raw, _RETIRED_KEYS, "waterfall", "state.json and waterfall.lock live")
    refuse_unknown(raw, DEFAULTS, path)
    cfg = dict(DEFAULTS)
    cfg.update(raw)
    cfg["roots"] = normalize_roots(cfg.get("roots"))
    cfg["level"] = int(cfg["level"])
    cfg["max_files_per_run"] = int(cfg["max_files_per_run"])
    cfg["freq_stride"] = int(cfg["freq_stride"])
    if cfg["freq_stride"] < 1:
        raise ValueError("freq_stride must be at least 1")
    cfg["file_stride"] = int(cfg["file_stride"])
    if cfg["file_stride"] < 1:
        raise ValueError("file_stride must be at least 1")
    cfg["overview"] = bool(cfg["overview"])
    cfg["divide_gains"] = bool(cfg["divide_gains"])
    cfg["matrix_bands"] = int(cfg["matrix_bands"])
    if cfg["matrix_bands"] < 1:
        raise ValueError("matrix_bands must be at least 1")
    cfg["overview_split"] = int(cfg["overview_split"])
    if cfg["overview_split"] < 1:
        raise ValueError("overview_split must be at least 1")
    cfg["products"] = product_rule(cfg.get("products"))
    if cfg["choco"] is not None and not isinstance(cfg["choco"], dict):
        raise ValueError("choco must be a mapping with url and group")
    for key in ("keep_cross_days", "keep_days"):
        v = cfg[key]
        if v is not None and (isinstance(v, bool) or not isinstance(v, (int, float)) or not v >= 1):
            raise ValueError(f"{key} must be a number of days, 1 or more (absent: keep everything)")
        if v is not None:
            expire.check_trees(cfg)
    return cfg


def product_rule(raw) -> dict | None:
    """Normalise the ``products`` key: None (or ``all``) renders every
    product; a mapping keeps ``autos`` (default true), every
    same-polarization cross product with each element in ``reference``,
    and the ``pairs`` listed as ``[label, label]``."""
    if raw is None or raw == "all":
        return None
    if not isinstance(raw, dict):
        raise ValueError("products must be 'all' or a mapping of autos / reference / pairs")
    unknown = set(raw) - {"autos", "reference", "pairs"}
    if unknown:
        raise ValueError(f"products: unknown key(s) {', '.join(sorted(unknown))}")
    rule = {"autos": bool(raw.get("autos", True)),
            "reference": [str(x) for x in (raw.get("reference") or [])],
            "pairs": [list(p) for p in (raw.get("pairs") or [])]}
    for pair in rule["pairs"]:
        if len(pair) != 2:
            raise ValueError(f"products.pairs: {pair!r} is not [label, label]")
    if not rule["autos"] and not rule["reference"] and not rule["pairs"]:
        raise ValueError("products selects nothing: set autos, reference or pairs")
    return rule


#: Files sampled per run to find one that can set a new acquisition's scale.
SCALE_TRIES = 3


def pending_candidates(store, files, file_stride: int = 1) -> list[tuple]:
    """``(named_index, path, basename)`` for each file still to fold in.

    Decided from the *filenames* alone, so only the files a run will
    actually render are opened: opening every pending file just to size
    the backlog cost 454 s against a 10,864-file archive, which no
    2-minute timer can absorb.  Index order where the name gives one;
    anything unnamed goes last, since its index is only knowable by
    opening it.  The dry run counts with this too, so both agree on what
    "pending" means (skipped files included).  With a ``file_stride``
    only every Nth index is a candidate: time is the one axis a read can
    be thinned along, and only in whole files, since a chunk spans every
    bin of its file.
    """
    if store.trimmed:
        return []
    done, skipped = store.processed, store.skipped
    candidates = []
    for path in files:
        basename = os.path.basename(path)
        if basename in skipped:
            continue
        named = file_index(basename)
        if named is not None and (named in done or named % file_stride):
            continue
        candidates.append((named, path, basename))
    candidates.sort(key=lambda c: (c[0] is None, c[0] or 0, c[2]))
    return candidates


#: A file is live when its last bin is this recent; only then is the
#: nodes' current stream assignment the file's own.
LIVE_S = 1800

#: ``time_center_ut1_ns`` counts from J2000 (2000-01-01 12:00 UTC).
_J2000_UNIX_S = 946_728_000

#: An N2Accumulate gauge in a node's ``/metrics``, labelled with the
#: channel it accumulates.  This family only: ``skipped_frames`` labels
#: its ``freq_id`` with the channel's index within the frame (0..383).
_FREQ_ID_RE = re.compile(r'^kotekan_N2accumulate_frac_valid_fpga_ticks\{[^}]*freq_id="(\d+)"', re.M)


def stream_nodes(cfg: dict) -> dict:
    """``{stream: node}`` for the X-engine nodes now running: each
    started node of the choco group is asked for its ``/metrics``
    (read-only), whose N2Accumulate gauges name the channels it
    accumulates, and stream = channel mod ``N_STREAMS``; two nodes
    accumulating one stream are both named, ``a/b``.  Empty without a
    ``choco`` block or when nothing answers; never a reason to degrade
    the run."""
    ch = cfg.get("choco") or {}
    if not ch.get("url") or not ch.get("group"):
        return {}
    try:
        groups = get_json(ch["url"], "/api/nodes").get("groups") or {}
    except (OSError, ValueError, AttributeError) as exc:
        log.warning("choco's node list unavailable (%s); streams stay unnamed", exc)
        return {}
    claims: dict = {}
    for n in groups.get(ch["group"]) or []:
        if not n.get("started") or n.get("status") in ("down", "idle"):
            continue
        url = f"http://{n['host']}:{n.get('port', 12048)}/metrics"
        try:
            with urllib.request.urlopen(url, timeout=10.0) as resp:
                text = resp.read().decode("utf-8", "replace")
        except OSError as exc:
            log.warning("%s: %s", url, exc)
            continue
        for fid in set(_FREQ_ID_RE.findall(text)):
            claims.setdefault(str(int(fid) % R.N_STREAMS), set()).add(str(n["name"]))
    return {s: "/".join(sorted(names)) for s, names in claims.items()}


def _live(diag: dict, now: float) -> bool:
    times = [t for t in diag.get("times") or [] if t > 0]
    return bool(times) and now - (times[-1] / 1e9 + _J2000_UNIX_S) < LIVE_S


def process_acquisition(root: dict, acq: str, cfg: dict, budget: int,
                        report: dict) -> int:
    """Fold up to ``budget`` new files into one acquisition.  Returns how many."""
    acq_dir = os.path.join(root["path"], acq)
    out_dir = Path(cfg["waterfalls_dir"]) / root["name"] / acq
    store = AcquisitionStore(out_dir, acq, root["name"], source_path=root["path"])
    if store.broken:
        report["errors"].append(f"{acq}: unreadable index; skipped")
        return 0
    store.update_array_coherence(level=cfg["level"])
    store.update_matrix_mean(level=cfg["level"])

    files = source_files(acq_dir)
    if not files:
        return 0

    done = store.processed

    def drop(basename: str, why: str) -> None:
        """Record a file that can never be folded in.

        Permanent trouble is remembered rather than re-reported: a file
        with no index, or one whose shape cannot join this acquisition,
        would otherwise reappear in the backlog and in the exit code on
        every run, and exit 2 is supposed to mean "retries self-heal".
        Before the acquisition has an index the store keeps these in
        ``skipped.json``, so an empty first file is not re-read forever.
        """
        report["errors"].append(f"{basename}: {why}")
        report["skipped"] += 1
        store.skip({basename: why})

    candidates = pending_candidates(store, files, cfg["file_stride"])
    report["backlog"] += len(candidates)
    if not candidates or budget <= 0:
        # Out of budget for this run, but the backlog above is still
        # counted -- an exhausted run must report what it left behind.
        return 0

    pending = []
    for named, path, basename in candidates:
        if len(pending) >= budget:
            break
        try:
            axes = R.read_axes(path)
        except OSError as exc:                        # transient: mount, races
            report["errors"].append(f"{basename}: {exc}")
            report["degraded"] = True
            continue
        except (ValueError, KeyError) as exc:
            drop(basename, f"unexpected layout ({exc})")
            continue
        if axes.file_idx < 0:
            drop(basename, "no abs_file_idx")
            continue
        if axes.n_time <= 0 or axes.n_freq <= 0 or axes.n_prod <= 0:
            drop(basename, f"empty frame ({axes.n_freq}x{axes.n_prod}x{axes.n_time})")
            continue
        if axes.file_idx in done or axes.file_idx % cfg["file_stride"]:
            # the filename did not say so, but the index did
            report["backlog"] -= 1
            continue
        pending.append((axes.file_idx, path, axes))
    pending.sort(key=lambda t: t[0])
    if not pending:
        return 0

    if not store.started or not store.committed:
        # The first file of a run is often partial or empty, so the scale
        # comes from the first pending file with usable data.  Empty ones
        # are skipped for good; at most SCALE_TRIES are sampled per run, so
        # an acquisition with no data at all stays cheap and works through
        # its files a few at a time.  An index with nothing folded in yet
        # is started again: no pixel depends on it, and the selection the
        # config asks for now is the one the acquisition should keep.
        scaled = None
        warned = False
        for _, path, axes in pending[:SCALE_TRIES]:
            sel, warnings = R.select(axes, cfg["products"], cfg["freq_stride"])
            if warnings and not warned:
                for w in warnings:
                    log.warning("%s: products: %s", acq, w)
                warned = True
            if sel.n_prod == 0:
                report["errors"].append(
                    f"{acq}: the products rule selects nothing of {os.path.basename(path)}")
                return 0
            log.info("%s: new acquisition, %d of %d products, %d of %d channels x %d — "
                     "setting scale from %s", acq, sel.n_prod, axes.n_prod, sel.n_freq,
                     axes.n_freq, axes.n_time, os.path.basename(path))
            try:
                gains = None
                if cfg["divide_gains"]:
                    gains, why = R.gain_weights(path, axes, sel)
                    if gains is None:
                        log.warning("%s: gains not divided out (%s)", acq, why)
                # an upchannelized file: the coarse channels' filter shape too
                shape = R.fine_shape(path, axes, sel, gains)
                weights = gains if shape is None else R.shape_weights(shape, axes, sel, gains)
                sample = R.sample_magnitudes(path, sel, axes=axes, gains=weights)
            except OSError as exc:
                report["errors"].append(f"{path}: {exc}")
                report["degraded"] = True
                return 0
            lo, hi = R.scale_from_sample(sample)
            if int(np.isfinite(lo).sum()) == 0:
                drop(os.path.basename(path), "no product has usable data")
                continue
            groups = R.auto_groups(sel, axes.labels, axes.off_array)
            lo, hi = R.pool_scale(sample, lo, hi, groups)
            scaled = (path, axes, sel, lo, hi, gains is not None, groups, shape)
            break
        if scaled is None:
            return 0
        first_path, first_axes, first_sel, lo, hi, divided, groups, shape = scaled
        if shape is not None:
            log.info("%s: fine-channel shape divided out: %s", acq,
                     " ".join(f"{x:.2f}" for x in shape))
        n_scaled = int(np.isfinite(lo).sum())
        if n_scaled < first_sel.n_prod:
            log.warning("%s: %d of %d products have no usable data",
                        acq, first_sel.n_prod - n_scaled, first_sel.n_prod)
        spec = None
        if cfg["overview"]:
            if first_axes.n_elements > 0:
                spec = R.overview_spec(first_axes, first_sel, cfg["matrix_bands"],
                                       split=cfg["overview_split"], array_full=True)
            else:
                log.warning("%s: no num_elements in the file; no overview for this acquisition", acq)
        store.start(first_axes, lo, hi, first_sel, spec, gains_divided=divided,
                    scale_groups=groups, fine_shape=shape)
        # the files dropped above are behind the scale file; never fold them
        pending = [p for p in pending if os.path.basename(p[1]) not in store.skipped]

    lo, hi = store.scale()
    buf = None
    written = 0
    for idx, path, axes in pending:
        basename = os.path.basename(path)
        sel, why = store.selection(axes)
        if why is not None:
            drop(basename, why)
            continue
        try:
            spec = store.overview_spec(axes, sel)
        except ValueError as exc:
            drop(basename, str(exc))
            continue
        gains = None
        if store.gains_divided:
            try:
                gains, why = R.gain_weights(path, axes, sel)
            except OSError as exc:
                report["errors"].append(f"{path}: {exc}")
                report["degraded"] = True
                break
            if gains is None:
                # its rows would sit on another scale than the rest
                drop(basename, f"the acquisition divides the gains out; {why}")
                continue
        shape = store.fine_shape
        if shape is not None:
            if axes.upchan != shape.shape[0]:
                drop(basename, f"{axes.upchan} fine channels a coarse one, "
                               f"the acquisition's shape has {shape.shape[0]}")
                continue
            gains = R.shape_weights(shape, axes, sel, gains)
        if buf is None or buf.shape != (sel.n_prod, axes.n_time, sel.n_freq):
            buf = np.empty((sel.n_prod, axes.n_time, sel.n_freq), np.uint8)
        try:
            _, overview = R.fold_file(path, lo, hi, out=buf, sel=sel, axes=axes, overview=spec,
                                      gains=gains, unmasked=store.partners_unmasked,
                                      off_array=store.off_array)
            try:
                diag = R.read_diag(path, axes)
            except (KeyError, ValueError, TypeError) as exc:
                log.warning("%s: no mask record (%s)", basename, exc)
                diag = None
            if diag is not None and "stream_nodes" in cfg and _live(diag, time.time()):
                nodes = cfg["stream_nodes"]()
                if nodes:
                    diag["nodes"] = nodes
            store.add_file(axes, buf, level=cfg["level"], overview=overview, diag=diag)
        except OSError as exc:
            # Stop this acquisition but keep what was committed: returning
            # here rather than raising is what keeps the run's budget
            # honest, so a flaky mount cannot let one run render several
            # times the cap and starve the live acquisition.
            report["errors"].append(f"{path}: {exc}")
            report["degraded"] = True
            break
        written += 1
        report["last_acquisition"] = acq
        report["last_file_idx"] = int(idx)
        log.info("%s: folded %s (%d rows total)", acq, basename, store.n_rows)
        # The display tracks the whole acquisition even though the pixels
        # were written minutes or days apart -- neither call reads a
        # visibility or rewrites a pixel -- and keeps up file by file, so
        # a backfill run of hours shows its thumbnails as it goes.
        store.refresh_palettes()
        store.update_thumbnails(level=cfg["level"])
        store.refresh_thumbnail_palettes()
        store.update_matrix_mean(level=cfg["level"])

    report["backlog"] -= written
    return written


def repalette(cfg: dict, only_acq: str | None = None) -> dict:
    """Rewrite every rendered image's palette from its stored histogram.

    A maintenance pass, not part of the timer's cycle: the normal run
    only refreshes acquisitions it appends to, so a colormap change would
    otherwise never reach an acquisition that is already finished.
    Constant time per image — no pixel is read or written — and listed
    from the *image tree*, so it works even when a source mount is gone.
    """
    t0 = time.perf_counter()
    report = {"acquisitions_touched": 0, "images": 0, "errors": [],
              "degraded": False}
    for root in cfg["roots"]:
        tree = Path(cfg["waterfalls_dir"]) / root["name"]
        try:
            acqs = sorted((d for d in os.listdir(tree)
                           if (tree / d).is_dir()), reverse=True)
        except OSError as e:
            report["errors"].append(f"{tree}: {e}")
            report["degraded"] = True
            continue
        for acq in acqs:
            if only_acq and acq != only_acq:
                continue
            store = AcquisitionStore(tree / acq, acq, root["name"])
            if not store.started:
                continue
            n = store.refresh_palettes() + store.refresh_thumbnail_palettes()
            if n:
                report["acquisitions_touched"] += 1
                report["images"] += n
                log.info("%s/%s: %d palettes refreshed", root["name"], acq, n)
    report["run_seconds"] = round(time.perf_counter() - t0, 2)
    return report


def relabel(cfg: dict, only_acq: str | None = None) -> dict:
    """Re-derive every acquisition's element labels from its source files.

    A maintenance pass like ``repalette``: labels are written once, when
    an acquisition is started, so a better reading of the source
    (kotekan's per-element label table, 2026-09) reaches finished
    acquisitions only through this.  Any one completed file will do — every file in
    an acquisition shares its table — and nothing but ``labels`` in the
    index is touched.

    An acquisition whose source files are gone cannot be re-read.  If its
    stored labels do not even cover its element axis one-to-one they are
    the mislabelling this pass exists to remove, and are **cleared** so
    the viewer shows element indices — wrong names are worse than none.
    Consistent labels are left as they are when there is no source, and
    when the source resolves to no labels at all (an acquisition written
    under an earlier layout keeps the names it was given).
    """
    t0 = time.perf_counter()
    report = {"acquisitions_touched": 0, "relabelled": 0, "cleared": 0,
              "errors": [], "degraded": False}
    for root in cfg["roots"]:
        tree = Path(cfg["waterfalls_dir"]) / root["name"]
        try:
            acqs = sorted((d for d in os.listdir(tree)
                           if (tree / d).is_dir()), reverse=True)
        except OSError as e:
            report["errors"].append(f"{tree}: {e}")
            report["degraded"] = True
            continue
        for acq in acqs:
            if only_acq and acq != only_acq:
                continue
            store = AcquisitionStore(tree / acq, acq, root["name"])
            if not store.started:
                continue
            # the acquisition's own record of where it came from, else the
            # root as configured now (older indexes did not record it)
            src_root = store.index.get("source_path") or root["path"]
            try:
                files = source_files(os.path.join(src_root, acq))
            except OSError as e:
                report["errors"].append(f"{acq}: {e}")
                report["degraded"] = True
                continue
            if not files:
                stored = store.index.get("labels") or []
                n_el = int(store.index.get("n_elements") or 0)
                if stored and n_el and len(stored) != n_el:
                    log.warning("%s/%s: %d labels for %d elements and no "
                                "source left to re-read; clearing them",
                                root["name"], acq, len(stored), n_el)
                    store.relabel([])
                    report["acquisitions_touched"] += 1
                    report["cleared"] += 1
                continue
            try:
                axes = R.read_axes(files[0])
            except OSError as e:                      # transient: mount
                report["errors"].append(f"{acq}: {e}")
                report["degraded"] = True
                continue
            except (ValueError, KeyError) as e:
                report["errors"].append(f"{acq}: unexpected layout ({e})")
                continue
            if not axes.labels:
                stored = store.index.get("labels") or []
                n_el = int(store.index.get("n_elements") or 0)
                if stored and len(stored) == n_el:
                    # A reading that resolves nothing is not a better one.
                    log.info("%s/%s: source labels unresolved; keeping the "
                             "%d stored", root["name"], acq, len(stored))
                    continue
            if store.relabel(axes.labels):
                report["acquisitions_touched"] += 1
                report["relabelled"] += 1
                log.info("%s/%s: %d labels rewritten", root["name"], acq,
                         len(axes.labels))
    report["run_seconds"] = round(time.perf_counter() - t0, 2)
    return report


def run(cfg: dict, only_acq: str | None = None) -> dict:
    t0 = time.perf_counter()
    report = {"files_rendered": 0, "acquisitions_touched": 0, "backlog": 0,
              "skipped": 0, "errors": [], "last_acquisition": None,
              "last_file_idx": None, "degraded": False}
    budget = cfg["max_files_per_run"] or 1 << 30
    # asked once per run, and only if a live file is folded
    cfg = {**cfg, "stream_nodes": functools.cache(lambda: stream_nodes(cfg))}

    for root in cfg["roots"]:
        try:
            acqs = list_acquisitions(root["path"], newest_first=True)
        except Degraded as e:
            report["errors"].append(str(e))
            report["degraded"] = True
            continue
        # a root of large files takes its own, smaller share of the run
        root_budget = root.get("max_files") or budget
        for acq in acqs:
            if only_acq and acq != only_acq:
                continue
            if expire.expired(cfg, Path(cfg["waterfalls_dir"]) / root["name"] / acq, acq,
                              cfg["keep_days"], time.time(), os.path.join(root["path"], acq)):
                continue
            n = process_acquisition(root, acq, cfg, min(budget, root_budget), report)
            if n:
                report["acquisitions_touched"] += 1
                report["files_rendered"] += n
                budget -= n
                root_budget -= n

    if only_acq is None:
        expire.run(cfg, report)
    report["run_seconds"] = round(time.perf_counter() - t0, 2)
    return report


def write_state(path, cfg: dict, report: dict) -> None:
    try:
        write_json_atomic(path, {
            "updated": time.time(),
            "waterfalls_dir": cfg["waterfalls_dir"],
            "roots": [r["name"] for r in cfg["roots"]],
            **{k: v for k, v in report.items() if k != "degraded"},
        })
    except OSError as e:
        log.warning("could not write state file %s: %s", path, e)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        prog="waterfall", description="render visibility waterfall images")
    ap.add_argument("-c", "--config", required=True, help="path to YAML config")
    ap.add_argument("--acq", default=None, help="render only this acquisition")
    ap.add_argument("--max-files", type=int, default=None,
                    help="override max_files_per_run (0 = unlimited)")
    ap.add_argument("--level", type=int, default=None,
                    help="deflate level (default 6; 4 is faster for a backfill)")
    ap.add_argument("-n", "--dry-run", action="store_true",
                    help="report what would be rendered, write nothing")
    ap.add_argument("--repalette", action="store_true",
                    help="refresh every rendered image's palette and exit "
                         "(after a colormap change; touches no pixels)")
    ap.add_argument("--relabel", action="store_true",
                    help="re-derive every acquisition's element labels from "
                         "its source files and exit (touches no pixels)")
    ap.add_argument("--state-dir", default=None,
                    help="where state.json and the run lock live (default: "
                         "systemd's $STATE_DIRECTORY, else /var/lib/choco/waterfall)")
    ap.add_argument("-v", "--verbose", action="count", default=0)
    args = ap.parse_args(argv)

    setup_logging(args.verbose, log)

    try:
        cfg = load_config(args.config)
    except (OSError, ValueError, yaml.YAMLError) as e:
        log.error("bad config %s: %s", args.config, e)
        return 1
    state_dir = job_state_dir("waterfall", args.state_dir)
    if args.max_files is not None:
        cfg["max_files_per_run"] = args.max_files
    if args.level is not None:
        cfg["level"] = args.level

    if args.dry_run:
        total = 0
        for root in cfg["roots"]:
            try:
                acqs = list_acquisitions(root["path"], newest_first=True)
            except Degraded as e:
                log.error("%s", e)
                return 2
            for acq in acqs:
                out_dir = Path(cfg["waterfalls_dir"]) / root["name"] / acq
                if expire.expired(cfg, out_dir, acq, cfg["keep_days"], time.time(),
                                  os.path.join(root["path"], acq)):
                    continue
                store = AcquisitionStore(out_dir, acq, root["name"])
                files = source_files(os.path.join(root["path"], acq))
                n, pend = len(files), len(pending_candidates(store, files, cfg["file_stride"]))
                if pend > 0:
                    print(f"{root['name']}/{acq}: {pend} of {n} files pending")
                    total += pend
        print(f"{total} files pending")
        expire.run(cfg, {"errors": []}, dry_run=True)
        return 0

    # Two processes appending to one image would interleave their deflate
    # segments and corrupt it: the crash-recovery discipline replays a
    # *sequential* history, it cannot repair an interleaved one.
    lock_path = state_dir / "waterfall.lock"
    with single_run(lock_path) as acquired:
        if not acquired:
            log.info("another run holds %s; nothing to do", lock_path)
            return 0
        if args.repalette:
            # a maintenance pass: no state file, that is the timer's record
            report = repalette(cfg, only_acq=args.acq)
            for e in report["errors"][:20]:
                log.warning("%s", e)
            log.info("refreshed %d palettes across %d acquisition(s) in %.1fs",
                     report["images"], report["acquisitions_touched"],
                     report["run_seconds"])
            return 2 if report["degraded"] else 0
        if args.relabel:
            report = relabel(cfg, only_acq=args.acq)
            for e in report["errors"][:20]:
                log.warning("%s", e)
            log.info("relabelled %d acquisition(s), cleared %d, in %.1fs",
                     report["relabelled"], report["cleared"],
                     report["run_seconds"])
            return 2 if report["degraded"] else 0
        report = run(cfg, only_acq=args.acq)
        write_state(state_dir / STATE_NAME, cfg, report)

    for e in report["errors"][:20]:
        log.warning("%s", e)
    log.info("rendered %d file(s) across %d acquisition(s) in %.1fs; "
             "backlog %d, skipped %d",
             report["files_rendered"], report["acquisitions_touched"],
             report["run_seconds"], report["backlog"], report["skipped"])
    if report.get("images_removed"):
        log.info("removed %d image files: the crosses of %d acquisition(s), everything of %d",
                 report["images_removed"], report["acquisitions_trimmed"],
                 report["acquisitions_removed"])

    # Only an unavailable dependency is "degraded" -- a file that can
    # never be rendered is recorded once and does not colour the badge
    # yellow forever, since retrying it would not self-heal.
    return 2 if report["degraded"] else 0


if __name__ == "__main__":
    sys.exit(main())
