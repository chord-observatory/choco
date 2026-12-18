"""The jobs choco shows (``JOBS``) and what each job's page summarises
from the files the job keeps (``JOB_DETAILS``).

One function per job, ``f(state, run, svc)``: the job's state and run
files already read (None when missing) and its registry entry (for the
files beside them -- calibration's archives, the mapmaker's images).  Each
pre-shapes everything its ``_detail_<name>.html`` touches, so a malformed
file fails here, under :func:`choco.web._service_detail`'s guard, and not
mid-render.  Nothing here reads the request or the app.
"""

import logging
from pathlib import Path

from markupsafe import Markup

from .jobclient import CALIBRATION_ARCHIVE_GLOB, MANUAL_OVERRIDES_NAME, RUN_NAME, STATE_NAME
from .jobstatus import EOP_STALE_AFTER_S, read_state_json
from .manualflags import read_manual_flags
from .timefmt import fmt_utc

logger = logging.getLogger(__name__)


def file_mtime(path: Path | None) -> int | None:
    """A file's mtime as an integer, None when it is not there."""
    if path is None:
        return None
    try:
        return int(path.stat().st_mtime)
    except OSError:
        return None


#: PNGs the mapmaker job writes, by the name the page requests them under:
#: the fold-in's sky and daily maps, the deconvolution's clean map and
#: that map in context on the 408 MHz sky.
MAPMAKER_IMAGES = {"sky": "sky.png", "daily": "daily.png", "clean": "clean.png",
                   "sky-strip": "sky-strip.png", "daily-strip": "daily-strip.png",
                   "clean-strip": "clean-strip.png", "context": "context.png"}


def _mapmaker_clean_facts(root: Path) -> dict | None:
    """What the deconvolution step (``clean.py``, its own timer) last did,
    from its ``clean.json``: the CLEAN's numbers, the brightest components
    and why it is degraded if it is.  None until it has run."""
    facts = read_state_json(root / "clean.json")
    if not isinstance(facts, dict) or not facts:
        return None
    comps = []
    for c in (facts.get("components") or [])[:8]:
        try:
            comps.append({"ra_deg": float(c["ra_deg"]), "dec_deg": float(c["dec_deg"]),
                          "flux": float(c["flux"])})
        except (KeyError, TypeError, ValueError):
            continue
    beam = facts.get("beam_deg") if isinstance(facts.get("beam_deg"), list) else None

    def num(key):
        v = facts.get(key)
        return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None

    return {
        "updated": fmt_utc(facts.get("updated")),
        "data_to": fmt_utc(facts.get("map_data_time")),
        "iterations": int(facts["iterations"]) if isinstance(facts.get("iterations"), int) else None,
        "n_components": int(facts["n_components"]) if isinstance(facts.get("n_components"), int) else None,
        "threshold": num("threshold"),
        "sigma_before": num("sigma_before"),
        "sigma_after": num("sigma_after"),
        "run_seconds": num("run_seconds"),
        "beam_deg": [float(beam[0]), float(beam[1])] if beam and len(beam) == 2 else None,
        "components": comps,
        "degraded": [str(d) for d in (facts.get("degraded") or [])][:5],
    }


def mapmaker_detail(state: dict | None, run, svc) -> dict | None:
    """The MAP page's facts from the job's per-run state file: what was
    folded in, the calibration the maps rest on, and the images' mtimes
    (so the page refetches a PNG exactly when a run replaced it)."""
    if state is None:
        return None
    gains = state.get("gains") if isinstance(state.get("gains"), dict) else None
    coverage = state.get("coverage") if isinstance(state.get("coverage"), dict) else {}
    root = svc["state_file"].parent      # the images sit beside the state file
    images = {key: file_mtime(root / fname) for key, fname in MAPMAKER_IMAGES.items()}
    rng = state.get("colour_range_mhz") or []
    return {
        "updated": fmt_utc(state.get("updated")),
        "clean": _mapmaker_clean_facts(root),
        "pointing_dec_deg": state.get("pointing_dec_deg"),
        "pointing_check": (state["pointing_check"]
                           if isinstance(state.get("pointing_check"), dict) else None),
        "colour_bins": int(state["colour_bins"]) if state.get("colour_bins") is not None else None,
        "colour_range_mhz": (float(rng[0]), float(rng[1])) if len(rng) == 2 else None,
        "stretch": state.get("stretch"),
        "last_file_idx": state.get("last_file_idx"),
        "last_sample": fmt_utc(state.get("last_sample_time")),
        "files_processed": state.get("files_processed"),
        "files_imaged": state.get("files_imaged"),
        "files_uncalibrated": state.get("files_uncalibrated"),
        "backlog": state.get("backlog"),
        "run_seconds": state.get("run_seconds"),
        "n_samples_total": state.get("n_samples_total"),
        "calibrator": state.get("calibrator"),
        "cal_samples_pending": state.get("cal_samples_pending"),
        "gains": {
            "calibrator": gains.get("calibrator"),
            "solved_at": fmt_utc(gains.get("solved_at")),
            "transit": fmt_utc(gains.get("transit_time")),
            "n_samples": gains.get("n_samples"),
            "n_dead_products": gains.get("n_dead_products"),
            "n_products": gains.get("n_products"),
        } if gains else None,
        "coverage": {k: v for k, v in coverage.items() if isinstance(v, dict)},
        "degraded": [str(d) for d in (state.get("degraded") or [])][:10],
        "skipped": [str(e) for e in (state.get("skipped") or [])][:10],
        "skipped_total": len(state.get("skipped") or []),
        "errors": [str(e) for e in (state.get("errors") or [])][:10],
        "images": images,
    }



#: Elements per column of the bffs page's element grid: kotekan's
#: element order runs down each column, so the 64-dish [P][D] axis is
#: eight columns of X then eight of Y.
ELEMENTS_PER_COLUMN = 8


def element_grid(labels: list[str], bad: set[str], sources: dict,
                  per_column: int = ELEMENTS_PER_COLUMN,
                  manual: set[str] | None = None) -> list[list[dict | None]]:
    """The element axis as table rows, *per_column* elements to a column.

    Column *c* holds elements ``c*per_column .. c*per_column+per_column-1``
    top to bottom; row *r* is therefore every element whose index is
    ``r`` modulo *per_column*.  Cells are ``{"label", "index", "bad",
    "sources", "manual"}`` — ``manual`` says the label is in the override
    file now, which can run ahead of ``bad`` (the job applies the file on
    its next run); a ragged last column is padded with ``None``.  Empty
    when there is no axis, so the template can fall back to the list.
    """
    manual = manual or set()
    columns = [labels[i:i + per_column]
               for i in range(0, len(labels), per_column)]
    rows = []
    for r in range(min(per_column, len(labels))):
        rows.append([
            {"label": col[r], "index": c * per_column + r,
             "bad": col[r] in bad, "sources": sources.get(col[r], ""),
             "manual": col[r] in manual}
            if r < len(col) else None
            for c, col in enumerate(columns)])
    return rows


def bffs_manual_state(manual_file, run: dict | None) -> dict:
    """What the page knows about manual flagging.

    ``enabled`` is whether the grid may edit the override file
    (``bffs.control``); ``labels`` is what that file lists now; ``error``
    an unreadable file;
    ``job_path`` the file the job's ``manual`` source reported reading
    (from the run file) and ``mismatch`` whether that differs from ours —
    a click would then write where the job never looks, so the grid says
    so and the route refuses.
    """
    out = {"enabled": manual_file is not None, "path": str(manual_file) if manual_file else None,
           "labels": set(), "error": None, "job_path": None, "mismatch": False}
    if manual_file is None:
        return out
    try:
        out["labels"] = read_manual_flags(manual_file) or set()
    except ValueError as e:
        out["error"] = str(e)
    job_path = job_manual_path(run)
    out["job_path"] = job_path
    if job_path is not None and not same_path(job_path, manual_file):
        out["mismatch"] = True
    return out


def job_manual_path(run: dict | None) -> str | None:
    """The override file the job's ``manual`` source read, per the run
    file; ``""`` when the job ran with no manual source; ``None`` when
    there is no run file to tell."""
    if not isinstance(run, dict) or not isinstance(run.get("sources"), list):
        return None
    for src in run["sources"]:
        if isinstance(src, dict) and src.get("kind") == "manual":
            detail = src.get("detail") if isinstance(src.get("detail"), dict) else {}
            return str(detail.get("path") or "")
    return ""


def same_path(a, b) -> bool:
    try:
        return Path(str(a)).resolve() == Path(str(b)).resolve()
    except OSError:
        return str(a) == str(b)


def float_or_none(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def calibration_detail(state: dict | None, run: dict | None, svc: dict) -> dict | None:
    """The CALIBRATION page's summary from the job's two files and the
    archives beside them.

    ``run.json`` is written every run and says what the run did and why
    (skipped: no night yet, or already sent; degraded: the products are
    unreachable; ok: sent, or not sent and why) -- the question "why has
    it not sent anything?" answered without the journal.  Its ``nightly``
    is the run record of the pipeline on the calibration host, which the
    job copies from the product directory.  ``state.json`` changes only
    when a night's gains arrive or are sent.  The archives are the
    ``gain_*.h5`` copies in the state directory, newest first.
    """
    archives = []
    try:
        files = sorted(svc["state_file"].parent.glob(CALIBRATION_ARCHIVE_GLOB),
                       key=lambda f: f.stat().st_mtime, reverse=True)
    except OSError:
        files = []
    for f in files[:10]:
        try:
            st = f.stat()
        except OSError:
            continue
        archives.append({"name": f.name, "bytes": st.st_size,
                         "mtime": st.st_mtime, "mtime_fmt": fmt_utc(st.st_mtime)})
    if state is None and run is None and not archives:
        return None
    out: dict = {"has_state": state is not None, "has_run": run is not None,
                 "archives": archives}
    if state is not None:
        out.update({
            "updated": fmt_utc(state.get("updated")),
            "transit_time": fmt_utc(state.get("transit_time")),
            "source": state.get("source"),
            "good_frac": float_or_none(state.get("good_frac")),
            "filled_frac": float_or_none(state.get("filled_frac")),
            "n_calibrated": state.get("n_calibrated"),
            "n_elements": state.get("n_elements"),
            "sent": state.get("sent"),
            # Gains taken out of kotekan and not replaced since
            "withdrawn": ({**gone, "time_fmt": fmt_utc(gone.get("time"))}
                          if isinstance(gone := state.get("withdrawn"), dict) else None),
            "archive": (Path(str(state["archive"])).name
                        if state.get("archive") else None),
        })
    if run is not None:
        status = str(run.get("status") or "unknown")
        out["run"] = {
            "status": status,
            "time": float_or_none(run.get("time")),
            "time_fmt": fmt_utc(run.get("time")),
            "reason": run.get("reason"),
            "exit_code": run.get("exit_code"),
            "source": run.get("source"),
            "night": run.get("night"),
            "archive_only": run.get("archive_only"),
            "dry_run": run.get("dry_run"),
        }
        nightly = run.get("nightly")
        if isinstance(nightly, dict):
            out["nightly"] = {
                "status": str(nightly.get("status") or "unknown"),
                "time": float_or_none(nightly.get("time")),
                "time_fmt": fmt_utc(nightly.get("time")),
                "reason": nightly.get("reason"),
                "night": nightly.get("night"),
                "seconds": float_or_none(nightly.get("seconds")),
            }
    return out


def bffs_detail(state: dict | None, run: dict | None, svc: dict) -> dict | None:
    """The BFFS page's summary from the job's two files.

    The state file says what the flags *are* (bad list, element axis,
    transitions; rewritten only when the list changes); the run file
    says how the last run *measured* them (per-source status, what was
    skipped or abstained and why; rewritten every run).  Either may be
    missing; ``None`` only when both are.  The registry entry's manual
    override file adds its current contents to the grid.
    """
    run_summary = _bffs_run_summary(run)
    if state is None and run_summary is None:
        return None
    manual = bffs_manual_state(svc["manual_file"], run)
    has_state = state is not None
    state = state or {}
    history = [h for h in (state.get("history") or [])
               if isinstance(h, dict)]
    flagged_by = state.get("flagged_by") or {}
    flag_reasons = state.get("flag_reasons")
    flag_reasons = flag_reasons if isinstance(flag_reasons, dict) else {}

    def attribution(label, kinds) -> str:
        # which source(s) flagged the feed, each with the reason it gave
        # where it gave one: "power: not in PDB table", "manual"
        reasons = flag_reasons.get(label)
        reasons = reasons if isinstance(reasons, dict) else {}
        return ", ".join(f"{kind}: {reasons[kind]}" if reasons.get(kind) else str(kind)
                         for kind in (kinds or []))

    # absent for state files written before attribution existed
    sources = ({str(label): attribution(str(label), kinds)
                for label, kinds in flagged_by.items()}
               if isinstance(flagged_by, dict) else {})
    bad_inputs = [str(label) for label in (state.get("bad_inputs") or [])]
    # the element axis the flags index, recorded by bffs since
    # 2026-09; an older state file has none and the page shows the
    # bad list alone
    labels = [str(label) for label in (state.get("labels") or [])]
    return {
        "has_state": has_state,
        "updated": fmt_utc(state.get("updated")),
        "update_id": state.get("update_id"),
        "bad_inputs": bad_inputs,
        "flagged_by": sources,
        "n_elements": len(labels),
        "element_rows": element_grid(labels, set(bad_inputs), sources,
                                      manual=manual["labels"]),
        "manual": manual,
        # pre-shape everything the template touches, so a malformed
        # entry fails here (-> detail None) and not mid-render
        "history": [{
            "time_fmt": fmt_utc(h.get("time")),
            "became_bad": list(h.get("became_bad") or []),
            "became_good": list(h.get("became_good") or []),
            "n_bad": len(h.get("bad_inputs") or []),
        } for h in reversed(history[-10:])],
        "history_total": len(history),
        "run": run_summary,
    }


def _opt_int(value):
    return None if value is None else int(value)


def fmt_age(seconds) -> str:
    s = float(seconds)
    if s < 90:
        return f"{s:.0f} s"
    if s < 5400:
        return f"{s / 60:.0f} min"
    if s < 172800:
        return f"{s / 3600:.1f} h"
    return f"{s / 86400:.1f} d"


def _bffs_run_summary(run) -> dict | None:
    """The run file pre-shaped for the template, or ``None``.

    Parsed under its own guard so a malformed run file costs only the
    "last run" block, not the state summary beside it.
    """
    if not isinstance(run, dict):
        return None
    try:
        sources = []
        for src in run.get("sources") or []:
            if not isinstance(src, dict):
                continue
            detail = src.get("detail") if isinstance(src.get("detail"), dict) else {}
            kind = str(src.get("kind") or "?")
            sources.append({
                "kind": kind,
                "status": str(src.get("status") or "unknown"),
                "reason": str(src["reason"]) if src.get("reason") else None,
                "n_flagged": _opt_int(src.get("n_flagged")),
                "n_measured": _opt_int(src.get("n_measured")),
                "summary": bffs_source_summary(kind, detail),
            })
        age = run.get("kotekan_file_age_s")
        return {
            "time": float(run["time"]) if run.get("time") is not None else None,
            "time_fmt": fmt_utc(run.get("time")),
            "status": str(run.get("status") or "unknown"),
            "exit_code": _opt_int(run.get("exit_code")),
            "degraded": [str(r) for r in (run.get("degraded") or [])],
            "error": str(run["error"]) if run.get("error") else None,
            "kotekan_file": (str(run["kotekan_file"])
                             if run.get("kotekan_file") else None),
            "kotekan_file_age": fmt_age(age) if age is not None else None,
            "kotekan_file_reason": (str(run["kotekan_file_reason"])
                                    if run.get("kotekan_file_reason") else None),
            "n_elements": _opt_int(run.get("n_elements")),
            "n_bad": _opt_int(run.get("n_bad")),
            "sent": run.get("sent"),
            "sources": sources,
        }
    except (TypeError, ValueError, KeyError, AttributeError) as e:
        logger.warning(f"bffs run file: unusable contents: {e}")
        return None


def bffs_source_summary(kind: str, d: dict) -> str:
    """One line from a source's free-form report detail, by source kind.

    Every key is optional (older run files, future sources); anything
    unrecognised falls back to ``key=value`` pairs.
    """
    parts: list[str] = []
    if kind == "power-outlier":
        if d.get("band_coverage") is not None:
            parts.append(f"band coverage {float(d['band_coverage']):.0%}")
        if d.get("rows") is not None:
            rows = f"{int(d['rows'])} rows"
            if d.get("tail_rows_skipped"):
                rows += f" ({int(d['tail_rows_skipped'])} empty tail rows skipped)"
            parts.append(rows)
        if d.get("median_power") is not None:
            parts.append(f"median power {float(d['median_power']):.4g}")
        if d.get("n_in_file") is not None and d.get("n_not_in_file"):
            n_in, n_out = int(d["n_in_file"]), int(d["n_not_in_file"])
            parts.append(f"{n_in} of {n_in + n_out} elements in the file")
        if d.get("n_excluded"):
            types = d.get("exclude_types")
            named = ", ".join(str(t) for t in types) if isinstance(types, list) else "type"
            parts.append(f"{int(d['n_excluded'])} {named} elements not compared")
        if d.get("file"):
            parts.append(Path(str(d["file"])).name)
    elif kind == "spectral-shape":
        pols = d.get("pols")
        if isinstance(pols, dict):
            for pol, s in pols.items():
                if isinstance(s, dict) and s.get("limit") is not None:
                    parts.append(f"{pol}: {int(s.get('n') or 0)} feeds, "
                                 f"limit ±{float(s['limit']):.3f} dex/octave")
        if d.get("n_held"):
            parts.append(f"{int(d['n_held'])} held from earlier files")
        if d.get("file"):
            parts.append(Path(str(d["file"])).name)
    elif kind == "dish-type":
        counts = d.get("type_counts")
        if isinstance(counts, dict) and counts:
            parts.append(" / ".join(f"{int(n)} {t}" for t, n in counts.items()))
        bad = d.get("bad_types")
        if isinstance(bad, list) and bad:
            parts.append("bad: " + ", ".join(str(t) for t in bad))
        if d.get("n_untyped"):
            parts.append(f"{int(d['n_untyped'])} untyped (left good)")
    elif kind == "rfi":
        n = d.get("n_endpoints")
        if n is not None:
            used = int(n) - int(d.get("n_failed") or 0) - int(d.get("n_stale") or 0)
            parts.append(f"{used} of {int(n)} /sk endpoints used")
        if d.get("n_failed"):
            parts.append(f"{int(d['n_failed'])} unreachable")
        if d.get("n_stale"):
            parts.append(f"{int(d['n_stale'])} stale")
        skipped = [n for n in (d.get("skipped_nodes") or []) if isinstance(n, dict)]
        if skipped:
            parts.append("not polled: " + ", ".join(
                f"{n.get('node')} ({n.get('status')})" for n in skipped))
        bounds = d.get("sk_bounds")
        if isinstance(bounds, list) and len(bounds) == 2:
            parts.append(f"SK bounds {bounds[0]}–{bounds[1]}")
    elif kind == "power":
        if d.get("n_watched") is not None:
            parts.append(f"{int(d['n_watched'])} feeds watched")
        if d.get("n_unpowered") is not None:
            parts.append(f"{int(d['n_unpowered'])} unpowered")
        if d.get("n_unmapped"):
            parts.append(f"{int(d['n_unmapped'])} not in the PDB table"
                         + (" (flagged absent)" if d.get("unmapped_flagged")
                            else " (left good)"))
        if d.get("map_source"):
            parts.append(f"map: {d['map_source']}")
        if d.get("map_check") and d["map_check"] != "ok":
            parts.append(str(d["map_check"]))
    elif kind == "manual":
        if d.get("n_listed") is not None:
            parts.append(f"{int(d['n_listed'])} listed")
        if d.get("exists") is False:
            parts.append("override file absent")
        if d.get("not_on_axis"):
            parts.append("not on the axis: "
                         + ", ".join(str(x) for x in d["not_on_axis"]))
    elif kind == "fpga":
        if d.get("n_watched") is not None:
            parts.append(f"{int(d['n_watched'])} feeds watched")
        if d.get("channels_sampled") is not None:
            parts.append(f"{int(d['channels_sampled'])} channels sampled")
    if not parts:
        parts = [f"{k}={v}" for k, v in d.items()
                 if isinstance(v, (str, int, float, bool))][:6]
    return " · ".join(parts)


def eop_detail(state: dict | None, run, svc) -> dict | None:
    """The span of the EOP table the job last broadcast."""
    if state is None:
        return None
    table = state.get("earth_orientation_parameter_table") or []
    stamps = sorted(e["t_inst_ns"] for e in table
                    if isinstance(e, dict) and "t_inst_ns" in e)
    if not stamps:
        return None
    # t_inst_ns is instrument time (frame0-anchored TAI ns), within
    # leap-seconds of unix time — fine for a span display.
    return {
        "entries": len(table),
        "first": fmt_utc(stamps[0] / 1e9),
        "last": fmt_utc(stamps[-1] / 1e9),
    }


POINTING_ROWS = "ABCDEFGH"
POINTING_COLS = range(1, 9)


def pointing_detail(state: dict | None, run: dict | None, svc: dict) -> dict | None:
    """The POINTING page's summary: the latest table as the dishes stand
    (``state.json``, rewritten when the table changes) and what the last
    run did (``run.json``, every run).

    The grid is rows A-H of eight dishes, each cell the dish's angle and
    whether it is the array value (``same``), differs from it (``other``),
    or is not in the table (``None``).  The array value is the one the job
    applied, or None when no value had enough dishes.
    """
    if state is None and run is None:
        return None
    out: dict = {"has_state": state is not None, "has_run": run is not None}
    if run is not None:
        out["run"] = {
            "time": fmt_utc(run.get("time")),
            "status": run.get("status"),
            "reason": run.get("reason"),
            "changed": run.get("changed"),
            "previous": float_or_none(run.get("previous")),
            "paused": run.get("paused") or [],
        }
    if state is not None:
        table = state.get("table") or {}
        array_value = float_or_none(state.get("array_value"))
        rows = []
        for r in POINTING_ROWS:
            cells = []
            for c in POINTING_COLS:
                name = f"{r}{c}"
                value = float_or_none(table.get(name))
                cells.append({
                    "name": name, "value": value,
                    "kind": (None if value is None
                             else "same" if value == array_value else "other"),
                })
            rows.append({"name": r, "cells": cells})
        out.update({
            "time": fmt_utc(state.get("time")),
            "array_value": array_value,
            "outliers": [str(x) for x in state.get("outliers") or []],
            "n_dishes": sum(1 for v in table.values() if float_or_none(v) is not None),
            "rows": rows,
            "cols": list(POINTING_COLS),
        })
    return out


def acqnotes_detail(state, run, svc) -> dict | None:
    """What the notes job has measured (its index: {acq: measured at})
    and what its last run did (the run record)."""
    if not isinstance(state, dict) and not isinstance(run, dict):
        return None
    run = run if isinstance(run, dict) else {}
    return {
        "n_with_notes": len(state) if isinstance(state, dict) else 0,
        "acquisitions": run.get("acquisitions"),
        "backlog": run.get("backlog"),
        "measured": [str(a) for a in (run.get("measured") or [])],
        "written": [str(a) for a in (run.get("written") or [])],
        "run_time": fmt_utc(run.get("time")),
        "run_status": run.get("status"),
    }


def waterfall_detail(state: dict | None, run, svc) -> dict | None:
    """The renderer's last run from its state file."""
    if state is None:
        return None
    errors = [str(e) for e in (state.get("errors") or [])]
    return {
        "updated": fmt_utc(state.get("updated")),
        "roots": ", ".join(str(r) for r in (state.get("roots") or [])),
        "waterfalls_dir": state.get("waterfalls_dir"),
        "files_rendered": state.get("files_rendered"),
        "acquisitions_touched": state.get("acquisitions_touched"),
        "backlog": state.get("backlog"),
        "run_seconds": state.get("run_seconds"),
        "last_acquisition": state.get("last_acquisition"),
        "last_file_idx": state.get("last_file_idx"),
        "errors": errors[:10],
        "errors_total": len(errors),
    }


#: Each job's summariser; the page's ``_detail_<name>.html`` renders what
#: it returns.  A job without one shows the common facts alone.
JOB_DETAILS = {
    "eop": eop_detail,
    "bffs": bffs_detail,
    "calibration": calibration_detail,
    "mapmaker": mapmaker_detail,
    "pointing": pointing_detail,
    "acqnotes": acqnotes_detail,
    "waterfall": waterfall_detail,
}


#: The jobs the menu and the front page's cards show; ``label`` is the
#: badge text.  ``unit`` is the service unit
#: unless ``<name>_cfg.service_unit`` says otherwise; the timer is the
#: same name with ``.timer``.  ``state``, ``run`` and ``manual`` name the
#: files read back from ``<state_dir>/<name>/``, the layout systemd's
#: ``StateDirectory=choco/<name>`` gives the jobs: conventions, not
#: settings.  ``mtime_label`` says what the state file's mtime means on
#: the page; only a job that rewrites its state file on every successful
#: run gets a ``stale_after_s``.  ``page`` is where a folded job is
#: shown (see ``web._service_registry``); ``description`` heads the job's
#: page.  ``pushes`` is the kotekan updatable
#: endpoints the job sets (a tuple), as its own config
#: names it (``endpoint`` in eop.yaml, ``choco.endpoint`` in bffs.yaml and
#: calibration.yaml, the two ``*_endpoint`` keys of tracking.yaml); the
#: X-engine page credits the job with that row.
JOBS: dict[str, dict] = {
    # EOP rewrites its state file on every successful (daily) run, so
    # the mtime doubles as "last successful run" and goes stale.
    "eop": {
        "label": "Earth orientation", "unit": "choco-eop-broadcast.service",
        "state": STATE_NAME, "stale_after_s": EOP_STALE_AFTER_S, "mtime_label": "last run",
        "pushes": ("earth_rotation_data",),
        "description": "Earth-orientation-parameter broadcast — merges IERS data and "
                       "pushes the EOP table to kotekan daily.",
    },
    # bffs rewrites its state file only when the bad-feed list changes,
    # so no staleness threshold: the mtime is "last change".  It also
    # rewrites a run file on *every* run -- what each source measured,
    # what it abstained from and why the exit status was what it was --
    # and its ``manual`` source reads the override file the element grid
    # toggles flags in (``bffs.control: false`` makes the grid
    # read-only, the switch the PDB page has).
    "bffs": {
        "label": "Bad feeds", "unit": "choco-bffs-flag.service",
        "state": STATE_NAME, "run": RUN_NAME, "manual": MANUAL_OVERRIDES_NAME,
        "mtime_label": "last change", "pushes": ("updatable_config/bad_inputs",),
        "description": "Feed flagging — combines per-feed health sources and pushes the "
                       "bad-input list to kotekan on change.",
    },
    # calibration rewrites its state file once per night of gains; a
    # night without them (a restart in the window, no data) is silent by
    # design, so an old mtime is informational, not a health downgrade.
    "calibration": {
        "label": "Gain calibration", "unit": "choco-calibration.service",
        "state": STATE_NAME, "run": RUN_NAME, "mtime_label": "last calibration",
        "pushes": ("updatable_config/gains",),
        "description": "Nightly gain calibration — relays to kotekan the gains the "
                       "pipeline on the calibration host solves from each calibrator transit.",
    },
    # waterfall rewrites its state file on every run, but a run with
    # nothing to render is the normal case between acquisitions, so the
    # mtime is "last run" and never a health downgrade.  The renderer
    # reads the mounts the DATA badge probes, so the two share one badge
    # and one page: /files shows the mounts' scan with the renderer's
    # status below it.
    "waterfall": {
        "label": "Waterfalls", "unit": "choco-waterfall.service",
        "state": STATE_NAME, "mtime_label": "last run", "page": "/files",
    },
    # pointing rewrites its state file (the latest table) only when the
    # table changes, so the mtime is "last change"; what it publishes is
    # vars.yaml in the config library.  run.json says what the last fetch
    # found and whether it changed anything.
    "pointing": {
        "label": "Dish pointing", "unit": "choco-pointing.service",
        "state": STATE_NAME, "run": RUN_NAME, "mtime_label": "last change",
        "description": "Dish pointing — reads the site's antenna angle table and "
                       "writes the array's co-elevation to the config library's "
                       "vars.yaml, pausing the nodes it re-renders.",
    },
    # mapmaker rewrites its state file on every run; a run with nothing
    # new to fold in is the normal case between files, so the mtime is
    # "last run" and never a health downgrade.
    "mapmaker": {
        "label": "Sky maps", "unit": "choco-mapmaker.service",
        "state": STATE_NAME, "mtime_label": "last run",
        "description": Markup(
            "Drift-scan sky maps — folds each new N&sup2; file into a map of every pass, "
            "shown deconvolved in context on the 408 MHz sky, and a map of the last "
            "sidereal day, frequency as hue from red to violet, calibrated on the "
            'brightest source transiting the beam. <a href="{root}/files">The data it reads</a>.'),
    },
    # acqnotes rewrites its index only when it measures an acquisition,
    # so the mtime is "last measurement"; between acquisitions an hourly
    # run that finds nothing new is normal.  It writes the notes /files
    # shows, so it is folded into DATA like the waterfall.
    "acqnotes": {
        "label": "Acquisition notes", "unit": "choco-acqnotes.service",
        "state": "index.json", "run": RUN_NAME, "mtime_label": "last measurement",
        "page": "/files",
    },
    # tracking rewrites its state file when a beam goes on or off, so the
    # mtime is "last change"; run.json says every minute which target
    # each beam follows.  Its page is /beams, where its targets are kept.
    "tracking": {
        "label": "Tracking beams", "unit": "choco-tracking.service",
        "state": STATE_NAME, "run": RUN_NAME, "mtime_label": "last change",
        "page": "/beams",
        "pushes": ("updatable_config/bb_tracking_beams", "updatable_config/bb_beam_outputs",
                   "updatable_config/bb_fixed_outputs"),
    },
    # pulsardumps rewrites its state file when it has asked for a dump, so
    # the mtime is "last dump"; run.json says every minute what it sent.
    "pulsardumps": {
        "label": "Pulsar dumps", "unit": "choco-pulsardumps.service",
        "state": STATE_NAME, "run": RUN_NAME, "mtime_label": "last dump",
    },
    # eventmap redraws its map twice a day and rewrites its state file
    # with it, so the mtime is "last map"; a state older than a day
    # means the timer has stopped.  Its page is /incoherent, under the
    # search it draws.
    "eventmap": {
        "label": "Event map", "unit": "choco-eventmap.service",
        "state": STATE_NAME, "run": RUN_NAME, "stale_after_s": 86400,
        "mtime_label": "last map", "page": "/incoherent",
    },
    # dumpplot rewrites its state file on every run (every minute), so the
    # mtime is "last run"; a dump is plotted once, and a run with no dump
    # ready is the normal case.  Its page is /triggers, beside the triggers.
    "dumpplot": {
        "label": "Dump plots", "unit": "choco-dumpplot.service",
        "state": STATE_NAME, "run": RUN_NAME, "stale_after_s": 3600,
        "mtime_label": "last run", "page": "/triggers",
    },
    # dumpfile rewrites its state file on every run (every 5 min), like
    # dumpplot, and a run with no dump to assemble is the normal case.
    "dumpfile": {
        "label": "Dump files", "unit": "choco-dumpfile.service",
        "state": STATE_NAME, "run": RUN_NAME, "stale_after_s": 3600,
        "mtime_label": "last run", "page": "/triggers",
    },
    # orbits rewrites its state file on every run that asks a source,
    # failed or not, and its timer asks one every day: an older state
    # means the timer has stopped.  run.json names a source that failed.
    "orbits": {
        "label": "Satellite orbits", "unit": "choco-orbits.service",
        "state": STATE_NAME, "run": RUN_NAME, "stale_after_s": 25 * 3600,
        "mtime_label": "last fetch",
        "description": "Satellite orbits — fetches the current orbit elements of every "
                       "catalogued object once a day and keeps each fetch in "
                       "the orbit archive.",
    },
}
