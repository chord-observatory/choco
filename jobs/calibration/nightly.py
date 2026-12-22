#!/usr/bin/env python3
"""The nightly calibration: RFI mask, gains and ring map of one calibrator
transit, from the N² files, with chord_pipeline's tasks.

Runs on the calibration host, in the pipeline's venv, from a timer.  A run
takes the newest complete night that has no products yet, and does nothing
when there is none, so the timer can tick often.  The night is run in
frequency blocks (it does not fit in memory in one piece), then one run for
the band and one for the ring map: see pipeline_tasks.py.  The low band,
which only some rows of dishes have, is the blocks and the band's run a
second time (run_low_band).  The products go
to ``<product_dir>/<acquisition>_<YYYYMMDD>/``, complete or not at all, and
``night.json`` in there is the record that the night is done.

The relay (calibration.py, on the choco host) sends the gains on to kotekan;
this script talks to neither choco nor kotekan.

    nightly.py -c /etc/choco/calibration.yaml [--night YYYY-MM-DD]
"""

from __future__ import annotations

import argparse
import datetime
import glob
import json
import logging
import os
import pickle
import shutil
import subprocess
import sys
import time
from pathlib import Path

import h5py
import numpy as np
import yaml

from choco.jobclient import (Degraded, failure, refuse_unknown, setup_logging, single_run,
                             write_json_atomic, write_run)

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import gainfile  # noqa: E402
import stage_configs  # noqa: E402

log = logging.getLogger("calibration.nightly")

UTC = datetime.timezone.utc

#: The record of a finished night, in its product directory.
NIGHT_NAME = "night.json"
#: The newest finished night, in the product directory (the relay reads it).
STATE_NAME = "state.json"

DEFAULTS = {
    "source": "TAU_A",
    # Hours on each side of the transit (2560 samples of 10 s)
    "source_window": 3.55,
    # A night with less than this on either side is not calibrated
    "min_window": 1.0,
    "data_root": "/mnt/cs00/data/kotekan_vis_files/subset",
    "product_dir": "/mnt/cs00/data/kotekan_vis_files/calibration",
    "nightly": {
        # Local disk: about 35 GB while a night runs
        "work_dir": "/var/tmp/calibration",
        # A block of 64 channels peaks at about 16 GB; `workers` run at once
        "block_channels": 64,
        "workers": 4,
        # How far back to look for a night without products
        "lookback_nights": 2,
        # After the end of the window, for recv to finish the last file
        "settle_s": 1800,
        # Failed runs of one night before it is left alone
        "max_attempts": 3,
        # The decomposition is made within this hour angle of the source
        # (EigenCalibration reads nothing beyond its own, the same)
        "max_hour_angle": 20.0,
        # `recompute` decomposes the visibilities again; `file` takes
        # kotekan's real-time decomposition from the files when they have one
        # made with the pipeline's baseline mask, and recomputes when not
        "decomposition": "file",
        # Also calibrate the rows that have sky below the band, there
        # (stage_configs.LOW_FREQ_RANGE, LOW_ROWS).  A night whose low band
        # fails still has the band's gains
        "low_band": True,
    },
}

DECOMPOSITIONS = ("recompute", "file")

#: A night goes on without the blocks that fail, up to this share of them.
MAX_FAILED_BLOCKS = 0.25

#: The low band's runs and products, in the work and the product directory.
LOW_DIR = "low"

LOW_PRODUCTS = ("rfimask_sens_mad_{name}.h5", "gain_flagged_{name}.h5", "gain_final_{name}.h5",
                "gain_interp_{name}.h5")
RINGMAP = "ringmap_{name}.h5"
PRODUCTS = LOW_PRODUCTS + (RINGMAP,)

#: Every top-level key of calibration.yaml: this script's and the relay's
#: (calibration.py), which reads the same file.
CONFIG_KEYS = (*DEFAULTS, "relay", "choco")


def load_config(path) -> dict:
    with open(path) as fh:
        raw = yaml.safe_load(fh) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: not a mapping")
    refuse_unknown(raw, CONFIG_KEYS, path)
    cfg = {**DEFAULTS, **{k: v for k, v in raw.items() if k != "nightly"}}
    cfg["nightly"] = {**DEFAULTS["nightly"], **(raw.get("nightly") or {})}
    refuse_unknown(cfg["nightly"], DEFAULTS["nightly"], f"{path}: nightly")
    if cfg["nightly"]["decomposition"] not in DECOMPOSITIONS:
        raise ValueError(f"{path}: nightly.decomposition is not one of {DECOMPOSITIONS}")
    return cfg


def utc(t: float) -> datetime.datetime:
    return datetime.datetime.fromtimestamp(t, UTC)


def night_name(found: dict) -> str:
    """The name of a night's products, as chord_pipeline's make_config has it."""
    return f"{found['acquisition']}_{utc(found['transit']):%Y%m%d}"


def attempts_path(work: Path) -> Path:
    return work / "attempts"


def attempts(work: Path) -> int:
    try:
        return int(attempts_path(work).read_text())
    except (OSError, ValueError):
        return 0


def pick_night(cfg: dict, now: float, only: str | None = None):
    """The newest complete night without products, as ``(found, name)``, or
    ``(None, why)``.  *only* (``YYYY-MM-DD``) names the night instead."""
    from chord_pipeline.core.dataquery import find_transit, source_transit, to_date

    half = cfg["source_window"] * 3600.0
    product_dir, work_dir = Path(cfg["product_dir"]), Path(cfg["nightly"]["work_dir"])
    today = utc(now).date()
    dates = [to_date(only)] if only else [
        today - datetime.timedelta(days=d) for d in range(cfg["nightly"]["lookback_nights"] + 1)]
    why = None
    for date in dates:
        day0 = datetime.datetime.combine(date, datetime.time(), UTC).timestamp()
        transit = source_transit(cfg["source"], day0)
        if now < transit + half + cfg["nightly"]["settle_s"]:
            continue
        try:
            found = find_transit(cfg["source"], "acq_*", night=f"{date:%Y-%m-%d}",
                                 window=cfg["source_window"], data_root=cfg["data_root"])
        except RuntimeError as exc:
            # No acquisition holds this transit
            log.info("%s: %s", date, exc)
            continue
        name = night_name(found)
        if (product_dir / name / NIGHT_NAME).exists():
            why = why or f"{name} is done"
            continue
        need = min(cfg["min_window"], cfg["source_window"])
        if min(found["before"], found["after"]) < need - 1e-6:
            reason = (f"{found['before']:.2f} h before and {found['after']:.2f} h after the "
                      f"transit, less than {need} h")
            log.warning("%s: %s; not calibrated", name, reason)
            (product_dir / name).mkdir(parents=True, exist_ok=True)
            write_json_atomic(product_dir / name / NIGHT_NAME, {
                "name": name, "status": "skipped", "reason": reason,
                "acquisition": found["acquisition"], "transit_time": found["transit"],
                "finished": time.time()})
            continue
        if attempts(work_dir / name) >= cfg["nightly"]["max_attempts"] and not only:
            gave_up = (f"{name} failed {attempts(work_dir / name)} times; "
                       f"remove {work_dir / name} to retry")
            log.warning("%s", gave_up)
            why = why or gave_up
            continue
        return found, name
    return None, why or "no complete night yet"


def clean_work(cfg: dict, now: float, keep: str | None = None) -> None:
    """Remove the work directories of nights the timer no longer runs.

    A night that fails keeps its work directory, for the next run and for
    whoever looks at it.  Once the night is behind the lookback no run takes
    it up again, and the directory (tens of GB) would stay for good.  *keep*
    is the night about to run, which ``--night`` can take from any date.
    """
    work_dir = Path(cfg["nightly"]["work_dir"])
    oldest = utc(now).date() - datetime.timedelta(days=cfg["nightly"]["lookback_nights"])
    for path in work_dir.glob("acq_*_*"):
        date = path.name.rsplit("_", 1)[-1]
        if (path.is_dir() and path.name != keep and len(date) == 8 and date.isdigit()
                and date < f"{oldest:%Y%m%d}"):
            log.warning("%s: removing the work directory of a night that is not run again",
                        path.name)
            shutil.rmtree(path)


def band_channels(first_file: str, freq_range=None) -> dict:
    """The files' axes and the band's place in them, from the first file.
    *freq_range* names another band than `stage_configs.FREQ_RANGE`."""

    with h5py.File(first_file, "r") as fh:
        freq = fh["index_map/freq"][:]
        labels = [label.decode() for label in fh["index_map/label"][:]]
        input_list = np.array(fh.attrs["input_list"]) if "input_list" in fh.attrs \
            else np.arange(len(labels))
        num_elements = int(fh.attrs.get("num_elements", len(labels)))
        key = gainfile.digital_gain_key(fh)
    centre = freq["centre"]
    lo, hi = freq_range or stage_configs.FREQ_RANGE
    # As LoadCorrDataFiles selects its freq_range
    band = np.flatnonzero((centre >= lo) & (centre <= hi))
    if band.size == 0:
        raise ValueError(f"{first_file} has no channel in {lo}-{hi} MHz")
    # As draco's SelectFreq maps freq_physical to channels
    ring = sorted({int(np.argmin(np.abs(centre[band] - f))) for f in stage_configs.RINGMAP_FREQS})
    return {"freq": freq, "band": band, "ring": ring, "labels": labels,
            "input_list": input_list, "num_elements": num_elements, "digital_gain_key": key}


def _eigen_stages(node):
    """Every EigenN2Iter stage in a kotekan config."""
    if isinstance(node, dict):
        if node.get("kotekan_stage") == "EigenN2Iter":
            yield node
        for value in node.values():
            yield from _eigen_stages(value)


def file_decomposition(files: list[str]):
    """Whether the night can take the decomposition its files carry.

    Returns the baseline mask it was made with (EigenN2Iter's
    ``min_baseline_m``) and ``""``, or None and why not.  Every sender must
    have masked the same baselines, at least the pipeline's; the files must
    keep the two eigenpairs EigenCalibration reads; and the digital gains must
    not change in the night, because the eigenvectors have them in.
    """

    masks, keys = set(), set()
    for ii, path in enumerate(files):
        with h5py.File(path, "r") as fh:
            keys.add(gainfile.digital_gain_key(fh))
            if ii > 0:
                continue
            if not all(name in fh for name in ("eval", "evec", "erms")):
                return None, "the files have no decomposition"
            if fh["eval"].shape[1] < 2:
                return None, "the files keep fewer than two eigenpairs"
            if "config_json" not in fh:
                return None, "the files do not say how the decomposition was made"
            for text in fh["config_json"][()].ravel():
                try:
                    sender = json.loads(text)
                except ValueError:
                    continue
                masks.update(float(stage.get("min_baseline_m", 0.0))
                             for stage in _eigen_stages(sender))
    if len(masks) != 1:
        return None, f"EigenN2Iter's min_baseline_m is {sorted(masks) or 'not in the files'}"
    mask = masks.pop()
    if mask < stage_configs.MIN_BASELINE:
        return None, (f"EigenN2Iter masked the baselines under {mask:g} m, the pipeline masks "
                      f"those under {stage_configs.MIN_BASELINE:g} m")
    if len(keys) != 1:
        return None, "the digital gains change in the night"
    return mask, ""


def pipeline_env(threads: int) -> dict:
    env = dict(os.environ)
    env["OMP_NUM_THREADS"] = env["OPENBLAS_NUM_THREADS"] = env["MKL_NUM_THREADS"] = str(threads)
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(HERE), env.get("PYTHONPATH")]))
    return env


def caput_cmd() -> list[str]:
    """caput's runner, from the venv this script runs in."""
    return [str(Path(sys.executable).with_name("caput-pipeline")), "run"]


def last_line(path: Path) -> str:
    try:
        lines = [line for line in path.read_text(errors="replace").splitlines() if line.strip()]
    except OSError:
        return ""
    errors = [line for line in lines if "Error" in line]
    return (errors or lines or [""])[-1].strip()[:300]


def run_stage(work: Path, stage: str, threads: int) -> None:
    """One caput run in *work*; its output goes to ``<stage>.log``."""
    done = work / f"{stage}.done"
    if done.exists():
        return
    t0 = time.time()
    with open(work / f"{stage}.log", "w") as out:
        rc = subprocess.run(caput_cmd() + [f"{stage}.yaml"], cwd=work, stdout=out,
                            stderr=subprocess.STDOUT, env=pipeline_env(threads)).returncode
    if rc != 0:
        raise RuntimeError(f"{stage} failed ({rc}): {last_line(work / f'{stage}.log')}")
    done.touch()
    log.info("%s: %.0f s", stage, time.time() - t0)


def block_products(work: Path, block: int) -> list[Path]:
    """What the band's run reads of a block."""
    return [work / f"sens_{block:04d}.h5", work / f"eigen_{block:04d}.h5",
            work / f"header_{block:04d}.pkl"]


def block_failure(work: Path, block: int, rc: int) -> str | None:
    """Why a block that ended with *rc* has failed, or None.  caput does not
    write a container with a NaN and still ends with 0, so the files count."""
    if rc != 0:
        return f"block {block} failed ({rc}): {last_line(work / f'block_{block:04d}.log')}"
    for path in block_products(work, block):
        if not path.exists():
            return f"block {block} made no {path.name}: see block_{block:04d}.log"
    return None


def run_blocks(work: Path, blocks: list[int], workers: int) -> dict[int, str]:
    """Run the blocks' stages, *workers* at a time, one thread each.  A
    block that finished in an earlier run is not run again.

    A block that fails does not stop the others.  It is run once more, alone
    (it may have been short of memory), and if it fails again its files are
    removed, so that the band's run joins the others without it.  Returns the
    blocks left out and why.  Raises when more than `MAX_FAILED_BLOCKS` of
    them fail: then the fault is not in a few channels.
    """
    def done(b):
        return work / f"block_{b:04d}.done"

    def run(todo, workers):
        todo, running, failed = list(todo), {}, {}
        while todo or running:
            while todo and len(running) < workers:
                b = todo.pop(0)
                done(b).unlink(missing_ok=True)
                for path in block_products(work, b):
                    path.unlink(missing_ok=True)
                out = open(work / f"block_{b:04d}.log", "w")
                proc = subprocess.Popen(caput_cmd() + [f"block_{b:04d}.yaml"], cwd=work,
                                        stdout=out, stderr=subprocess.STDOUT,
                                        env=pipeline_env(1))
                running[b] = (proc, out)
            for b, (proc, out) in list(running.items()):
                rc = proc.poll()
                if rc is None:
                    continue
                out.close()
                del running[b]
                why = block_failure(work, b, rc)
                if why is None:
                    done(b).touch()
                else:
                    log.warning("%s", why)
                    failed[b] = why
                    if len(failed) > MAX_FAILED_BLOCKS * len(blocks):
                        todo.clear()
            time.sleep(1.0)
        if len(failed) > MAX_FAILED_BLOCKS * len(blocks):
            raise RuntimeError(f"{len(failed)} of {len(blocks)} blocks failed; "
                               f"{failed[min(failed)]}")
        return failed

    todo = [b for b in blocks
            if not done(b).exists() or block_failure(work, b, 0) is not None]
    log.info("%d blocks, %d to run", len(blocks), len(todo))
    t0 = time.time()
    failed = run(todo, workers)
    if failed:
        failed = run(failed, 1)
    for b in failed:
        for path in (*block_products(work, b), work / f"rm_{b:04d}.h5"):
            path.unlink(missing_ok=True)
    log.info("blocks: %.0f s", time.time() - t0)
    return dict(sorted(failed.items()))


def without_blocks(axes: dict, failed: dict[int, str], size: int) -> tuple[dict, list[dict]]:
    """The axes with the failed blocks' channels out of ``band``
    (``whole_band`` keeps them), and the record of what is missing."""
    band = np.asarray(axes["band"])
    keep = np.ones(band.size, dtype=bool)
    record = []
    for b, why in failed.items():
        part = slice(b * size, (b + 1) * size)
        keep[part] = False
        centre = axes["freq"]["centre"][band[part]]
        record.append({"block": b, "mhz": [float(centre.min()), float(centre.max())],
                       "reason": why[:300]})
    return {**axes, "band": band[keep], "whole_band": band}, record


def missing_text(failed_blocks: list[dict]) -> str:
    return ", ".join("{:.0f}-{:.0f} MHz".format(*f["mhz"]) for f in failed_blocks)


def frame_gains(work: Path, name: str, axes: dict):
    """The gains of the runs in *work* on the files' axes: ``gain_final``
    where it has a gain, ``gain_interp`` in the channels it does not.
    Returns the gains, their weights and the weights of the measured gains
    alone; all are 0 outside the band of *axes*."""

    headers = []
    for path in sorted(glob.glob(str(work / "header_*.pkl"))):
        with open(path, "rb") as fh:
            headers.append(pickle.load(fh))
    freq = np.concatenate([h["freq"]["centre"] for h in headers])
    if not np.array_equal(freq, axes["freq"]["centre"][axes["band"]]):
        raise RuntimeError("the blocks' channels are not the band's")
    digital = None
    if all("digital_gain" in h for h in headers):
        digital = np.concatenate([h["digital_gain"] for h in headers], axis=0)

    with h5py.File(work / f"gain_final_{name}.h5", "r") as fh:
        gain, weight = fh["gain"][:], fh["weight"][:]
        if not np.array_equal(fh["index_map/freq"]["centre"][:], freq):
            raise RuntimeError("the gains' channels are not the band's")
    with h5py.File(work / f"gain_interp_{name}.h5", "r") as fh:
        interp_gain, interp_weight = fh["gain"][:], fh["weight"][:]
        if not np.array_equal(fh["index_map/freq"]["centre"][:], freq):
            raise RuntimeError("the interpolated gains' channels are not the band's")
    frame = (digital, axes["band"], axes["freq"].size, axes["input_list"], axes["num_elements"])
    _, measured_weight = gainfile.to_kotekan_frame(gain, weight, *frame)
    filled_gain, filled_weight = gainfile.fill(gain, weight, interp_gain, interp_weight)
    k_gain, k_weight = gainfile.to_kotekan_frame(filled_gain, filled_weight, *frame)
    return k_gain, k_weight, measured_weight


def write_kotekan_gains(work: Path, name: str, found: dict, axes: dict, source: str,
                        low_axes: dict | None = None) -> dict:
    """The night's gains in kotekan's frame (`frame_gains`), with the low
    band's when *low_axes* names its place in the files; returns facts about
    them.  ``good_frac`` counts the measured gains of the band only."""

    k_gain, k_weight, measured_weight = frame_gains(work, name, axes)
    low_facts = {}
    if low_axes is not None:
        if np.intersect1d(axes["band"], low_axes["band"]).size:
            raise RuntimeError("the low band and the band share a channel")
        low_gain, low_weight, low_measured = frame_gains(work / LOW_DIR, name, low_axes)
        k_gain, k_weight = k_gain + low_gain, k_weight + low_weight
        low_solved = low_measured[low_axes["band"]] > 0
        low_facts = {"low_channels": int(np.any(low_solved, axis=1).sum()),
                     "low_inputs": int(np.any(low_solved, axis=0).sum())}
    labels = [""] * axes["num_elements"]
    for index, label in zip(axes["input_list"], axes["labels"]):
        labels[int(index)] = label

    with h5py.File(found["files"][-1], "r") as fh:
        last_key = gainfile.digital_gain_key(fh)
    changed = last_key != axes["digital_gain_key"]
    if changed:
        log.warning("%s: the digital gains changed within the window; the gains in kotekan's "
                    "frame are for the first set", name)
    # Of the band asked for: the channels of a failed block count as not solved
    whole = axes.get("whole_band", axes["band"])
    solved = measured_weight[whole] > 0
    filled = k_weight[whole] > 0
    gainfile.write(work / gainfile.NAME.format(name=name), gain=k_gain, weight=k_weight,
                   freq=axes["freq"], labels=labels, attrs={
                       "name": name, "acquisition": found["acquisition"],
                       "transit_time": float(found["transit"]), "source": source,
                       "digital_gain_key": axes["digital_gain_key"],
                       "digital_gain_changed_in_window": bool(changed),
                       "good_frac": float(solved.mean()),
                       "filled_frac": float(filled.mean()), "created": time.time()})
    return {"good_frac": float(solved.mean()), "filled_frac": float(filled.mean()),
            "n_calibrated": int(np.any(solved, axis=0).sum()),
            "n_elements": int(axes["num_elements"]),
            "n_channels": int(np.any(solved, axis=1).sum()),
            "digital_gain_key": axes["digital_gain_key"],
            "digital_gain_changed_in_window": bool(changed), **low_facts}


def publish(work: Path, product_dir: Path, name: str, record: dict) -> None:
    """Copy the night's products to ``<product_dir>/<name>``: built under
    ``.partial/`` and renamed, so a reader sees all of the night or none."""
    partial = product_dir / ".partial" / name
    if partial.exists():
        shutil.rmtree(partial)
    (partial / "logs").mkdir(parents=True)
    for pattern in PRODUCTS + (gainfile.NAME,):
        if pattern == RINGMAP and (record.get("ringmap") or {}).get("status") == "failed":
            continue
        shutil.copy2(work / pattern.format(name=name), partial)
    shutil.copy2(work / "inputmap.h5", partial / f"inputmap_{name}.h5")
    for path in sorted(work.glob("*.log")) + sorted(work.glob("*.yaml")):
        shutil.copy2(path, partial / "logs")
    low = work / LOW_DIR
    if (record.get("low_band") or {}).get("status") == "ok":
        (partial / LOW_DIR).mkdir()
        for pattern in LOW_PRODUCTS:
            shutil.copy2(low / pattern.format(name=name), partial / LOW_DIR)
    if low.is_dir():
        # Also of a low band that failed
        (partial / "logs" / LOW_DIR).mkdir()
        for path in sorted(low.glob("*.log")) + sorted(low.glob("*.yaml")):
            shutil.copy2(path, partial / "logs" / LOW_DIR)
    write_json_atomic(partial / NIGHT_NAME, record)
    final = product_dir / name
    if final.exists():
        shutil.rmtree(final)
    os.replace(partial, final)


def newest_transit(product_dir: Path) -> float:
    """The transit of the night ``state.json`` names (0 if there is none)."""
    try:
        return float(json.loads((product_dir / STATE_NAME).read_text())["transit_time"])
    except (OSError, ValueError, KeyError, TypeError):
        return 0.0


def run_low_band(work: Path, name: str, night: dict, first_file: str, ncfg: dict) -> dict:
    """Calibrate the low band (`stage_configs.low_band`): the blocks and the
    band run again for its channels, in ``low/`` of the work directory.
    Returns its axes.

    The decomposition is always the pipeline's: kotekan's has every row in
    it and does not converge there.  Runs after the band, whose input map
    names the night's good inputs.
    """

    with h5py.File(work / "inputmap.h5", "r") as fh:
        labels = [label.decode() for label in fh["index_map/input"]["correlator_input"]]
        good = [bool(flag) for flag in fh["good"][:]]
    low = stage_configs.low_band(labels, good)
    axes = band_channels(first_file, low["freq_range"])
    low_work = work / LOW_DIR
    low_work.mkdir(exist_ok=True)
    nband, size = int(axes["band"].size), int(ncfg["block_channels"])
    blocks = []
    for block, start in enumerate(range(0, nband, size)):
        (low_work / f"block_{block:04d}.yaml").write_text(stage_configs.block_config(
            night, block, start, min(start + size, nband), [],
            max_hour_angle=ncfg["max_hour_angle"], low=low))
        blocks.append(block)
    (low_work / "band.yaml").write_text(stage_configs.band_config(
        night, name, max_hour_angle=ncfg["max_hour_angle"], low=low))
    log.info("%s: low band, %d channels in %d blocks, %d inputs", name, nband, len(blocks),
             len(labels) - len(low["bad_inputs"]))

    failed = run_blocks(low_work, blocks, int(ncfg["workers"]))
    axes, record = without_blocks(axes, failed, size)
    axes["failed_blocks"] = record
    run_stage(low_work, "band", int(ncfg["workers"]))
    # FlagAmplitude ends the run without gains when too few channels are good
    missing = [p.format(name=name) for p in LOW_PRODUCTS
               if not (low_work / p.format(name=name)).exists()]
    if missing:
        raise RuntimeError(f"the low band's run did not make {missing[0]}")
    return axes


def run_night(cfg: dict, found: dict, name: str) -> dict:
    """Calibrate one night; returns its record."""
    ncfg = cfg["nightly"]
    work = Path(ncfg["work_dir"]) / name
    work.mkdir(parents=True, exist_ok=True)
    attempts_path(work).write_text(str(attempts(work) + 1))
    t0 = time.time()

    axes = band_channels(found["files"][0])
    nband, size = int(axes["band"].size), int(ncfg["block_channels"])
    night = {"acquisition": found["acquisition"], "night": f"{utc(found['transit']):%Y-%m-%d}",
             "source": cfg["source"], "source_window": cfg["source_window"],
             "data_root": cfg["data_root"]}

    decomposition, file_mask = "recompute", None
    if ncfg["decomposition"] == "file":
        file_mask, why_not = file_decomposition(found["files"])
        if file_mask is None:
            log.warning("%s: decomposing the visibilities again: %s", name, why_not)
        else:
            decomposition = "file"
    # Blocks of an earlier attempt that decomposed the other way are run again
    marker = work / "decomposition"
    if marker.exists() and marker.read_text() != decomposition:
        for path in work.glob("block_*.done"):
            path.unlink()
    marker.write_text(decomposition)

    blocks = []
    for block, start in enumerate(range(0, nband, size)):
        stop = min(start + size, nband)
        ring = [c - start for c in axes["ring"] if start <= c < stop]
        (work / f"block_{block:04d}.yaml").write_text(stage_configs.block_config(
            night, block, start, stop, ring, max_hour_angle=ncfg["max_hour_angle"],
            file_min_baseline=file_mask))
        blocks.append(block)
    (work / "band.yaml").write_text(stage_configs.band_config(
        night, name, max_hour_angle=ncfg["max_hour_angle"]))
    log.info("%s: %d files, %d channels in %d blocks", name, len(found["files"]), nband,
             len(blocks))

    failed = run_blocks(work, blocks, int(ncfg["workers"]))
    if not (work / "inputmap.h5").exists():
        raise RuntimeError("no inputmap.h5: block 0 did not write it")
    # The ring map's channels that were made, by their place in the joined band
    ring = [c - size * sum(b < c // size for b in failed) for c in axes["ring"]
            if (work / f"rm_{c // size:04d}.h5").exists()]
    (work / "ringmap.yaml").write_text(stage_configs.ringmap_config(name, ring))
    axes, failed_blocks = without_blocks(axes, failed, size)
    if failed:
        log.warning("%s: calibrated without %s", name, missing_text(failed_blocks))
    run_stage(work, "band", int(ncfg["workers"]))
    try:
        run_stage(work, "ringmap", int(ncfg["workers"]))
        ringmap = {"status": "ok"}
    except RuntimeError as exc:
        # The gains do not wait for the ring map
        log.warning("%s: no ring map: %s", name, exc)
        ringmap = {"status": "failed", "reason": str(exc)[:300]}

    low_axes, low_record = None, None
    if ncfg["low_band"]:
        t_low = time.time()
        try:
            low_axes = run_low_band(work, name, night, found["files"][0], ncfg)
            low_record = {"status": "ok", "channels": int(low_axes["band"].size),
                          "failed_blocks": low_axes.get("failed_blocks", []),
                          "seconds": time.time() - t_low}
        except (RuntimeError, ValueError) as exc:
            # The band's gains do not wait for the low band's
            log.warning("%s: no gains for the low band: %s", name, exc)
            low_record = {"status": "failed", "reason": str(exc)[:300]}
    facts = write_kotekan_gains(work, name, found, axes, cfg["source"], low_axes)

    record = {"name": name, "status": "ok", "acquisition": found["acquisition"],
              "night": night["night"], "source": cfg["source"],
              "transit_time": float(found["transit"]),
              "hours_before": found["before"], "hours_after": found["after"],
              "files": len(found["files"]), "channels": nband, "blocks": len(blocks),
              "failed_blocks": failed_blocks,
              "decomposition": decomposition, "ringmap": ringmap, "low_band": low_record,
              "seconds": time.time() - t0, "finished": time.time(), **facts}
    publish(work, Path(cfg["product_dir"]), name, record)
    shutil.rmtree(work)
    return record


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="nightly", description=__doc__.splitlines()[0])
    p.add_argument("-c", "--config", required=True, help="path to the YAML config")
    p.add_argument("--night", default=None,
                   help="UTC date of the transit to run (default: the newest complete night "
                        "without products)")
    p.add_argument("-v", "--verbose", action="count", default=0)
    args = p.parse_args(argv)
    setup_logging(args.verbose, log)

    try:
        cfg = load_config(args.config)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        log.error("bad config %s: %s", args.config, exc)
        return 1
    product_dir = Path(cfg["product_dir"])
    facts: dict = {"source": cfg["source"]}

    def done(code, status, reason):
        write_run(product_dir, code, status=status, reason=reason, **facts)
        return code

    with single_run(Path(cfg["nightly"]["work_dir"]) / "lock") as free:
        if not free:
            log.info("another run holds the lock; nothing to do")
            return 0
        try:
            if not os.path.isdir(cfg["data_root"]):
                raise Degraded(f"no data directory {cfg['data_root']}")
            product_dir.mkdir(parents=True, exist_ok=True)
            found, name = pick_night(cfg, time.time(), args.night)
            clean_work(cfg, time.time(), keep=name if found else None)
            if found is None:
                log.info("%s; nothing to do", name)
                return done(0, "skipped", name)
            facts.update(night=name, transit=float(found["transit"]), started=time.time())
            write_run(product_dir, 0, status="running", reason=f"calibrating {name}", **facts)
            record = run_night(cfg, found, name)
            # A night run late (--night, or after a failure) does not take
            # the place of a newer one
            if record["transit_time"] >= newest_transit(product_dir):
                write_json_atomic(product_dir / STATE_NAME, record)
            facts["seconds"] = record["seconds"]
            log.info("%s: done in %.0f s, %.1f %% of the band's gains solved", name,
                     record["seconds"], 100.0 * record["good_frac"])
            missing = missing_text(record.get("failed_blocks") or [])
            return done(0, "ok", f"calibrated {name}" + (f" without {missing}" if missing else ""))
        except (Degraded, OSError, ValueError, RuntimeError) as exc:
            code, reason = failure(exc, log)
            return done(code, None, reason)


if __name__ == "__main__":
    raise SystemExit(main())
