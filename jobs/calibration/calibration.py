#!/usr/bin/env python3
"""Relay the nightly calibration's gains to kotekan, through choco.

The calibration host runs the pipeline (nightly.py) and leaves each night's
products in ``product_dir``.  This job, on the choco host, takes the newest
night's gains in kotekan's frame, checks that they still hold for what
kotekan is recording now, and POSTs them to choco, which relays them to
every node of the group (``updatable_config/gains``; kotekan records them and
applies them to its beams).  It keeps a copy of the gains and the pipeline's
run record in its state directory, where choco's page reads them.

Gains are sent once.  They are not sent when:

- the F-engine was started again after the transit (a start moves the
  delays; a restart of kotekan does not, so gains from the acquisition
  before one are sent).  Files that do not record the F-engine's start
  (``frame0_unix_ns``) are held to the acquisition of the transit;
- the F-engine's digital gains changed since the transit (the gains are
  relative to them);
- their axes are not those of the files kotekan writes now, a value is not
  finite, or too little of the band has a solution.

Gains that were sent are withdrawn when the F-engine is started again or
gets other digital gains: the job sends ``gain: {}``, with which kotekan has
gain 1 for every input, as before its first gains.  No calibration is better
than a wrong one (user, 2026-12-17).  The beams that kotekan forms are then
blank: their scale is for calibrated voltages, and without gains they round
to 0.  They come back with the next night's gains.

    calibration.py -c /etc/choco/calibration.yaml [-n]
"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import os
import shutil
import sys
import time
from pathlib import Path

import h5py
import numpy as np
import yaml

from choco import n2file
from choco.acqtree import file_time, list_acquisitions, source_files
from choco.jobclient import (CALIBRATION_ARCHIVE_GLOB, RUN_NAME, STATE_NAME, Degraded,
                             atomic_output, failure, job_state_dir, push_updatable, refuse_unknown,
                             setup_logging, write_json_atomic, write_run)

sys.path.insert(0, str(Path(__file__).resolve().parent))

import gainfile  # noqa: E402

log = logging.getLogger("calibration")

DEFAULTS = {
    "source": "TAU_A",
    "data_root": "/mnt/cs00/data/kotekan_vis_files/subset",
    "product_dir": "/mnt/cs00/data/kotekan_vis_files/calibration",
    "relay": {
        # Gains with a smaller solved fraction of the calibrated band are not sent
        "min_good_frac": 0.2,
        # Copies of the gains kept in the state directory
        "keep_archives": 14,
    },
    "choco": {
        "url": None,               # unset -> nothing is sent
        "group": None,
        "endpoint": "updatable_config/gains",
        "sync_delay": 5.0,         # start_time = now + sync_delay
        "transition_interval": 0.0,
    },
}

#: Every top-level key of calibration.yaml: this job's and nightly.py's,
#: which reads the same file.
CONFIG_KEYS = (*DEFAULTS, "source_window", "min_window", "nightly")


def load_config(path) -> dict:
    raw = yaml.safe_load(Path(path).read_text()) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: not a mapping")
    refuse_unknown(raw, CONFIG_KEYS, path)
    cfg = {**DEFAULTS, **raw}
    for section in ("relay", "choco"):
        cfg[section] = {**DEFAULTS[section], **(raw.get(section) or {})}
        refuse_unknown(cfg[section], DEFAULTS[section], f"{path}: {section}")
    if cfg["choco"]["url"] and not cfg["choco"]["group"]:
        raise ValueError("config needs 'choco.group' when choco.url is set")
    return cfg


def read_json(path: Path) -> dict | None:
    try:
        obj = json.loads(path.read_text())
    except FileNotFoundError:
        return None
    except ValueError as exc:
        raise Degraded(f"{path}: {exc}") from exc
    return obj if isinstance(obj, dict) else None


def running_acquisition(data_root: str) -> tuple[str, str]:
    """The newest acquisition and its newest finished file."""
    for acq in list_acquisitions(data_root, newest_first=True):
        files = source_files(os.path.join(data_root, acq))
        if files:
            return acq, files[-1]
    raise Degraded(f"no N² file under {data_root}")


def fengine_start(path: str) -> int | None:
    """The time of the F-engine's sample 0 (``frame0_unix_ns``) in an N²
    file, which every start of the F-engine sets anew; None if the file
    does not record it."""
    with h5py.File(path, "r") as fh:
        value = fh.attrs.get("frame0_unix_ns")
    return None if value is None else int(value)


def transit_file(data_root: str, acquisition: str, transit_time: float) -> str | None:
    """The file of *acquisition* that holds the transit: its last one that
    starts before it."""
    files = source_files(os.path.join(data_root, acquisition))
    before = [f for f in files if (file_time(f) or 0.0) <= transit_time]
    return before[-1] if before else (files[0] if files else None)


def delays_moved(gains: dict, data_root: str, acquisition: str, newest_file: str) -> str | None:
    """Why the delays may have moved since the gains' transit, or None.  A
    start of the F-engine moves them.  A restart of kotekan does not, though
    it starts a new acquisition (measured 2026-12-04)."""
    then_file = transit_file(data_root, gains["acquisition"], float(gains["transit_time"]))
    then = fengine_start(then_file) if then_file else None
    now = fengine_start(newest_file)
    if then is None or now is None:
        # The files do not say when the F-engine started: only the acquisition
        # of the transit is known to have its delays
        if gains["acquisition"] != acquisition:
            return f"the gains are for {gains['acquisition']}, kotekan records {acquisition}"
        return None
    if then != now:
        return "the F-engine was started again after the transit"
    return None


def check(gains: dict, data_root: str, acquisition: str, newest_file: str,
          min_good_frac: float) -> str | None:
    """Why *gains* must not be sent to the kotekan that writes
    *newest_file*, or None.  Raises ``ValueError`` for gains that are wrong
    in themselves."""
    gain = gains["gain"]
    if not np.isfinite(gain).all():
        raise ValueError("the gains have values that are not finite")
    why = delays_moved(gains, data_root, acquisition, newest_file)
    if why is not None:
        return why
    with h5py.File(newest_file, "r") as fh:
        centre, _ = n2file.freq_axis(fh)
        labels = [label.decode() for label in fh["index_map/label"][()]]
        key = gainfile.digital_gain_key(fh)
    if gain.shape != (centre.size, len(labels)):
        raise ValueError(f"the gains are {gain.shape}, the files {(centre.size, len(labels))} "
                         "(channels, elements)")
    if not np.array_equal(gains["freq"]["centre"], centre) or gains["labels"] != labels:
        raise ValueError("the gains' channels or elements are not the files'")
    if key != gains["digital_gain_key"]:
        return "the digital gains changed since the transit"
    if gains["good_frac"] < min_good_frac:
        return (f"{100 * gains['good_frac']:.0f} % of the band has a solution, "
                f"less than {100 * min_good_frac:.0f} %")
    return None


def encode_array(arr) -> dict:
    arr = np.ascontiguousarray(arr)
    return {"shape": list(arr.shape), "dtype": str(arr.dtype), "encoding": "base64",
            "data": base64.b64encode(arr.tobytes()).decode("ascii")}


def build_payload(gains: dict, choco_cfg: dict, now: float) -> dict:
    freq = gains["freq"]
    return {
        "update_id": f"calibration_{gains['name']}",
        "start_time": now + float(choco_cfg["sync_delay"]),
        "transition_interval": float(choco_cfg["transition_interval"]),
        # kotekan's bufferGains picks its own channels out of `gain` by these
        "freq_id": n2file.freq_ids(freq["centre"], freq["width"]).tolist(),
        "gain": encode_array(gains["gain"].astype(np.complex64)),
        "weight": encode_array(gains["weight"].astype(np.float32)),
    }


def held_gains(state: dict, data_root: str) -> dict | None:
    """The gains kotekan has from this job: ``update_id``, ``name``,
    ``fengine_start`` and ``digital_gain_key`` (None: not known)."""
    if "in_force" in state or not state.get("sent"):
        return state.get("in_force")
    # A state from before 2026-12-17, which has only the night
    held = {"update_id": state.get("update_id"), "name": state["name"],
            "fengine_start": None, "digital_gain_key": None}
    path = transit_file(data_root, state["acquisition"], float(state["transit_time"]))
    if path:
        held["fengine_start"] = fengine_start(path)
    try:
        held["digital_gain_key"] = gainfile.read(state["archive"])["digital_gain_key"]
    except (OSError, KeyError):
        pass
    return held


def expired(held: dict, newest_file: str) -> str | None:
    """Why the gains kotekan has no longer hold for what it records in
    *newest_file*, or None.  Only a difference that is known counts."""
    start = fengine_start(newest_file)
    if None not in (start, held["fengine_start"]) and start != held["fengine_start"]:
        return "the F-engine was started again"
    with h5py.File(newest_file, "r") as fh:
        key = gainfile.digital_gain_key(fh)
    if key and held["digital_gain_key"] and key != held["digital_gain_key"]:
        return "the digital gains changed"
    return None


def no_gains(choco_cfg: dict, now: float) -> dict:
    """The update that takes the gains out of kotekan."""
    return {"update_id": f"no_calibration_{int(now)}",
            "start_time": now + float(choco_cfg["sync_delay"]),
            "transition_interval": float(choco_cfg["transition_interval"]),
            "freq_id": [], "gain": {}, "weight": {}}


def archive(source: Path, state_dir: Path, keep: int) -> Path:
    """Copy the night's gains to the state directory, where choco's page
    reads the newest; keep the last *keep*."""
    dest = state_dir / source.name
    if not dest.exists() or dest.stat().st_size != source.stat().st_size:
        with atomic_output(dest, suffix=".h5") as tmp:
            shutil.copyfile(source, tmp)
    for old in sorted(state_dir.glob(CALIBRATION_ARCHIVE_GLOB))[:-keep]:
        old.unlink()
    return dest


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="calibration", description=__doc__.splitlines()[0])
    p.add_argument("-c", "--config", required=True, help="path to the YAML config")
    p.add_argument("-n", "--dry-run", action="store_true", help="check, but send nothing")
    p.add_argument("--state-dir", default=None,
                   help="where the copies and state.json live (default: systemd's "
                        "$STATE_DIRECTORY, else /var/lib/choco/calibration)")
    p.add_argument("-v", "--verbose", action="count", default=0)
    args = p.parse_args(argv)
    state_dir = job_state_dir("calibration", args.state_dir)
    setup_logging(args.verbose, log)

    try:
        cfg = load_config(args.config)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        log.error("bad config %s: %s", args.config, exc)
        return 1

    facts: dict = {"source": cfg["source"], "dry_run": bool(args.dry_run),
                   "archive_only": not cfg["choco"]["url"]}

    def done(code, status, reason):
        write_run(state_dir, code, status=status, reason=reason, **facts)
        return code

    try:
        product_dir = Path(cfg["product_dir"])
        if not product_dir.is_dir():
            raise Degraded(f"no product directory {product_dir}")
        # The pipeline's own run record, for the page
        facts["nightly"] = read_json(product_dir / RUN_NAME)

        state = read_json(state_dir / STATE_NAME) or {}
        held = held_gains(state, cfg["data_root"])
        if held and cfg["choco"]["url"] and not args.dry_run:
            why = expired(held, running_acquisition(cfg["data_root"])[1])
            if why is not None:
                payload = no_gains(cfg["choco"], time.time())
                push_updatable(cfg["choco"]["url"], cfg["choco"]["group"],
                               cfg["choco"]["endpoint"], payload, timeout=60.0)
                log.warning("withdrew %s: %s", held["update_id"], why)
                state.update(sent=False, in_force=None, update_id=payload["update_id"],
                             withdrawn={"name": held["name"], "time": time.time(), "why": why})
                write_json_atomic(state_dir / STATE_NAME, state)
                return done(0, "ok", f"withdrew {held['update_id']}: {why}")

        night = read_json(product_dir / STATE_NAME)
        if night is None:
            return done(0, "skipped", "no night calibrated yet")
        name = night["name"]
        facts.update(night=name, transit=night.get("transit_time"))

        if state.get("name") == name and state.get("sent"):
            return done(0, "skipped", f"{name} already sent")

        source = product_dir / name / gainfile.NAME.format(name=name)
        state_dir.mkdir(parents=True, exist_ok=True)
        copy = archive(source, state_dir, int(cfg["relay"]["keep_archives"]))
        gains = gainfile.read(copy)
        record = {"updated": time.time(), "name": name, "source": gains["source"],
                  "transit_time": float(gains["transit_time"]),
                  "acquisition": gains["acquisition"], "good_frac": float(gains["good_frac"]),
                  # None for a file from before 2026-12-04, which has measured gains only
                  "filled_frac": (float(gains["filled_frac"]) if "filled_frac" in gains
                                  else None),
                  "n_calibrated": night.get("n_calibrated"),
                  "n_elements": night.get("n_elements"), "archive": str(copy), "sent": False,
                  "in_force": held, "withdrawn": state.get("withdrawn")}

        acquisition, newest = running_acquisition(cfg["data_root"])
        why = check(gains, cfg["data_root"], acquisition, newest,
                    float(cfg["relay"]["min_good_frac"]))
        if why is None and args.dry_run:
            why = "dry run"
        if why is None and not cfg["choco"]["url"]:
            why = "no choco url"
        if why is not None:
            log.info("%s not sent: %s", name, why)
            # state.json changes with what the job publishes, not every run
            if state.get("name") != name:
                write_json_atomic(state_dir / STATE_NAME, record)
            return done(0, "ok", f"not sent: {why}")

        payload = build_payload(gains, cfg["choco"], time.time())
        # choco relays the gains to every kotekan node in the group
        push_updatable(cfg["choco"]["url"], cfg["choco"]["group"], cfg["choco"]["endpoint"],
                       payload, timeout=60.0)
        log.info("sent %s to choco group %s", payload["update_id"], cfg["choco"]["group"])
        write_json_atomic(state_dir / STATE_NAME,
                          {**record, "sent": True, "update_id": payload["update_id"],
                           "withdrawn": None, "in_force": {
                               "update_id": payload["update_id"], "name": name,
                               "fengine_start": fengine_start(newest),
                               "digital_gain_key": gains["digital_gain_key"]}})
        return done(0, "ok", f"sent {payload['update_id']} to group {cfg['choco']['group']}")

    except (Degraded, OSError, ValueError, KeyError) as exc:
        code, reason = failure(exc, log)
        return done(code, None, reason)


if __name__ == "__main__":
    raise SystemExit(main())
