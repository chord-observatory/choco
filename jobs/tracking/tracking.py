"""The tracking beams: which target each beam follows, minute by minute.

Reads the targets the Beams page keeps (``targets.yaml`` in this job's
state directory) and gives every target whose window around transit is
open one of kotekan's tracking beams (``choco.tracking``, the rule the
page shares).  What it publishes are two updatable endpoints of the
X-engines, through choco: the list of beams (each one's pointing, as CIRS
coordinates of date, and whether it is on) and the list of their outputs
(whether a beam's power is sent to the receiver node, how many time bins
an output sample sums, and its truncation).  A beam is written while it
has a target, unless the target has ``write: false``.  kotekan has two
such lists, and the receiver node writes each to its own directory: a
beam on a target uses the first (``beams/tracking``), a beam with a fixed
pointing the second (``beams/fixed``), sent with the fixed pointings.

A fixed pointing holds a beam all the time, at an azimuth and elevation.
kotekan takes such a beam only from
the build that has them and stops on a list it refuses, so the job sends
them only with ``fixed_pointings: true`` in its config; without it they
are left off and the run is degraded.

A target keeps its beam for the whole window; a new window takes the
lowest free beam.  The job sends only when something changes: choco stores
what it is given and brings a node that was away up to it.  ``state.json``
holds the beams in force and what was sent, ``history.jsonl`` a line per
change (which target each beam followed, and when), ``run.json`` every
run.
"""
import argparse
import json
import logging
import sys
import time

import yaml

from choco import tracking
from choco.jobclient import (STATE_NAME, Degraded, failure, job_state_dir, push_updatable,
                             setup_logging, single_run, write_json_atomic, write_run)

log = logging.getLogger("tracking")

DEFAULTS = {
    "choco_url": "https://localhost:5000",
    "group": "cx",
    "beams_endpoint": "updatable_config/bb_tracking_beams",
    "outputs_endpoint": "updatable_config/bb_beam_outputs",
    "fixed_outputs_endpoint": "updatable_config/bb_fixed_outputs",
    "timeout_s": 10,
    "fixed_pointings": False,
}
HISTORY_NAME = "history.jsonl"

#: Where a beam with no target points; it is off, so nothing reads this.
IDLE = (0.0, 90.0)


def cirs_of_date(ra_deg: float, dec_deg: float, unix: float) -> list[float]:
    """An ICRS position as CIRS right ascension and declination at
    *unix*, in degrees: what kotekan's tracking beams take."""
    # astropy costs a second to import and is needed only when a window opens
    import astropy.units as u
    from astropy.coordinates import CIRS, SkyCoord
    from astropy.time import Time
    from astropy.utils import iers

    # Geocentric CIRS does not depend on UT1; never fetch a table for it
    iers.conf.auto_download = False
    iers.conf.auto_max_age = None
    cirs = SkyCoord(ra_deg * u.deg, dec_deg * u.deg, frame="icrs").transform_to(
        CIRS(obstime=Time(unix, format="unix")))
    return [round(float(cirs.ra.deg), 6), round(float(cirs.dec.deg), 6)]


def beams_now(targets: list[dict], held: dict, now: float,
              to_cirs=cirs_of_date) -> tuple[dict, list[str]]:
    """The beams in force at *now*: ``{name: {slot, icrs, cirs}}`` for
    every enabled target whose window is open, and the open targets no
    beam was left for.  *held* is the last run's map: a target
    in it keeps its beam, and its pointing unless its position was edited.
    """
    by_name = {t["name"]: t for t in targets if t["enabled"]}
    opened = sorted((n for n, t in by_name.items() if tracking.is_open(t, now)),
                    key=lambda n: (tracking.window(by_name[n], now)[0], n))
    slots, left = tracking.assign(
        {n: b.get("slot", -1) for n, b in held.items()}, opened)
    beams = {}
    for name, slot in slots.items():
        t = by_name[name]
        output = {"write": t["write"], "num_times_per_output": t["sum_bins"],
                  "truncation": t["truncation"]}
        if tracking.is_fixed(t):
            beams[name] = {"slot": slot, "fixed": list(tracking.az_el(t)), "output": output}
            continue
        icrs = [t["ra_deg"], t["dec_deg"]]
        old = held.get(name) or {}
        cirs = old["cirs"] if old.get("icrs") == icrs and "cirs" in old else to_cirs(*icrs, now)
        beams[name] = {"slot": slot, "icrs": icrs, "cirs": cirs, "output": output}
    return beams, left


def beams_block(beams: dict) -> dict:
    """The value of kotekan's tracking-beam endpoint: every beam, in
    order, a beam with no target off."""
    by_slot = {b["slot"]: b for b in beams.values()}
    rows = []
    for slot in range(tracking.NUM_BEAMS):
        if "fixed" in by_slot.get(slot, {}):
            az, el = by_slot[slot]["fixed"]
            rows.append({"id": slot, "az_deg": az, "el_deg": el, "active": True})
            continue
        ra, dec = by_slot[slot]["cirs"] if slot in by_slot else IDLE
        rows.append({"id": slot, "ra_cirs_deg": ra, "dec_cirs_deg": dec,
                     "active": slot in by_slot})
    return {"tracking_beams": rows}


#: The output of a beam with no target.
NOT_WRITTEN = {"write": False, "num_times_per_output": 1, "truncation": 0.0}


def outputs_block(beams: dict, fixed: bool = False) -> dict:
    """The value of one of kotekan's two beam-output endpoints: every
    beam, in order.  The first has the outputs of the beams on a target,
    the second (*fixed*) those of the beams with a fixed pointing; a beam
    is not written in the other."""
    by_slot = {b["slot"]: b["output"] for b in beams.values() if ("fixed" in b) == fixed}
    return {"beam_outputs": [by_slot.get(slot, NOT_WRITTEN)
                             for slot in range(tracking.NUM_BEAMS)]}


def load_config(path) -> dict:
    cfg = dict(DEFAULTS)
    if path:
        with open(path) as f:
            loaded = yaml.safe_load(f) or {}
        if not isinstance(loaded, dict):
            raise ValueError(f"{path}: top level must be a mapping")
        unknown = sorted(set(loaded) - set(DEFAULTS))
        if unknown:
            raise ValueError(f"{path}: unknown key {', '.join(unknown)}")
        cfg.update({k: v for k, v in loaded.items() if v is not None})
    for key in ("choco_url", "group", "beams_endpoint", "outputs_endpoint",
                "fixed_outputs_endpoint"):
        if not isinstance(cfg[key], str) or not cfg[key]:
            raise ValueError(f"{key} must be a non-empty string")
    if not isinstance(cfg["timeout_s"], (int, float)) or cfg["timeout_s"] <= 0:
        raise ValueError("timeout_s must be a positive number")
    if not isinstance(cfg["fixed_pointings"], bool):
        raise ValueError("fixed_pointings must be true or false")
    return cfg


def read_state(path) -> dict:
    try:
        state = json.loads(path.read_text())
    except (OSError, ValueError):
        return {}
    return state if isinstance(state, dict) and isinstance(state.get("beams"), dict) else {}


def run(cfg: dict, state_dir, now: float, dry_run: bool = False,
        to_cirs=cirs_of_date) -> tuple[int, dict]:
    """One run: ``(exit code, facts for run.json)``."""
    targets = tracking.read_targets(state_dir / tracking.TARGETS_NAME)
    state = read_state(state_dir / STATE_NAME)
    held = state.get("beams", {})
    withheld = []
    if not cfg["fixed_pointings"]:
        withheld = sorted(t["name"] for t in targets if t["enabled"] and tracking.is_fixed(t))
        targets = [t for t in targets if not tracking.is_fixed(t)]
    beams, left = beams_now(targets, held, now, to_cirs)
    block = beams_block(beams)
    outputs = outputs_block(beams)
    # Only a build that takes fixed pointings has the second list
    fixed_outputs = (outputs_block(beams, fixed=True) if cfg["fixed_pointings"]
                     else state.get("fixed_outputs"))
    by_slot = {str(b["slot"]): name for name, b in sorted(beams.items())}
    written = sorted(slot for slot, name in by_slot.items() if beams[name]["output"]["write"])
    facts = {"targets": len(targets), "enabled": sum(t["enabled"] for t in targets),
             "beams": by_slot, "written": written}
    new_block = block != state.get("block")
    new_outputs = outputs != state.get("outputs")
    new_fixed_outputs = fixed_outputs != state.get("fixed_outputs")

    for name in sorted(set(beams) - set(held)):
        b = beams[name]
        if "fixed" in b:
            log.warning("beam %d on %s (fixed, az %.4f el %.4f)", b["slot"], name, *b["fixed"])
        else:
            log.warning("beam %d on %s (CIRS %.5f %+.5f)", b["slot"], name, *b["cirs"])
    for name in sorted(set(held) - set(beams)):
        log.warning("beam %s off (%s)", held[name].get("slot"), name)

    if not dry_run:
        # A beam that is off gives zeros, which kotekan leaves out of a sum,
        # so the order of the two does not matter
        if new_block:
            push_updatable(cfg["choco_url"], cfg["group"], cfg["beams_endpoint"], block,
                           timeout=cfg["timeout_s"])
        if new_outputs:
            push_updatable(cfg["choco_url"], cfg["group"], cfg["outputs_endpoint"], outputs,
                           timeout=cfg["timeout_s"])
        if new_fixed_outputs:
            push_updatable(cfg["choco_url"], cfg["group"], cfg["fixed_outputs_endpoint"],
                           fixed_outputs, timeout=cfg["timeout_s"])
    if not dry_run and (new_block or new_outputs or new_fixed_outputs or beams != held):
        # After the pushes: a push that failed is sent again by the next run
        write_json_atomic(state_dir / STATE_NAME,
                          {"time": now, "beams": beams, "written": written, "block": block,
                           "outputs": outputs, "fixed_outputs": fixed_outputs})
        if new_block or new_outputs or new_fixed_outputs:
            with open(state_dir / HISTORY_NAME, "a") as f:
                f.write(json.dumps({"time": now, "beams": by_slot, "written": written,
                                    "outputs": {slot: beams[name]["output"]
                                                for slot, name in by_slot.items()}}) + "\n")
    if withheld:
        raise Degraded(f"fixed pointings are not sent (fixed_pointings is off in the job's "
                       f"config): {', '.join(withheld)}")
    if left:
        # Only a list edited past the page's check gets here
        raise Degraded(f"no beam left for {', '.join(left)}: more than "
                       f"{tracking.NUM_BEAMS} windows are open together")
    return 0, facts


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", default=None, help="tracking.yaml")
    parser.add_argument("--state-dir", default=None,
                        help="targets.yaml, state.json, history.jsonl and run.json (default: "
                             "systemd's $STATE_DIRECTORY, else /var/lib/choco/tracking)")
    parser.add_argument("-n", "--dry-run", action="store_true",
                        help="work the beams out and log them; send and write nothing")
    parser.add_argument("-v", "--verbose", action="count", default=0)
    args = parser.parse_args(argv)
    setup_logging(args.verbose, log)
    state_dir = job_state_dir("tracking", args.state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)

    try:
        cfg = load_config(args.config)
    except (OSError, ValueError, yaml.YAMLError) as e:
        log.error("bad config %s: %s", args.config, e)
        write_run(state_dir, 1, reason=f"bad config: {e}")
        return 1

    with single_run(state_dir / "tracking.lock") as acquired:
        if not acquired:
            log.warning("another run holds the lock; nothing done")
            return 0
        try:
            rc, facts = run(cfg, state_dir, time.time(), dry_run=args.dry_run)
        except (Degraded, OSError, ValueError) as e:
            rc, reason = failure(e, log)
            facts = {"reason": reason}
        if not args.dry_run:
            write_run(state_dir, rc, **facts)
    return rc


if __name__ == "__main__":
    sys.exit(main())
