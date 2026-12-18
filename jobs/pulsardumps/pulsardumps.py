"""Dumps of a tracking beam's voltages while its target is in its window.

For each target of this job's config that has a tracking beam now (the
tracking job's ``state.json``) and is inside its window (``targets.yaml``,
``choco.tracking``), every run asks choco for ``dumps_per_run`` dumps of
that beam: ``window_ms`` of voltages each, dedispersed at the target's
``dm``, the newest ``newest_s`` before now and the others ``spacing_s``
apart before it.  All of them are in the ring that kotekan reads a beam
dump from, which holds 20 s; kotekan waits for the low frequencies, which
come later.

The start times are not timed to the pulses.  A dump is whole frames of
5.24 ms, more than three rotations of a millisecond pulsar.

choco's route (``POST /api/trigger/scheduled``) checks each request as it
checks an outside telescope's trigger, sends it to the X-engines and keeps
the count: ``baseband_trigger.max_scheduled_dumps`` of a target in 12 h,
apart from the dumps a telescope asks for.  At the limit the job stops
for that target; that is the usual end of a night and not an error.  The
dump receiver writes the dumps under ``scheduled/YYYY/MM/DD/event_<id>``.
The id is the start time in ms and the beam: ``ms * 100 + beam``.

``state.json`` holds, for each target, the dumps of its window in force;
``run.json`` every run.
"""
import json
import logging
import sys
import time
import urllib.error
from pathlib import Path

import yaml

from choco import tracking
from choco.jobclient import (STATE_NAME, Degraded, post_json, refuse_unknown, run_job,
                             write_json_atomic)

log = logging.getLogger("pulsardumps")

DEFAULTS = {
    "choco_url": "https://localhost:5000",
    "timeout_s": 10,
    "dumps_per_run": 5,
    "spacing_s": 3.0,
    "newest_s": 1.0,
    "targets": {},
}
ROUTE = "/api/trigger/scheduled"
#: The oldest start a run may ask for: kotekan's ring of beams holds 20 s,
#: and the highest frequency of a dump is up to 2 s before its start.
MAX_AGE_S = 15.0
MAX_WINDOW_MS = 1000.0
MAX_DM = 10000.0


def load_config(path) -> dict:
    cfg = dict(DEFAULTS)
    if path:
        with open(path) as f:
            loaded = yaml.safe_load(f) or {}
        if not isinstance(loaded, dict):
            raise ValueError(f"{path}: top level must be a mapping")
        refuse_unknown(loaded, DEFAULTS, path)
        cfg.update({k: v for k, v in loaded.items() if v is not None})
    if not isinstance(cfg["choco_url"], str) or not cfg["choco_url"]:
        raise ValueError("choco_url must be a non-empty string")

    def number(value, low, high):
        return (isinstance(value, (int, float)) and not isinstance(value, bool)
                and low <= value <= high)
    if not number(cfg["timeout_s"], 0.1, 60):
        raise ValueError("timeout_s must be a number from 0.1 to 60")
    if not isinstance(cfg["dumps_per_run"], int) or not 1 <= cfg["dumps_per_run"] <= 20:
        raise ValueError("dumps_per_run must be an integer from 1 to 20")
    if not number(cfg["spacing_s"], 0.1, MAX_AGE_S) or not number(cfg["newest_s"], 0, MAX_AGE_S):
        raise ValueError(f"spacing_s must be from 0.1 to {MAX_AGE_S:g} and newest_s from 0")
    oldest = cfg["newest_s"] + (cfg["dumps_per_run"] - 1) * cfg["spacing_s"]
    if oldest > MAX_AGE_S:
        raise ValueError(f"the oldest dump of a run starts {oldest:g} s before it, more than "
                         f"{MAX_AGE_S:g} s: kotekan's ring holds 20 s")
    if not isinstance(cfg["targets"], dict):
        raise ValueError("targets must be a mapping of target name to window_ms and dm")
    for name, spec in cfg["targets"].items():
        if not isinstance(name, str) or not tracking.NAME_RE.fullmatch(name):
            raise ValueError(f"targets: {name!r} is not a target name")
        if not isinstance(spec, dict) or set(spec) != {"window_ms", "dm"}:
            raise ValueError(f"targets.{name} must have window_ms and dm, and no other key")
        if not number(spec["window_ms"], 0.01, MAX_WINDOW_MS):
            raise ValueError(f"targets.{name}.window_ms must be from 0.01 to {MAX_WINDOW_MS:g}")
        if not number(spec["dm"], 0, MAX_DM):
            raise ValueError(f"targets.{name}.dm must be from 0 to {MAX_DM:g}")
    return cfg


def read_json(path) -> dict:
    try:
        obj = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}
    return obj if isinstance(obj, dict) else {}


def starts(cfg: dict, window: tuple[float, float], duration_s: float, now: float) -> list[float]:
    """The start times of a run's dumps, oldest first, in whole ms: those
    whose span is inside the target's *window*."""
    out = []
    for k in reversed(range(cfg["dumps_per_run"])):
        start = round(now - cfg["newest_s"] - k * cfg["spacing_s"], 3)
        if window[0] <= start and start + duration_s <= window[1]:
            out.append(start)
    return out


def request(start: float, slot: int, spec: dict) -> dict:
    """kotekan's ``/baseband`` body for one dump of beam *slot*."""
    ms = round(start * 1000)
    return {"event_id": ms * 100 + slot,
            "start_unix_seconds": ms // 1000, "start_unix_nano": ms % 1000 * 1_000_000,
            "duration_nano": round(spec["window_ms"] * 1e6), "dm": float(spec["dm"]),
            "dm_error": 0.0, "file_path": "scheduled", "beamformed": True, "beams": [slot]}


def send(cfg: dict, body: dict) -> tuple[str, dict]:
    """Ask choco for one dump: ``("sent", reply)``, or choco's word for
    why not (``beam_limit``, ``too_soon``, ``daily_limit``, ``duplicate``,
    ``refused``) with its reply."""
    try:
        return "sent", post_json(cfg["choco_url"], ROUTE, body, timeout=cfg["timeout_s"]) or {}
    except urllib.error.HTTPError as e:
        try:
            reply = json.loads(e.read())
        except (OSError, ValueError):
            reply = {}
        if not isinstance(reply, dict):
            reply = {}
        if e.code == 404:
            raise Degraded("choco has no baseband_trigger block: it sends no dumps") from None
        if e.code == 409:
            return "duplicate", reply
        if e.code == 429:
            return str(reply.get("reason") or "too_soon"), reply
        if e.code == 400:
            return "refused", reply
        raise


def run(cfg: dict, state_dir, now: float, dry_run: bool = False) -> tuple[int, dict]:
    """One run: ``(exit code, facts for run.json)``."""
    state_dir = Path(state_dir)
    tracking_dir = state_dir.parent / "tracking"
    by_name = {t["name"]: t for t in tracking.read_targets(tracking_dir / tracking.TARGETS_NAME)}
    held = read_json(tracking_dir / STATE_NAME).get("beams")
    held = held if isinstance(held, dict) else {}
    state = read_json(state_dir / STATE_NAME).get("targets")
    state = state if isinstance(state, dict) else {}
    sent, at_limit, problems = {}, [], []
    stop = None
    for name, spec in sorted(cfg["targets"].items()):
        target, beam = by_name.get(name), held.get(name)
        if target is None or not isinstance(beam, dict) or not isinstance(beam.get("slot"), int) \
                or tracking.is_fixed(target):
            continue
        window = tracking.window(target, now - MAX_AGE_S)
        entry = state.get(name) if isinstance(state.get(name), dict) else {}
        if entry.get("window_start") != round(window[0]):
            entry = {"window_start": round(window[0]), "sent": 0}
        for start in starts(cfg, window, spec["window_ms"] * 1e-3, now):
            body = request(start, beam["slot"], spec)
            if dry_run:
                log.warning("would ask for %s: beam %d, %s", name, beam["slot"], body)
                continue
            if stop:
                break
            result, reply = send(cfg, body)
            if result == "sent":
                sent[name] = sent.get(name, 0) + 1
                entry.update(sent=entry["sent"] + 1, last_event=body["event_id"], last=start)
                if not reply.get("accepted"):
                    problems.append(f"no node took dump {body['event_id']} of {name}")
            elif result == "beam_limit":
                at_limit.append(name)
                break
            elif result in ("too_soon", "daily_limit"):
                stop = f"choco sends no more dumps now ({result}): {reply.get('error')}"
            elif result == "refused":
                problems.append(f"{name}: {reply.get('error')}")
                break
        if entry["sent"]:
            state[name] = entry
    facts = {"sent": sent, "at_limit": at_limit}
    if sent and not dry_run:
        write_json_atomic(state_dir / STATE_NAME, {"time": now, "targets": state})
    for name, n in sent.items():
        log.warning("%d dump(s) of %s", n, name)
    if stop:
        problems.append(stop)
    if problems:
        raise Degraded("; ".join(dict.fromkeys(problems)))
    return 0, facts


def main(argv=None) -> int:
    return run_job("pulsardumps", load_config,
                   lambda cfg, state_dir, dry_run: run(cfg, state_dir, time.time(), dry_run=dry_run),
                   log, argv, description=__doc__.splitlines()[0],
                   state_help="state.json and run.json; the tracking job's directory is beside it",
                   dry_help="work the dumps out and log them; send and write nothing")


if __name__ == "__main__":
    sys.exit(main())
