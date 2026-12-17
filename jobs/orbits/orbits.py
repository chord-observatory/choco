#!/usr/bin/env python3
"""Satellite orbit elements into the orbit archive.

Fetches each configured source's current element sets (CCSDS OMM as CSV)
and keeps every fetch as one gzipped file in the archive
(``orbit_archive``): the sources publish only what is current, so a set
that is not fetched is gone.  Nothing is pushed to choco or kotekan.

The sources limit their clients, CelesTrak by address: a repeat download
of data that has not changed is answered 403, and an address that
collects errors is blocked for the whole site.  So a source is asked at
most once per ``min_interval_h``, whether the last attempt worked or not,
never twice in a run, and a redirect counts as an error instead of being
followed.  A source that fails leaves the run degraded; the next timer
tick is the retry.

A reply is untrusted input.  It is bounded in size, must parse as a table
of element sets with at least ``min_objects`` rows, and only then is it
written; a zip must hold exactly one member.  A reply identical to the
source's last file is not written again.

With ``keep_days`` set, each run also removes the files fetched longer
ago than that (``expire``).
"""
import argparse
import gzip
import hashlib
import http.client
import io
import json
import logging
import sys
import time
import urllib.error
import urllib.request
import zipfile
import zlib
from pathlib import Path

import yaml

from choco.jobclient import (STATE_NAME, Degraded, atomic_output, failure, job_state_dir,
                             refuse_unknown, setup_logging, single_run, write_json_atomic,
                             write_run)

sys.path.insert(0, str(Path(__file__).parent))
import orbit_archive  # noqa: E402

log = logging.getLogger("orbits")

DEFAULTS = {
    "timeout_s": 120,
    "max_bytes": 64 * 1024 * 1024,
    "min_interval_h": 7,
    "min_objects": 1000,
}
REQUIRED_KEYS = ("orbits_dir", "sources")
SOURCE_KEYS = ("url", "min_interval_h", "min_objects")
USER_AGENT = "choco-orbits/1"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect is an error: CelesTrak counts one against the address, and
    a moved URL is a config change for a person to make."""

    def redirect_request(self, *args, **kwargs):
        return None


def fetch(url: str, timeout_s: float, max_bytes: int) -> bytes:
    """The reply's body, at most *max_bytes* after decompression.

    ``OSError`` when the source cannot be reached or answers with an error
    (``urllib.error.HTTPError`` is one); ``ValueError`` when the body is
    too long.
    """
    opener = urllib.request.build_opener(_NoRedirect)
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT,
                                               "Accept-Encoding": "gzip"})
    with opener.open(req, timeout=timeout_s) as resp:
        raw = resp.read(max_bytes + 1)
        gzipped = resp.headers.get("Content-Encoding", "").lower() == "gzip"
    if gzipped:
        inflater = zlib.decompressobj(16 + zlib.MAX_WBITS)
        raw = inflater.decompress(raw, max_bytes + 1)
    if len(raw) > max_bytes:
        raise ValueError(f"reply longer than {max_bytes} bytes")
    return raw


def table_bytes(body: bytes, max_bytes: int) -> bytes:
    """The CSV text of a reply: the body itself, or the one member of a zip."""
    if not body.startswith(b"PK"):
        return body
    try:
        with zipfile.ZipFile(io.BytesIO(body)) as archive:
            members = archive.infolist()
            if len(members) != 1:
                raise ValueError(f"zip holds {len(members)} members, not 1")
            if members[0].file_size > max_bytes:
                raise ValueError(f"zip member longer than {max_bytes} bytes")
            return archive.read(members[0])
    except zipfile.BadZipFile as e:
        raise ValueError(f"bad zip: {e}") from None


def http_reason(exc: urllib.error.HTTPError) -> str:
    """One printable line for an HTTP error: the status and the head of the
    body, where CelesTrak says why it refused."""
    try:
        head = exc.read(300).decode("ascii", "replace")
    except OSError:
        head = ""
    head = " ".join("".join(c if c.isprintable() else " " for c in head).split())
    return f"HTTP {exc.code}" + (f": {head[:200]}" if head else "")


def load_config(path) -> dict:
    cfg = dict(DEFAULTS)
    if path:
        with open(path) as f:
            loaded = yaml.safe_load(f) or {}
        if not isinstance(loaded, dict):
            raise ValueError(f"{path}: top level must be a mapping")
        refuse_unknown(loaded, (*DEFAULTS, *REQUIRED_KEYS, "keep_days"), path)
        cfg.update({k: v for k, v in loaded.items() if v is not None})
    missing = [k for k in REQUIRED_KEYS if not cfg.get(k)]
    if missing:
        raise ValueError(f"missing config key(s): {', '.join(missing)}")
    for key in ("timeout_s", "max_bytes", "min_interval_h", "min_objects"):
        if not isinstance(cfg[key], (int, float)) or cfg[key] <= 0:
            raise ValueError(f"{key} must be a positive number")
    keep = cfg.get("keep_days")
    if keep is not None and (isinstance(keep, bool) or not isinstance(keep, (int, float))
                             or keep < 1):
        raise ValueError("keep_days must be a number of days, 1 or more (absent: keep everything)")
    if not isinstance(cfg["sources"], dict):
        raise ValueError("sources must be a mapping of name to source")
    sources = {}
    for name, src in cfg["sources"].items():
        if not isinstance(name, str) or not orbit_archive.SOURCE_RE.match(name):
            raise ValueError(f"source name {name!r}: lower-case letters, digits and '-'")
        if not isinstance(src, dict) or set(src) - set(SOURCE_KEYS):
            raise ValueError(f"source {name}: a mapping with keys {', '.join(SOURCE_KEYS)}")
        if not isinstance(src.get("url"), str) or not src["url"].startswith("https://"):
            raise ValueError(f"source {name}: url must be an https:// address")
        merged = {k: src.get(k, cfg.get(k)) for k in SOURCE_KEYS}
        for key in ("min_interval_h", "min_objects"):
            if not isinstance(merged[key], (int, float)) or merged[key] <= 0:
                raise ValueError(f"source {name}: {key} must be a positive number")
        sources[name] = merged
    cfg["sources"] = sources
    return cfg


def read_state(state_dir) -> dict:
    try:
        with open(Path(state_dir) / STATE_NAME) as f:
            state = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        # Without the last attempt times the sources could be asked too
        # soon: refuse to guess.
        raise Degraded(f"cannot read {STATE_NAME}: {e}") from None
    return state if isinstance(state, dict) else {}


def fetch_source(name: str, src: dict, cfg: dict, held: dict, now: float) -> dict:
    """Ask one source and archive its reply.  Returns the source's new state
    entry; ``error`` in it says the attempt failed.  ``OSError`` when a good
    reply cannot be written to the archive."""
    entry = {**held, "last_attempt": now}
    entry.pop("error", None)
    try:
        body = fetch(src["url"], cfg["timeout_s"], cfg["max_bytes"])
        table = table_bytes(body, cfg["max_bytes"])
        rows = orbit_archive.parse_csv(table)
        if len(rows) < src["min_objects"]:
            raise ValueError(f"{len(rows)} rows, fewer than min_objects {src['min_objects']}")
    except urllib.error.HTTPError as e:
        entry["error"] = http_reason(e)
        return entry
    except (OSError, ValueError, http.client.HTTPException, zlib.error) as e:
        entry["error"] = f"{type(e).__name__}: {e}"
        return entry
    digest = hashlib.sha256(table).hexdigest()
    entry.update(last_ok=now, objects=len(rows))
    if digest == held.get("sha256"):
        entry["unchanged"] = True
        return entry
    entry.pop("unchanged", None)
    path = orbit_archive.fetch_path(cfg["orbits_dir"], name, now)
    with atomic_output(path) as tmp:
        with open(tmp, "wb") as raw, gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as gz:
            gz.write(table)
    entry.update(sha256=digest, file=str(path), bytes=len(table))
    return entry


def expire(cfg: dict, now: float, dry_run: bool = False) -> tuple[int, list[str]]:
    """Remove the configured sources' files fetched more than ``keep_days``
    ago.  ``(files removed, failures)``; a dry run counts and removes nothing.

    Only what ``orbit_archive.fetches`` lists is touched: files with a
    fetch's name, in a source's year directories.  A source's newest file
    stays whatever its age, so a source that stopped answering keeps its
    last word.  A year directory left empty is removed.
    """
    if cfg.get("keep_days") is None:
        return 0, []
    before = now - cfg["keep_days"] * 86400
    removed, failures = 0, []
    for name in cfg["sources"]:
        for when, path in orbit_archive.fetches(cfg["orbits_dir"], name)[:-1]:
            if when >= before:
                break
            if dry_run:
                removed += 1
                continue
            try:
                path.unlink()
                removed += 1
            except OSError as e:
                failures.append(f"{name}: {path.name} not removed: {e}")
                break
            try:
                path.parent.rmdir()
            except OSError:
                pass  # not empty
    return removed, failures


def run(cfg: dict, state_dir, dry_run: bool = False, now: float | None = None) -> tuple[int, dict]:
    """One run: ``(exit code, facts for run.json)``.  A dry run asks no
    source (a fetch that is not recorded would let the next run ask too
    soon): it reports which are due."""
    now = time.time() if now is None else now
    state = read_state(state_dir)
    fetched, skipped, failed, due = [], [], [], []
    for name, src in cfg["sources"].items():
        held = state.get(name) if isinstance(state.get(name), dict) else {}
        last = held.get("last_attempt")
        if isinstance(last, (int, float)) and 0 <= now - last < src["min_interval_h"] * 3600:
            skipped.append(name)
            continue
        if dry_run:
            log.info("%s: due", name)
            due.append(name)
            continue
        try:
            # Before the request: a fetch that cannot be kept is not made.
            orbit_archive.fetch_path(cfg["orbits_dir"], name, now).parent.mkdir(
                parents=True, exist_ok=True)
        except OSError as e:
            failed.append(f"{name}: archive not writable, not asked: {e}")
            continue
        # The attempt is on disk before the request, so nothing that
        # happens after it can make the next run ask again too soon.
        state[name] = {**held, "last_attempt": now}
        write_json_atomic(Path(state_dir) / STATE_NAME, state)
        try:
            entry = fetch_source(name, src, cfg, held, now)
        except OSError as e:
            entry = {**held, "last_attempt": now, "error": f"reply not kept: {e}"}
        state[name] = entry
        write_json_atomic(Path(state_dir) / STATE_NAME, state)
        if "error" in entry:
            log.warning("%s: %s", name, entry["error"])
            failed.append(f"{name}: {entry['error']}")
        else:
            log.info("%s: %d objects%s", name, entry["objects"],
                     " (unchanged, not written)" if entry.get("unchanged") else "")
            fetched.append(name)
    expired, not_removed = expire(cfg, now, dry_run=dry_run)
    if expired:
        log.info("%d file(s) older than %g days %s", expired, cfg["keep_days"],
                 "would be removed" if dry_run else "removed")
    if dry_run:
        return 0, {"due": due, "skipped": skipped, "would_expire": expired}
    failed += not_removed
    facts = {"fetched": fetched, "skipped": skipped, "expired": expired,
             "objects": {n: state[n]["objects"] for n in fetched}}
    if failed:
        facts["degraded"] = failed
        return 2, facts
    return 0, facts


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", default=None, help="orbits.yaml")
    parser.add_argument("--state-dir", default=None,
                        help="state.json and run.json (default: systemd's "
                             "$STATE_DIRECTORY, else /var/lib/choco/orbits)")
    parser.add_argument("-n", "--dry-run", action="store_true",
                        help="say which sources are due; fetch and write nothing")
    parser.add_argument("-v", "--verbose", action="count", default=0)
    args = parser.parse_args(argv)
    setup_logging(args.verbose, log)
    state_dir = job_state_dir("orbits", args.state_dir)
    state_dir.mkdir(parents=True, exist_ok=True)

    try:
        cfg = load_config(args.config)
    except (ValueError, yaml.YAMLError) as e:
        rc, reason = failure(e, log)
        write_run(state_dir, rc, reason=reason)
        return rc

    with single_run(state_dir / "orbits.lock") as acquired:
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
