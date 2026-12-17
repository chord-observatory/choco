#!/usr/bin/env python3
"""Remove old waterfall images, by the age of the acquisition.

``keep_cross_days`` removes the cross products' images (``wf_`` and
``th_``) of an acquisition that ended longer ago; ``keep_days`` removes
everything the job made for it.  Only the image tree is written: the
config is refused if it overlaps a source root (:func:`check_trees`), and
a file that is not of a kind the job writes is left and reported, so
kotekan's data cannot be removed from here.

An acquisition's age counts from the latest of its last scanline
(``times.bin``), the last change of its source directory (a file that
landed: the job may be behind on an acquisition that still records) and
its start (its name).  The job does not render what
it would remove (:func:`expired`, and ``AcquisitionStore.trimmed``), so
nothing removed comes back while the source files are still on disk.
"""

from __future__ import annotations

import calendar
import json
import logging
import os
import re
import time
from pathlib import Path

from store import AcquisitionStore

log = logging.getLogger("waterfall.expire")

#: Files removed per run before it stops, at an acquisition's end: an
#: unlink is an NFS round trip, and the timer comes back in 2 minutes.
REMOVE_PER_RUN = 5000

#: The kinds of file the job writes.  Nothing else is removed.
OWN_SUFFIXES = {".png", ".npy", ".npz", ".bin", ".dat", ".json", ".jsonl", ".tmp"}

DAY_S = 86400.0
#: ``times.bin`` counts ns from J2000 (2000-01-01 12:00 UTC).
_J2000_UNIX_S = 946_728_000
_ACQ_RE = re.compile(r"acq_(\d{8})_(\d{6})_\d+")


def check_trees(cfg: dict) -> None:
    """Refuse a config whose image tree and source roots overlap."""
    images = Path(cfg["waterfalls_dir"]).resolve()
    for root in cfg["roots"]:
        src, tree = Path(root["path"]).resolve(), images / root["name"]
        if src == tree or src in tree.parents or tree in src.parents:
            raise ValueError(f"keep_days / keep_cross_days: the images ({tree}) and the data "
                             f"({src}) overlap; nothing may be removed there")


def started_at(acq: str) -> float | None:
    """The unix time in an acquisition's name, None for another name."""
    m = _ACQ_RE.fullmatch(acq)
    if not m:
        return None
    try:
        return float(calendar.timegm(time.strptime(m.group(1) + m.group(2), "%Y%m%d%H%M%S")))
    except ValueError:
        return None


def ended_at(out_dir: Path, acq: str, src_dir=None) -> float | None:
    """When the acquisition's last scanline was taken or, if later, when
    *src_dir* (its source directory) last got a file; else its start."""
    start = started_at(acq)
    if start is None:
        return None
    if src_dir is not None:
        try:
            start = max(start, os.stat(src_dir).st_mtime)
        except OSError:
            pass                              # the data is gone: the images age alone
    try:
        with open(out_dir / "times.bin", "rb") as f:
            n = f.seek(0, 2) // 8
            if n:
                f.seek(8 * (n - 1))
                return max(start, int.from_bytes(f.read(8), "little", signed=True) / 1e9 + _J2000_UNIX_S)
    except OSError:
        pass
    return start


def expired(cfg: dict, out_dir: Path, acq: str, days: float | None, now: float,
            src_dir=None) -> bool:
    """Whether the acquisition ended more than *days* ago (never for None)."""
    if days is None:
        return False
    start = started_at(acq)
    if start is None or now - start <= days * DAY_S:
        return False                          # young by its name: no file read
    return now - ended_at(out_dir, acq, src_dir) > days * DAY_S


def _trimmed(out_dir: Path) -> bool:
    """``AcquisitionStore.trimmed`` from the small summary, not the index."""
    try:
        return bool(json.loads((out_dir / "summary.json").read_text()).get("trimmed"))
    except (OSError, ValueError, AttributeError):
        return False


def remove_acquisition(out_dir: Path) -> tuple[int, list]:
    """Remove one acquisition's image directory: ``(files removed, left)``.

    The index goes first, so choco stops listing the acquisition before
    its images go; a run that dies here is finished by the next one."""
    n, left = 0, []
    for name in ("summary.json", "index.json"):
        try:
            os.unlink(out_dir / name)
            n += 1
        except FileNotFoundError:
            pass
    for d, _, names in os.walk(out_dir, topdown=False):
        for name in names:
            path = os.path.join(d, name)
            if os.path.splitext(name)[1] not in OWN_SUFFIXES:
                left.append(path)
                continue
            os.unlink(path)
            n += 1
        try:
            os.rmdir(d)
        except OSError:
            if not left:
                raise
    return n, left


def run(cfg: dict, report: dict, now: float | None = None, dry_run: bool = False) -> None:
    """Remove what is past its age, oldest first, into *report*."""
    cross_days, days = cfg["keep_cross_days"], cfg["keep_days"]
    report.update(images_removed=0, acquisitions_trimmed=0, acquisitions_removed=0)
    if cross_days is None and days is None:
        return
    now = time.time() if now is None else now
    for root in cfg["roots"]:
        tree = Path(cfg["waterfalls_dir"]) / root["name"]
        try:
            acqs = sorted(e.name for e in os.scandir(tree)
                          if e.is_dir(follow_symlinks=False) and started_at(e.name) is not None)
        except FileNotFoundError:
            continue                          # nothing rendered yet
        except OSError as e:
            report["errors"].append(f"{tree}: {e}")
            report["degraded"] = True
            continue
        for acq in acqs:
            if not dry_run and report["images_removed"] >= REMOVE_PER_RUN:
                return
            out_dir, src = tree / acq, Path(root["path"]) / acq
            try:
                if expired(cfg, out_dir, acq, days, now, src):
                    if dry_run:
                        print(f"{root['name']}/{acq}: remove every image")
                        continue
                    n, left = remove_acquisition(out_dir)
                    report["images_removed"] += n
                    if left:
                        report["errors"].append(f"{out_dir}: {len(left)} file(s) not the job's, left: {left[0]}")
                    if n:
                        report["acquisitions_removed"] += 1
                        log.info("%s/%s: %d files removed", root["name"], acq, n)
                elif expired(cfg, out_dir, acq, cross_days, now, src) and not _trimmed(out_dir):
                    store = AcquisitionStore(out_dir, acq, root["name"])
                    if not store.started:
                        continue
                    if dry_run:
                        print(f"{root['name']}/{acq}: remove the images of {len(store.crosses())} cross products")
                        continue
                    n = store.trim_crosses()
                    report["images_removed"] += n
                    report["acquisitions_trimmed"] += 1
                    log.info("%s/%s: %d cross-product images removed", root["name"], acq, n)
            except OSError as e:
                report["errors"].append(f"{out_dir}: {e}")
                report["degraded"] = True
