#!/usr/bin/env python3
"""Delete the raw files of a triggered dump that is safe as one file.

A directory ``baseband_raw_<event_id>`` goes when all of these are true:

- the dumpfile job assembled the event, and so compared every sample with
  these raw files;
- ``baseband_<event_id>.h5`` is still the size it had then;
- no raw file has changed since the job began to assemble it: what comes
  after that is not in the HDF5 file;
- the dump is plotted (the plot reads the raw files), by the dumpplot job's
  present version of the plot;
- Fir holds that file, with the same size and modification time.  The
  transfer host is asked (``choco.archive``), and only when a directory
  passes the other checks.

Any doubt keeps the directory: no state, no answer, another size.  A dump
that has no HDF5 file is never deleted.

The directories are kotekan's, so this is a unit of its own with that uid
(``choco-dumpclean.service``), which can write nowhere else.

    dumpclean.py --config /etc/choco/dumpfile.yaml [-n]
"""
import argparse
import json
import logging
import os
import shutil
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))

from choco.acqtree import DUMP_FILES_NAME, RAW_DUMP_NAME_RE  # noqa: E402
from choco.archive import ArchiveMonitor  # noqa: E402
from choco.jobclient import STATE_ROOT, Degraded, failure, setup_logging  # noqa: E402
from dumpfile import load_config, read_events  # noqa: E402

log = logging.getLogger("dumpclean")


def plot_version(path) -> int:
    """The version of the plot that the dumpplot job draws now, from its
    state; 1 for a state that does not say."""
    try:
        with open(path) as f:
            return int(json.load(f).get("plot_version", 1))
    except (OSError, ValueError, TypeError, AttributeError):
        return 1


def why_keep(event_id: str, dump, out_root, files: dict, plots: dict,
             version: int = 1) -> str | None:
    """Why the raw files of an event, in *dump*, stay, by what is on site."""
    entry = files.get(event_id, {})
    if entry.get("status") != "assembled":
        return f"no HDF5 file ({entry.get('status', 'not a trigger choco forwarded')})"
    path = Path(out_root) / f"baseband_{event_id}.h5"
    if not path.is_file() or path.stat().st_size != entry.get("bytes"):
        return f"{path} is not the file that was verified"
    plot = plots.get(event_id, {})
    if plot.get("status") != "plotted":
        return "not plotted"
    if plot.get("version", 1) < version:
        return "its plot is to be drawn again"
    try:
        began = entry["assembled"] - entry.get("write_s", 0) - entry.get("verify_s", 0)
    except (KeyError, TypeError):
        return "no time of the assembly"
    if any(e.stat().st_mtime > began for e in os.scandir(dump)):
        return "a raw file changed after the HDF5 file was made"
    return None


def on_fir(cfg: dict) -> dict:
    """``{file name: (bytes, mtime)}`` of the dump files Fir holds."""
    monitor = ArchiveMonitor(cfg["archive_host"], cfg["archive_port"], cfg["out_root"])
    monitor.poll_once()
    if monitor.health != "ok":
        raise Degraded(f"Fir's listing: {monitor.error}")
    return monitor.dirs.get(DUMP_FILES_NAME, {})


def run(cfg: dict, dry_run: bool = False) -> list[str]:
    """Delete what may go; returns the names of the directories."""
    files, plots = read_events(cfg["dumpfile_state"]), read_events(cfg["dumpplot_state"])
    version = plot_version(cfg["dumpplot_state"])
    ready = []
    for dump in sorted(Path(cfg["dump_root"]).iterdir()):
        m = RAW_DUMP_NAME_RE.match(dump.name)
        if not m or dump.is_symlink() or not dump.is_dir():
            continue
        why = why_keep(m.group(1), dump, cfg["out_root"], files, plots, version)
        if why:
            log.info("keep %s: %s", dump, why)
        else:
            ready.append((dump, Path(cfg["out_root"]) / f"baseband_{m.group(1)}.h5"))
    if not ready:
        return []
    held, gone = on_fir(cfg), []
    for dump, path in ready:
        st = path.stat()
        if held.get(path.name) != (st.st_size, int(st.st_mtime)):
            log.info("keep %s: Fir does not hold %s", dump, path.name)
            continue
        log.warning("%s %s: %s is verified and on Fir",
                    "would delete" if dry_run else "deleting", dump, path.name)
        if not dry_run:
            shutil.rmtree(dump)
        gone.append(dump.name)
    return gone


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", default=None, help="dumpfile.yaml")
    parser.add_argument("--state-root", default=STATE_ROOT,
                        help="where the jobs keep their files (for hand runs and tests)")
    parser.add_argument("-n", "--dry-run", action="store_true",
                        help="say what would be deleted; delete nothing")
    parser.add_argument("-v", "--verbose", action="count", default=0)
    args = parser.parse_args(argv)
    setup_logging(args.verbose, log)
    try:
        run(load_config(args.config, args.state_root), dry_run=args.dry_run)
    except (Degraded, OSError, ValueError, yaml.YAMLError) as e:
        return failure(e, log)[0]
    return 0


if __name__ == "__main__":
    sys.exit(main())
