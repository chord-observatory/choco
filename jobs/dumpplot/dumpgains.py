#!/usr/bin/env python3
"""The F-engine's digital gains, copied into each dump of the beams.

A dump holds the samples after the F-engine's digital gains, and nothing
in it says which gains those were.  The F-engine writes every gain set it
measures to ``<gain_root>/<UTC time>_..._digitalgain/00000000.h5`` and
loads the newest one when it starts; that file is what fpga_master serves
as its current gains.  A new set is measured and loaded with the data
stopped, so the gains of a dump are the newest set older than its first
sample, for a dump of any age.

The dumpfile job puts the gains of a raw dump into its HDF5 file itself.
Each run looks at every ``baseband_raw_<event_id>`` directory under
``beam_root`` and copies that file, unchanged, to ``digital_gains.h5``
in each one that has none.  ``update_id`` in the file names the gain set.

The directories belong to kotekan's account on the receiver, so this is a
unit of its own that runs with that uid (``choco-dumpgains.service``).  It
keeps no state: the dumpplot job reports a dump that stays without gains.
"""
import argparse
import logging
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import yaml

from choco.acqtree import DUMP_GAINS_NAME, RAW_DUMP_FILE_RE, RAW_DUMP_NAME_RE
from choco.beamdump import HDR
from choco.observatory import SAMPLE_S
from choco.jobclient import atomic_output, setup_logging

log = logging.getLogger("dumpgains")

DEFAULTS = {
    "beam_root": "/mnt/cs00/data/beams/triggered",
    "gain_root": "/mnt/cs00/data/chord_pathfinder_f_engine_data/data/digital_gains",
}
GAIN_DIR_RE = re.compile(r"^(\d{8}T\d{6})Z_.*digitalgain$")
GAIN_NAME = "00000000.h5"


def gain_sets(root) -> list[tuple[float, Path]]:
    """``(unix time, file)`` of every gain set under *root*, oldest first.
    A directory without a file (a measurement that failed) is left out."""
    sets = []
    for d in Path(root).iterdir():
        m = GAIN_DIR_RE.match(d.name)
        if m and (d / GAIN_NAME).is_file():
            at = datetime.strptime(m.group(1), "%Y%m%dT%H%M%S").replace(tzinfo=timezone.utc)
            sets.append((at.timestamp(), d / GAIN_NAME))
    return sorted(sets)


def dump_start(dump: Path) -> float | None:
    """The unix time of the dump's start, from the first frame written to
    one of its files; None when no file has one yet."""
    event_id = int(RAW_DUMP_NAME_RE.match(dump.name).group(1))
    for path in sorted(p for p in dump.iterdir() if RAW_DUMP_FILE_RE.match(p.name)):
        h = np.fromfile(path, HDR, count=1)
        if h.size and h["event_id"][0] == event_id:
            return (float(h["time0_ctime"][0])
                    + (int(h["event_start_fpga"][0]) - int(h["time0_fpga"][0])) * SAMPLE_S)
    return None


def run(cfg: dict, dry_run: bool = False) -> int:
    """One run: 0, or 2 when a dump could not be given its gains."""
    sets = gain_sets(cfg["gain_root"])
    rc = 0
    for dump in sorted(Path(cfg["beam_root"]).iterdir()):
        if not RAW_DUMP_NAME_RE.match(dump.name) or (dump / DUMP_GAINS_NAME).exists():
            continue
        try:
            start = dump_start(dump)
            if start is None:
                continue                        # nothing written yet
            older = [path for at, path in sets if at <= start]
            if not older:
                raise ValueError("no gain set is older than the dump")
            log.info("%s: %s", dump, older[-1])
            if not dry_run:
                with atomic_output(dump / DUMP_GAINS_NAME) as tmp:
                    shutil.copyfile(older[-1], tmp)
        except (OSError, ValueError) as e:
            log.error("%s: %s", dump, e)
            rc = 2
    return rc


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", default=None, help="dumpplot.yaml")
    parser.add_argument("-n", "--dry-run", action="store_true",
                        help="say which gains each dump would get; write nothing")
    parser.add_argument("-v", "--verbose", action="count", default=0)
    args = parser.parse_args(argv)
    setup_logging(args.verbose, log)
    try:
        loaded = {}
        if args.config:
            with open(args.config) as f:
                loaded = yaml.safe_load(f) or {}
            # the file is dumpplot.py's too; its loader checks the keys
        cfg = {key: loaded.get(key) or default for key, default in DEFAULTS.items()}
        return run(cfg, dry_run=args.dry_run)
    except (OSError, AttributeError, yaml.YAMLError) as e:
        log.error("%s", e)
        return 2


if __name__ == "__main__":
    sys.exit(main())
