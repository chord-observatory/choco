#!/usr/bin/env python3
"""One HDF5 file of each triggered baseband dump.

kotekan's receiver writes a dump as a file per frequency, 7424 of them.
This job puts each dump into one file,
``<out_root>/baseband_<event_id>.h5``, which is what goes to the archive:

``baseband``          uint8 [freq, time, input], the samples as kotekan
                      sent them: the high four bits are real + 8, the low
                      four imaginary + 8, and a byte 0 is no data.  A
                      chunk is one frequency.
``start_fpga``        [freq] the FPGA count of time index 0.  The time axis
                      is dedispersed: each frequency is shifted by the
                      trigger's DM delay, in whole samples.
``first_sample``,     [freq] where the dump's samples are on the time axis;
``num_samples``       outside them the row is 0.
``samples_present``   [freq] how many of ``num_samples`` arrived; the rest
                      are 0.
``index_map/``        ``freq`` (centre, width in MHz), ``freq_id``, and for
                      the input axis the labels, polarizations and places
                      of the dishes, as the N2 file of the time has them.
``digital_gains/``    the F-engine's gains that are in the samples.
``calibration_gains/`` the night's gains that hold for the dump (gains.py):
                      ``gain`` and ``weight`` [freq, input], and which night;
                      without a valid night no datasets, ``night`` is empty
                      and ``nights_not_valid`` says why.
attributes            ``missing``, what did not arrive (empty for a whole
                      dump); the trigger, and ``fpga0_unix_ns`` and ``sample_ns``:
                      a sample's unix time in ns is ``fpga0_unix_ns +
                      sample_ns * (start_fpga[freq] + time)``.
``telescope``         a group whose attributes are the array's geometry.

**Whole** is checked, not waited for: the trigger's record has what each
node said it would send (the start and length of every frequency), so
every file's size, and then every frame's header, is compared with it.  A
dump that is not whole after ``give_up_s`` gets its file with what came:
each frame goes where its header says, and the rest is 0.  A dump near a
transit waits until that night is calibrated, at most
``calibration_wait_s`` after the transit.

The file is read back before it gets its name, and every sample is
compared with the raw files.  This job deletes nothing; dumpclean.py
deletes the raw files once Fir holds the new one.

A dump whose data is wrong (``ValueError``) fails at once.  Any other error
may pass, so the dump is tried ``MAX_ATTEMPTS`` times, after the dumps
that have had fewer.  The job stays degraded while a failed dump has its
raw files: nothing deletes them.  ``--retry <event_id>`` forgets the
failure.

``--add-gains`` gives the files that have no calibration gains theirs, if
a night is valid for them now.
"""
import argparse
import json
import logging
import math
import os
import re
import shutil
import sys
import time
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import h5py
import hdf5plugin
import numpy as np
import yaml

from choco.acqtree import COARSE_CHANNEL_MHZ
from choco.beamdump import HDR, RAW_FRAME_BYTES, RAW_INPUTS, RAW_SAMPLES
from choco.jobclient import (STATE_NAME, STATE_ROOT, Degraded, atomic_output, failure, get_json,
                             job_state_dir, setup_logging, single_run, write_json_atomic,
                             write_run)
from choco.observatory import KDM_S, REF_FREQ_MHZ

sys.path.insert(0, str(Path(__file__).resolve().parent))

import gains  # noqa: E402

log = logging.getLogger("dumpfile")

DEFAULTS = {
    "choco_url": "https://localhost:5000",
    "dump_root": "/mnt/cs00/data/baseband_raw",
    "n2_root": "/mnt/cs00/data/kotekan_vis_files/subset",
    "gain_root": "/mnt/cs00/data/chord_pathfinder_f_engine_data/data/digital_gains",
    "calibration_dir": "/mnt/cs00/data/kotekan_vis_files/calibration",
    "out_root": "/mnt/cs00/data/baseband_dumps",
    "settle_s": 600,
    "give_up_s": 21600,
    "calibration_wait_s": 57600,
    # dumpclean.py's
    "archive_host": "alpenhorn.site.chord-observatory.ca",
    "archive_port": 9873,
}
SECONDS = ("settle_s", "give_up_s", "calibration_wait_s")
FORMAT = "chord-baseband-dump-1"
SAMPLE_NS = 5120
#: Files read at a time, and how many are held.
READERS, BATCH = 4, 32
ACQ_RE = re.compile(r"^acq_(\d{8}_\d{6})_\d+$")
#: Of the N2 file: the per-input index maps, and the geometry's attributes.
INPUT_MAPS = ("label", "pol", "dish_idx", "grid_x_idx", "grid_y_idx", "feed_pos_disp_m",
              "coelev_disp_deg", "type")
GEOMETRY = ("instrument_name", "itrs_lat_deg", "itrs_lon_deg", "grid_orientation",
            "dish_orientation", "dish_coelev_deg", "feed_separation_x_m", "feed_separation_y_m",
            "input_order")
FINAL = ("assembled", "failed", "no_files")
#: How often a dump is assembled before it fails for good.
MAX_ATTEMPTS = 3


def state_paths(root=STATE_ROOT) -> dict:
    """The files of choco and of the other jobs that this one reads.  Their
    place under the state root is a convention, the same as for a job's
    own files, never a config key."""
    root = Path(root)
    return {"trigger_record": str(root / "server" / "baseband_triggers.jsonl"),
            "dumpplot_state": str(root / "dumpplot" / STATE_NAME),
            "dumpfile_state": str(root / "dumpfile" / STATE_NAME)}


def load_config(path, state_root=STATE_ROOT) -> dict:
    cfg = DEFAULTS | state_paths(state_root)
    if path:
        with open(path) as f:
            loaded = yaml.safe_load(f) or {}
        if not isinstance(loaded, dict):
            raise ValueError(f"{path}: top level must be a mapping")
        retired = sorted(set(loaded) & set(state_paths()))
        if retired:
            raise ValueError(f"{' and '.join(retired)} retired: remove it; the trigger record and the jobs' "
                             f"state files are read by name under {STATE_ROOT} (--state-root for a hand run)")
        unknown = set(loaded) - set(DEFAULTS)
        if unknown:
            raise ValueError(f"unknown key(s) {', '.join(sorted(map(str, unknown)))}")
        cfg.update({k: v for k, v in loaded.items() if v is not None})
    for key in SECONDS:
        if isinstance(cfg[key], bool) or not isinstance(cfg[key], (int, float)) or cfg[key] <= 0:
            raise ValueError(f"{key} must be a positive number")
    for key in set(DEFAULTS) - {*SECONDS, "choco_url", "archive_host", "archive_port"}:
        if not isinstance(cfg[key], str) or not cfg[key].startswith("/"):
            raise ValueError(f"{key} must be an absolute path")
    return cfg


# --- is it whole? --------------------------------------------------------------

def trigger_record(path, event_id: int) -> dict:
    """The forwarded trigger's line of choco's record, every node's reply
    in it.  ``/api/triggers`` has the replies only as counts."""
    mark = f'"event_id": {event_id},'
    with open(path) as f:
        for line in f:
            if mark in line:
                rec = json.loads(line)
                if rec.get("event_id") == event_id and rec.get("result") == "forwarded":
                    return rec
    raise ValueError("no forwarded trigger in the record")


def promised(rec: dict) -> tuple[dict[int, tuple[int, int]], list[str]]:
    """``{freq_id: (start, length)}`` that the nodes said they would send,
    and the nodes that named nothing."""
    want, silent = {}, []
    for node, reply in sorted(rec["nodes"].items()):
        if not isinstance(reply, dict) or not reply:
            silent.append(node)
            continue
        for freq_id, part in reply.items():
            if int(freq_id) in want:
                raise ValueError(f"two nodes promised frequency {freq_id}")
            want[int(freq_id)] = (int(part["start_fpga"]), int(part["length_fpga"]))
    return want, silent


def raw_path(dump: Path, event_id: int, freq_id: int) -> Path:
    return dump / f"baseband_{event_id}_{freq_id}.data"


def lacks(dump: Path, event_id: int, want: dict, silent: list[str]) -> tuple[list[str], float]:
    """What the dump lacks (empty when it is whole, by its files' sizes),
    and when a file of it last changed."""
    stats = {e.name: e.stat() for e in os.scandir(dump)}
    newest = max((s.st_mtime for s in stats.values()), default=0.0)
    out = [f"nothing from {node}" for node in silent]
    absent, short = [], []
    for freq_id, (_, length) in sorted(want.items()):
        st = stats.get(raw_path(dump, event_id, freq_id).name)
        if st is None:
            absent.append(freq_id)
        elif st.st_size != math.ceil(length / RAW_SAMPLES) * RAW_FRAME_BYTES:
            short.append(freq_id)
    for what, ids in (("absent", absent), ("not the promised size", short)):
        if ids:
            out.append(f"{len(ids)} of {len(want)} files {what} "
                       f"(frequency {', '.join(map(str, ids[:8]))}{', …' if len(ids) > 8 else ''})")
    if any(name.endswith(".lock") for name in stats):
        out.append("a file is still being written (lock file)")
    return out, newest


# --- reading -------------------------------------------------------------------

def read_raw(path, event_id: int, freq_id: int, start: int, length: int):
    """One raw file: the promised samples [time, input], 0 where no frame
    came, how many came, and the time of FPGA count 0 (None without a
    frame).  A frame that is not one of those promised raises
    ``ValueError``."""
    out = np.zeros((length, RAW_INPUTS), np.uint8)
    try:
        raw = np.fromfile(path, np.uint8)
    except FileNotFoundError:
        raw = np.zeros(0, np.uint8)
    n = raw.size // RAW_FRAME_BYTES             # a frame cut short is not one
    if not n:
        return out, 0, None
    frames = raw[:n * RAW_FRAME_BYTES].reshape(n, RAW_FRAME_BYTES)
    h = frames[:, :HDR.itemsize].copy().view(HDR).ravel()
    at = h["frame_fpga_seq"].astype(np.int64) - start
    if (at % RAW_SAMPLES).any() or (np.diff(at) <= 0).any() or at[0] < 0 or at[-1] >= length:
        raise ValueError(f"{path}: frame_fpga_seq is not what the node promised")
    valid = np.minimum(RAW_SAMPLES, length - at)
    for name, expected in (("event_id", event_id), ("freq_id", freq_id), ("num_elements", RAW_INPUTS),
                           ("event_start_fpga", start), ("event_end_fpga", start + length),
                           ("valid_to", valid),
                           ("fpga0_ns", h["fpga0_ns"][0])):
        if not np.all(h[name] == expected):
            raise ValueError(f"{path}: {name} is not what the node promised")
    for frame, a, v in zip(frames, at, valid):
        out[a:a + v] = frame[HDR.itemsize:].reshape(RAW_SAMPLES, RAW_INPUTS)[:v]
    return out, int(valid.sum()), h["fpga0_ns"][0]


def channels(dump: Path, event_id: int, want: dict):
    """``(row, samples, number that came, time of FPGA count 0)`` of every
    frequency, in order."""
    ids = sorted(want)
    with ThreadPoolExecutor(READERS) as pool:
        for i in range(0, len(ids), BATCH):
            for k, part in enumerate(pool.map(
                    lambda f: read_raw(raw_path(dump, event_id, f), event_id, f, *want[f]),
                    ids[i: i + BATCH])):
                yield i + k, *part


def n2_file(root, unix: float) -> Path:
    """A file of the newest N2 acquisition that began before *unix*: the
    labels of the inputs as they were wired then."""
    acqs = []
    for d in Path(root).iterdir():
        m = ACQ_RE.match(d.name)
        if m:
            at = datetime.strptime(m.group(1), "%Y%m%d_%H%M%S").replace(tzinfo=timezone.utc)
            if at.timestamp() <= unix:
                acqs.append(d)
    for d in sorted(acqs, key=lambda d: d.name, reverse=True):
        files = sorted(d.glob("vis_*.h5"))
        if files:
            return files[0]
    raise ValueError(f"no N2 acquisition in {root} is older than the dump")


# --- the file ------------------------------------------------------------------

def time_axis(want: dict, dm: float):
    """``(start_fpga, first_sample, num_samples, length)``: the dedispersed
    axis that holds every frequency's samples with the least padding."""
    ids = sorted(want)
    freq = np.array(ids) * COARSE_CHANNEL_MHZ
    start = np.array([want[f][0] for f in ids], np.int64)
    num = np.array([want[f][1] for f in ids], np.int64)
    delay_s = KDM_S * dm * (freq ** -2 - REF_FREQ_MHZ ** -2)
    delay = np.rint(delay_s * 1e9 / SAMPLE_NS).astype(np.int64)
    first = start - delay
    first -= first.min()
    return start - first, first, num, int((first + num).max())


def start_unix(req: dict) -> float:
    return req["start_unix_seconds"] + req["start_unix_nano"] / 1e9


def write(path, cfg: dict, rec: dict, want: dict, dump: Path, n2: Path,
          missing: list[str]) -> str:
    """The file of one dump at *path*.  Returns its calibration: the night,
    or why there is none."""
    req, event_id = rec["request"], rec["event_id"]
    ids = np.array(sorted(want))
    start, first, num, length = time_axis(want, float(req["dm"]))
    with h5py.File(path, "w", libver=("earliest", "v110")) as f:
        f.attrs.update({
            "format": FORMAT, "event_id": np.uint64(event_id), "sender": str(rec.get("sender")),
            "dm": float(req["dm"]), "dm_error": float(req["dm_error"]),
            "reference_freq_mhz": REF_FREQ_MHZ, "dispersion_constant_s_mhz2": KDM_S,
            "trigger_start_unix_s": req["start_unix_seconds"],
            "trigger_start_unix_ns": req["start_unix_nano"],
            "trigger_duration_ns": req["duration_nano"], "trigger_received": str(rec.get("time")),
            "sample_ns": SAMPLE_NS, "inputs_from": str(n2), "missing": "; ".join(missing)})
        for name, data in (("start_fpga", start), ("first_sample", first), ("num_samples", num),
                           ("index_map/freq_id", ids)):
            f.create_dataset(name, data=data.astype(np.int64)).attrs["axis"] = ["freq"]
        mhz = np.zeros(ids.size, [("centre", "<f8"), ("width", "<f8")])
        mhz["centre"], mhz["width"] = ids * COARSE_CHANNEL_MHZ, COARSE_CHANNEL_MHZ
        f.create_dataset("index_map/freq", data=mhz)
        with h5py.File(n2, "r") as src:
            if src["index_map/label"].shape != (RAW_INPUTS,):
                raise ValueError(f"{n2}: labels of {src['index_map/label'].shape} inputs")
            for name in INPUT_MAPS:
                src.copy(f"index_map/{name}", f["index_map"])
            telescope = f.create_group("telescope")
            for name in GEOMETRY:
                telescope.attrs[name] = src.attrs[name]

        d = f.create_dataset("baseband", (ids.size, length, RAW_INPUTS), np.uint8,
                             chunks=(1, length, RAW_INPUTS), fillvalue=0, **hdf5plugin.Zstd(clevel=1))
        d.attrs["axis"] = ["freq", "time", "input"]
        d.attrs["encoding"] = ("offset binary 4+4 bits: real = (byte >> 4) - 8, "
                               "imaginary = (byte & 15) - 8; a byte 0 is no data")
        fpga0, present = None, np.zeros(ids.size, np.int64)
        for i, data, present[i], ns in channels(dump, event_id, want):
            if fpga0 is None and ns is not None:
                fpga0 = f.attrs["fpga0_unix_ns"] = ns
            elif ns is not None and ns != fpga0:
                raise ValueError(f"frequency {ids[i]} has another time of FPGA count 0")
            if not present[i]:
                continue
            row = np.zeros((length, RAW_INPUTS), np.uint8)
            row[first[i]: first[i] + num[i]] = data
            d[i] = row
        if not present.any():
            raise ValueError("no frame in any of its files")
        if not missing and (present != num).any():
            raise ValueError("a file lost frames while it was read")
        f.create_dataset("samples_present", data=present).attrs["axis"] = ["freq"]
        source, group = gains.digital_source(n2, cfg["gain_root"], int(fpga0), start_unix(req))
        with h5py.File(source, "r") as src:
            digital = f.create_group("digital_gains")
            digital.attrs.update(src[group].attrs)
            for name in src[group]:
                src[group].copy(name, digital)
        f.attrs["digital_gains_from"] = str(source)
        return gains.write_calibration(f, cfg["calibration_dir"], cfg["n2_root"], start_unix(req))


def same(a, b) -> bool:
    """Whether two HDF5 groups hold the same datasets and attributes."""
    if set(a) != set(b) or set(a.attrs) != set(b.attrs):
        return False
    if not all(np.array_equal(a.attrs[k], b.attrs[k]) for k in a.attrs):
        return False
    for name in a:
        if isinstance(a[name], h5py.Group):
            if not (isinstance(b[name], h5py.Group) and same(a[name], b[name])):
                return False
        elif a[name].dtype != b[name].dtype or a[name][()].tobytes() != b[name][()].tobytes() \
                and not np.array_equal(a[name][()], b[name][()]):
            return False
    return True


def verify(path, cfg: dict, event_id: int, want: dict, dump: Path) -> None:
    """Read *path* back from the server and compare every sample, where it
    is in time, and the gains with the dump's files."""
    with open(path, "rb") as f:
        os.fsync(f.fileno())
        # So that the read below is the server's copy, not this host's memory.
        os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    with h5py.File(path, "r") as f:
        start, first, num = (f[k][()] for k in ("start_fpga", "first_sample", "num_samples"))
        if f["index_map/freq_id"][()].tolist() != sorted(want):
            raise ValueError("verification: the frequencies differ")
        with h5py.File(f.attrs["digital_gains_from"], "r") as src:
            if not same(src.get("digital_gains", src), f["digital_gains"]):
                raise ValueError("verification: the digital gains differ")
        if not gains.check_calibration(f, cfg["calibration_dir"]):
            raise ValueError("verification: the calibration gains differ")
        fpga0, present = f.attrs["fpga0_unix_ns"], f["samples_present"][()]
        for i, data, came, ns in channels(dump, event_id, want):
            row, freq_id = f["baseband"][i], sorted(want)[i]
            a, b = int(first[i]), int(first[i] + num[i])
            if ((start[i] + a, num[i]) != want[freq_id] or present[i] != came
                    or ns not in (None, fpga0)
                    or not np.array_equal(row[a:b], data) or row[:a].any() or row[b:].any()):
                raise ValueError(f"verification: frequency {freq_id} differs")


def assemble(cfg: dict, rec: dict, want: dict, dump: Path, missing: list[str]) -> dict:
    """The dump's file, written, verified and named: its state entry."""
    event_id, req = rec["event_id"], rec["request"]
    out = Path(cfg["out_root"]) / f"baseband_{event_id}.h5"
    for left in out.parent.glob(".baseband_*.h5.*.tmp"):        # of a run that was killed
        left.unlink()
    began = time.monotonic()
    n2 = n2_file(cfg["n2_root"], req["start_unix_seconds"])
    log.info("event %d: %d files into %s, inputs from %s", event_id, len(want), out, n2)
    with atomic_output(out) as tmp:
        night = write(tmp, cfg, rec, want, dump, n2, missing)
        written = time.monotonic()
        verify(tmp, cfg, event_id, want, dump)
    size = out.stat().st_size
    log.info("event %d: %.1f GB, every sample verified", event_id, size / 1e9)
    return {"status": "assembled", "file": str(out), "bytes": size, "assembled": time.time(),
            "missing": missing, "calibration": night,
            "write_s": round(written - began, 1),
            "verify_s": round(time.monotonic() - written, 1)}


def add_gains(cfg: dict, state_dir: Path, now: float | None = None) -> dict:
    """Calibration gains for the files that have none.  A file is copied,
    the copy gets the gains, every chunk of samples is compared with the
    original, and the copy takes its place.  Returns the outcomes."""
    now = time.time() if now is None else now
    events, out = read_events(state_dir / STATE_NAME), {}
    for path in sorted(Path(cfg["out_root"]).glob("baseband_*.h5")):
        with h5py.File(path, "r") as f:
            unix = float(f.attrs["trigger_start_unix_s"]) + f.attrs["trigger_start_unix_ns"] / 1e9
            if gains.GROUP in f and f[gains.GROUP].attrs["night"]:
                continue
        wait = gains.waiting_for(gains.read_nights(cfg["calibration_dir"]), unix, now,
                                 cfg["calibration_wait_s"])
        if wait:
            out[path.name] = f"waits for {wait}"
            continue
        log.info("%s: copying", path)
        with atomic_output(path) as tmp:
            shutil.copyfile(path, tmp)
            with h5py.File(tmp, "r+") as f:
                if gains.GROUP in f:
                    del f[gains.GROUP]
                night = gains.write_calibration(f, cfg["calibration_dir"], cfg["n2_root"], unix)
            with h5py.File(path, "r") as a, h5py.File(tmp, "r") as b:
                ok = gains.check_calibration(b, cfg["calibration_dir"])
                a, b = a["baseband"], b["baseband"]
                count = a.id.get_num_chunks()
                if not ok or a.shape != b.shape or count != b.id.get_num_chunks():
                    raise ValueError(f"{path}: the copy with gains is not right")
                for i in range(count):
                    at = a.id.get_chunk_info(i).chunk_offset
                    if a.id.read_direct_chunk(at) != b.id.read_direct_chunk(at):
                        raise ValueError(f"{path}: the copy's samples differ")
        out[path.name] = night
        key = path.stem.removeprefix("baseband_")
        if key in events:
            events[key].update(bytes=path.stat().st_size, calibration=night)
            write_json_atomic(state_dir / STATE_NAME, {"events": events})
    return out


# --- the run -------------------------------------------------------------------

def read_events(path) -> dict:
    """A job's ``state.json`` events; {} before its first run."""
    try:
        with open(path) as f:
            events = json.load(f)["events"]
    except FileNotFoundError:
        return {}
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise Degraded(f"cannot read {path}: {e}") from None
    return events


def run(cfg: dict, state_dir, dry_run: bool = False, now: float | None = None) -> tuple[int, dict]:
    """One run: ``(exit code, facts for run.json)``.  One dump a run."""
    now = time.time() if now is None else now
    state = Path(state_dir) / STATE_NAME
    try:
        forwards = get_json(cfg["choco_url"], "/api/triggers")["forwards"]
    except (urllib.error.URLError, OSError, ValueError, KeyError, TypeError) as e:
        raise Degraded(f"choco's trigger list: {e}") from None
    events, plots = read_events(state), read_events(cfg["dumpplot_state"])
    ready, degraded, assembled = [], [], None
    nights = gains.read_nights(cfg["calibration_dir"])
    for fwd in forwards:
        event_id = fwd.get("event_id")
        if not isinstance(event_id, int) or fwd.get("beamformed") or not fwd.get("files"):
            continue
        key = str(event_id)
        held = events.get(key, {})
        dump = Path(cfg["dump_root"]) / f"baseband_raw_{event_id}"
        if held.get("status") in FINAL:
            if held["status"] == "failed" and dump.is_dir():
                degraded.append(f"event {event_id} failed ({held.get('error')}); "
                                f"its raw files stay (--retry {event_id})")
            continue
        tries = held.get("attempts", 0)
        if tries >= MAX_ATTEMPTS:               # the last attempt killed the job
            events[key] = {"status": "failed", "attempts": tries,
                           "error": held.get("error") or "the job died while it assembled the dump"}
            degraded.append(f"event {event_id}: {events[key]['error']}")
            continue
        late = now - (fwd.get("unix") or now) > cfg["give_up_s"]
        if not dump.is_dir():
            events[key] = {"status": "no_files" if late else "waiting", "lacks": ["no directory"]}
            continue
        try:
            rec = trigger_record(cfg["trigger_record"], event_id)
            want, silent = promised(rec)
            missing, newest = lacks(dump, event_id, want, silent)
        except (ValueError, KeyError, TypeError) as e:
            events[key] = {"status": "failed", "error": str(e)}
            degraded.append(f"event {event_id}: {e}")
            continue
        if (missing and not late) or now - newest < cfg["settle_s"]:
            events[key] = {"status": "waiting", "lacks": missing or ["files that stopped changing"]}
        elif plots.get(key, {}).get("status") not in ("plotted", "failed") and not late:
            events[key] = {"status": "waiting", "lacks": ["the plot, which reads the same files"]}
        elif wait := gains.waiting_for(nights, start_unix(rec["request"]), now,
                                       cfg["calibration_wait_s"]):
            events[key] = {"status": "waiting", "lacks": [wait]}
        else:
            events[key] = {"status": "ready", "lacks": missing}
            ready.append((rec, want, dump, missing, tries))
        if tries:
            events[key]["attempts"] = tries
    if dry_run:
        return 0, {"events": events}
    if ready:
        # the dump tried least: one that keeps failing does not hold the others
        rec, want, dump, missing, tries = min(ready, key=lambda r: r[4])
        assembled, tries = rec["event_id"], tries + 1
        if missing:
            log.warning("event %d is not whole: %s", assembled, "; ".join(missing))
        write_json_atomic(state, {"events": {**events, str(assembled): {
            "status": "assembling", "attempts": tries}}})
        try:
            events[str(assembled)] = assemble(cfg, rec, want, dump, missing)
        except ValueError as e:
            log.error("event %d: %s", assembled, e)
            events[str(assembled)] = {"status": "failed", "error": str(e), "attempts": tries}
            degraded.append(f"event {assembled}: {e}")
        except Exception as e:
            log.exception("event %d: attempt %d of %d", assembled, tries, MAX_ATTEMPTS)
            error = f"{type(e).__name__}: {e}"
            events[str(assembled)] = (
                {"status": "failed", "error": error, "attempts": tries} if tries >= MAX_ATTEMPTS
                else {"status": "waiting", "lacks": [f"another attempt, after: {error}"],
                      "error": error, "attempts": tries})
            degraded.append(f"event {assembled}: {error}")
    write_json_atomic(state, {"events": events})
    facts = {"assembled": assembled,
             "waiting": sorted(int(k) for k, e in events.items() if e.get("status") not in FINAL)}
    if degraded:
        return 2, {**facts, "degraded": degraded}
    return 0, facts


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", default=None, help="dumpfile.yaml")
    parser.add_argument("--state-dir", default=None,
                        help="state.json and run.json (default: systemd's $STATE_DIRECTORY, "
                             "else /var/lib/choco/dumpfile)")
    parser.add_argument("--state-root", default=STATE_ROOT,
                        help="where choco and the other jobs keep their files (for hand runs and tests)")
    parser.add_argument("-n", "--dry-run", action="store_true",
                        help="print what each dump lacks; write nothing")
    parser.add_argument("--add-gains", action="store_true",
                        help="only give the files without calibration gains theirs")
    parser.add_argument("--retry", type=int, metavar="EVENT_ID",
                        help="only forget what the job knows of this dump, so that the next "
                             "run assembles it again")
    parser.add_argument("-v", "--verbose", action="count", default=0)
    args = parser.parse_args(argv)
    setup_logging(args.verbose, log)
    state_dir = job_state_dir("dumpfile", args.state_dir)
    try:
        cfg = load_config(args.config, args.state_root)
        if args.dry_run:
            print(json.dumps(run(cfg, state_dir, dry_run=True)[1], indent=2))
            return 0
        state_dir.mkdir(parents=True, exist_ok=True)
    except (Degraded, OSError, ValueError, yaml.YAMLError) as e:
        rc, reason = failure(e, log)
        if not args.dry_run:
            write_run(state_dir, rc, reason=reason)
        return rc
    with single_run(state_dir / "dumpfile.lock") as acquired:
        if not acquired:
            log.warning("another run holds the lock; nothing done")
            return 0
        try:
            if args.add_gains:
                print(json.dumps(add_gains(cfg, state_dir), indent=2))
                return 0
            if args.retry is not None:
                events = read_events(state_dir / STATE_NAME)
                print(json.dumps({str(args.retry): events.pop(str(args.retry), None)}, indent=2))
                write_json_atomic(state_dir / STATE_NAME, {"events": events})
                return 0
            rc, facts = run(cfg, state_dir)
        except (Degraded, OSError, ValueError) as e:
            rc, reason = failure(e, log)
            facts = {"reason": reason}
        write_run(state_dir, rc, **facts)
    return rc


if __name__ == "__main__":
    sys.exit(main())
