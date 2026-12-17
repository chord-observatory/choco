"""The gains that belong to a dump: the F-engine's digital gains, and the
calibration gains of the right night.

Both hold for one start of the F-engine.  A start has a time of FPGA count
0, to the nanosecond, that the dump's frames and the N2 files both carry;
it is what ties a dump to its gains, not the date.

The calibration gains are those of the transit nearest to the dump, of the
nights that are valid for it (``why_not``).  The nearest transit may be
hours from solved, so the job waits for it (``waiting_for``).  They are not
always what kotekan used: kotekan keeps the last gains it was sent, also
after a start of the F-engine, when they no longer hold
(``used_by_kotekan``).
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import h5py
import numpy as np

from choco.acqtree import file_time, list_acquisitions, source_files
from choco.observatory import SIDEREAL_DAY_S

for _job in ("calibration", "dumpplot"):
    sys.path.insert(1, str(Path(__file__).resolve().parent.parent / _job))

import gainfile  # noqa: E402
from calibration import fengine_start, transit_file  # noqa: E402
from dumpgains import gain_sets  # noqa: E402

GROUP = "calibration_gains"
CONVENTION = ("the calibrated voltage of an input is gain * baseband, the samples as they are "
              "in this file (the digital gains are in them); a gain of 0 is no solution")


def utc(unix: float) -> str:
    return datetime.fromtimestamp(unix, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


# --- digital gains -------------------------------------------------------------

def digital_source(n2, gain_root, fpga0: int, unix: float) -> tuple[Path, str]:
    """``(file, group)`` of the digital gains of a dump at *unix*: those in
    the N2 file *n2* if the same start of the F-engine made it, else the
    newest set the F-engine stored before the dump."""
    with h5py.File(n2, "r") as f:
        if "digital_gains" in f and int(f.attrs.get("frame0_unix_ns", 0)) == fpga0:
            return Path(n2), "digital_gains"
    older = [path for at, path in gain_sets(gain_root) if at <= unix]
    if not older:
        raise ValueError("no digital gain set is older than the dump")
    return older[-1], "/"


# --- calibration gains ---------------------------------------------------------

def read_nights(product_dir) -> list[dict]:
    """The run record of every night the calibration finished or skipped."""
    out = []
    for path in sorted(Path(product_dir).glob("acq_*/night.json")):
        try:
            rec = json.loads(path.read_text())
            out.append({"name": str(rec["name"]), "status": rec["status"],
                        "reason": rec.get("reason"), "transit": float(rec["transit_time"]),
                        "file": path.parent / gainfile.NAME.format(name=rec["name"])})
        except (OSError, ValueError, KeyError, TypeError):
            continue
    return out


def waiting_for(nights: list[dict], unix: float, now: float, wait_s: float) -> str | None:
    """The transit nearest to *unix*, if its night is not finished and is
    not yet *wait_s* old; None when there is nothing to wait for."""
    if not nights:
        return None
    known = max(nights, key=lambda n: n["transit"])["transit"]
    nearest = known + round((unix - known) / SIDEREAL_DAY_S) * SIDEREAL_DAY_S
    if now > nearest + wait_s or any(abs(n["transit"] - nearest) < 3600 for n in nights):
        return None
    return f"the calibration of the transit at {utc(nearest)}"


def why_not(night: dict, n2_root, fpga0: int, update_id: str, labels: list[str]) -> str | None:
    """Why the gains of *night* do not hold for a dump, or None."""
    if night["status"] != "ok" or not night["file"].exists():
        return night["reason"] or "no solution"
    if night["transit"] < fpga0 / 1e9:
        return "the F-engine was started after the transit"
    with h5py.File(night["file"], "r") as f:
        acquisition, key = str(f.attrs["acquisition"]), str(f.attrs["digital_gain_key"])
        changed = bool(f.attrs.get("digital_gain_changed_in_window", False))
        same_labels = [x.decode() for x in f["index_map/input"][()]] == labels
    then = transit_file(n2_root, acquisition, night["transit"])
    start = fengine_start(then) if then else None
    if start is None:
        return "the F-engine's start at the transit is not known"
    if start != fpga0:
        return "the F-engine was started between the dump and the transit"
    if changed or update_id not in key.split("|"):
        return "other digital gains"
    return None if same_labels else "other inputs"


def choose(nights, n2_root, fpga0, unix, update_id, labels) -> tuple[dict | None, list[str]]:
    """The valid night with the transit nearest to *unix* (None without
    one), and why each nearer one is not valid."""
    no = []
    for night in sorted(nights, key=lambda n: abs(n["transit"] - unix)):
        why = why_not(night, n2_root, fpga0, update_id, labels)
        if why is None:
            return night, no
        no.append(f"{night['name']}: {why}")
    return None, no[:5] or ["no night is calibrated"]


def used_by_kotekan(nights, n2_root, fpga0: int, unix: float) -> str:
    """Which night's gains kotekan had at *unix*, as the N2 file of that
    time records them."""
    count = (unix - fpga0 / 1e9) / 5.12e-6
    for acq in list_acquisitions(n2_root, newest_first=True):
        files = [p for p in source_files(str(Path(n2_root) / acq))
                 if unix - 7200 < (file_time(p) or 0) <= unix + 60]
        for path in reversed(files):
            with h5py.File(path, "r") as f:
                if int(f.attrs.get("frame0_unix_ns", 0)) != fpga0 or "gain" not in f:
                    continue
                tick = f["fpga_start_tick"][()].astype(np.int64)
                length = f["frame_length_fpga_ticks"][()].astype(np.int64)
                hit = np.flatnonzero((tick > 0) & (tick <= count) & (count < tick + length))
                if not hit.size:
                    continue
                gain = f["gain"][:, :, int(hit[0])]
            if (gain == 1).all():
                return "none (unit gains)"
            for night in nights:
                if night["file"].exists():
                    with h5py.File(night["file"], "r") as g:
                        if g["gain"].shape == gain.shape and np.allclose(
                                g["gain"][()], gain, rtol=1e-3, atol=0):
                            return night["name"]
            return "gains that are no night's"
    return "not recorded"


def rows_of(night: dict, freq_id) -> tuple[np.ndarray, np.ndarray]:
    """The night's gain and weight [freq, input] at the frequencies
    *freq_id*; 0 at one the night does not have."""
    with h5py.File(night["file"], "r") as f:
        freq = f["index_map/freq"][()]
        ids = np.rint(freq["centre"] / freq["width"]).astype(np.int64)
        gain, weight = f["gain"][()], f["weight"][()]
    at = np.minimum(np.searchsorted(ids, freq_id), ids.size - 1)
    there = (ids[at] == np.asarray(freq_id))[:, None]
    return np.where(there, gain[at], 0), np.where(there, weight[at], 0)


def write_calibration(f: h5py.File, product_dir, n2_root, unix: float) -> str:
    """The ``calibration_gains`` group of the dump file *f*, which has its
    digital gains and index maps.  Returns the night, or why there is
    none, for the job's state."""
    fpga0 = int(f.attrs["fpga0_unix_ns"])
    labels = [x.decode() for x in f["index_map/label"][()]]
    update_id = f["digital_gains/update_id"][
        int(f["digital_gains"].attrs.get("selected_update_idx", 0))].decode()
    nights = read_nights(product_dir)
    night, no = choose(nights, n2_root, fpga0, unix, update_id, labels)
    group = f.create_group(GROUP)
    group.attrs["used_by_kotekan"] = used_by_kotekan(nights, n2_root, fpga0, unix)
    group.attrs["nights_not_valid"] = "; ".join(no)
    group.attrs["night"] = night["name"] if night else ""
    if night is None:
        return "none: " + "; ".join(no)
    with h5py.File(night["file"], "r") as src:
        for key in ("source", "transit_time", "digital_gain_key", "good_frac", "filled_frac"):
            if key in src.attrs:
                group.attrs[key] = src.attrs[key]
    group.attrs["hours_from_dump"] = round((night["transit"] - unix) / 3600, 2)
    group.attrs["convention"] = CONVENTION
    for name, data in zip(("gain", "weight"), rows_of(night, f["index_map/freq_id"][()])):
        group.create_dataset(name, data=data).attrs["axis"] = ["freq", "input"]
    return night["name"]


def check_calibration(f: h5py.File, product_dir) -> bool:
    """Whether the file's calibration gains are those of the night it names."""
    group = f[GROUP]
    if not group.attrs["night"]:
        return "gain" not in group
    night = next(n for n in read_nights(product_dir) if n["name"] == group.attrs["night"])
    gain, weight = rows_of(night, f["index_map/freq_id"][()])
    return (np.array_equal(group["gain"][()], gain)
            and np.array_equal(group["weight"][()], weight))
