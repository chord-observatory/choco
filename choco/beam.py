"""The beam page's data: the incoherent beam's live waterfall and the
recent events (no Flask).

The waterfall is kotekan's: ``IncoherentBeamSearch`` writes the samples
of the last seconds, as the search saw them after its masks and binned
for a display, to its ``waterfall_buf`` once per search pass.  The
buffer is peek-held, so reading it never holds the search, and every
frame carries the whole image with the FPGA sequence number of its
first row.  A reader that asks more often than the image is long
therefore sees every row once: rows are numbered by their sequence
number and the browser asks for the rows after the last one it drew.

The events are the search's candidate file, read here, and choco's own
record of the baseband dump triggers it relayed, which ``trigger.TriggerLog``
keeps in brief in memory.
"""

from __future__ import annotations

import base64
import json
import math
import os
import threading
import time

from .acqtree import COARSE_CHANNEL_MHZ

#: One FPGA frame (a step of ``fpga_seq``): 16384 samples at 3200 MHz.
FPGA_SEQ_S = 16384 / 3200e6

#: The stage's defaults (kotekan ``lib/stages/IncoherentBeamSearch.cpp``).
DEFAULT_FREQ_BIN = 8

#: A peeked frame is reused for this long: the stage writes one every
#: search pass (0.34 s), so every viewer shares one read per pass.
FRAME_TTL_S = 0.25
#: The most bytes of a frame asked of kotekan, which sends 64 KiB when not
#: told: above the 20 s image (0.4 MB) with room for other bin sizes.
MAX_FRAME_BYTES = 1 << 22

#: The candidate file is read again at most this often, and this much of
#: its end: about half an hour of lines at the 2026-11 rate.
EVENTS_TTL_S = 4.0
CANDIDATE_TAIL_BYTES = 1 << 20

#: The waterfall value of a bin with nothing in use.
NO_DATA = 0x80


def search_stage(config, snr_buf: str | None = None) -> dict | None:
    """The first ``IncoherentBeamSearch`` block of *config*, or the one
    whose ``snr_buf`` is *snr_buf*; None without one."""
    if not isinstance(config, dict):
        return None
    if (config.get("kotekan_stage") == "IncoherentBeamSearch"
            and snr_buf in (None, config.get("snr_buf"))):
        return config
    for value in config.values():
        found = search_stage(value, snr_buf)
        if found is not None:
            return found
    return None


def find_search(nodes):
    """``(node, stage)`` of the node that runs the search, preferring one
    whose stage writes a waterfall; ``(None, None)`` without one."""
    first = (None, None)
    for node in nodes:
        stage = search_stage(node.desired_config)
        if stage is None:
            continue
        if isinstance(stage.get("waterfall_buf"), str):
            return node, stage
        if first[0] is None:
            first = (node, stage)
    return first


def _positive_int(value, default: int | None = None) -> int | None:
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        return None
    return value


def freq_axis(stage: dict) -> dict | None:
    """Where the waterfall's columns are: ``low_mhz`` (the lower edge of
    column 0) and ``column_mhz``, from the stage's block.  None for a
    block without usable numbers."""
    base = stage.get("freq_id_base")
    freq_bin = _positive_int(stage.get("waterfall_freq_bin"), DEFAULT_FREQ_BIN)
    if isinstance(base, bool) or not isinstance(base, int) or base < 0 or freq_bin is None:
        return None
    return {"low_mhz": (base - 0.5) * COARSE_CHANNEL_MHZ,
            "column_mhz": freq_bin * COARSE_CHANNEL_MHZ}


def _positive_number(stage: dict, key: str, default: float) -> float | None:
    """A positive number from the stage block, *default* when the key is
    absent, None when it holds anything else."""
    value = stage.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not value > 0:
        return None
    return float(value)


def trial_dms(stage: dict, limit: int = 100000) -> list[float] | None:
    """The trial DMs an ``IncoherentBeamSearch`` block asks for.

    Mirrors the stage's grid (kotekan ``lib/stages/IncoherentBeamSearch.cpp``):
    from ``dm_min`` the step is ``dm_step_min`` up to ``dm_knee`` and grows
    from there as a power law that reaches ``dm_step_max`` at ``dm_max``.
    The defaults are the stage's.  None for a block the stage would
    refuse, or one that asks for more than *limit* trials.
    """
    dm_min = _positive_number(stage, "dm_min", 100.0)
    dm_max = _positive_number(stage, "dm_max", 1500.0)
    step_min = _positive_number(stage, "dm_step_min", 0.12)
    step_max = _positive_number(stage, "dm_step_max", 0.56)
    if None in (dm_min, dm_max, step_min, step_max):
        return None
    dm_knee = _positive_number(stage, "dm_knee", dm_min)
    if dm_knee is None or not dm_min <= dm_knee < dm_max or step_max < step_min:
        return None
    growth = math.log(step_max / step_min) / math.log(dm_max / dm_knee)
    dms, dm = [], dm_min
    while dm <= dm_max:
        if len(dms) == limit:
            return None
        dms.append(dm)
        dm += step_min * max(dm / dm_knee, 1.0) ** growth
    return dms


def fill_search_image_hints(config, frame: dict, buffer_name: str) -> None:
    """Tell the plotter what an ``IncoherentBeamSearch`` S/N image means.

    The image is S/N per (pass, trial DM); the descriptor says neither
    where the search flags a candidate nor which DM a trial is.  Both
    follow from the stage's block in *config* (a node's desired config), so they
    are added here: ``flag_threshold`` (the plotter colours from it up;
    the S/N from which a candidate counts, not the lower one from which
    the stage lists it),
    ``flag_near`` one sigma below it (the plotter's pale band: noise
    reaches it about twice a minute, so it shows what a faint event
    looks like) and ``axis_values`` for the ``DM`` axis.  The DM list is used only
    when it is exactly as long as the axis: a drift between this mirror
    and the stage then shows as an axis numbered by trial, not as wrong
    DMs.
    """
    desc = frame.get("frame_desc")
    if not isinstance(desc, dict):
        return
    stage = search_stage(config, buffer_name)
    if stage is None:
        return
    # The stage lists candidates from ``threshold`` and gives one below
    # ``trigger_min_snr`` the flag "low_snr": what counts is above both.
    listed = _positive_number(stage, "threshold", 8.0)
    counted = _positive_number(stage, "trigger_min_snr", 7.5)
    if listed is not None and counted is not None:
        desc["flag_threshold"] = max(listed, counted)
        desc["flag_near"] = desc["flag_threshold"] - 1.0
    dms = trial_dms(stage)
    extents, dimnames = desc.get("extents"), desc.get("dimnames")
    if (dms is not None and isinstance(extents, list) and isinstance(dimnames, list)
            and len(extents) == len(dimnames) and "DM" in dimnames
            and extents[dimnames.index("DM")] == len(dms)):
        desc["axis_values"] = {"DM": [round(dm, 3) for dm in dms]}


def decode_waterfall(frame: dict) -> dict | None:
    """A peeked ``waterfall_buf`` frame as ``{first, step, rows, columns,
    data}``, or None when the reply is not one.

    ``first`` is the number of the image's first row: its FPGA sequence
    number over ``step``, the sequence numbers per row.  Row numbers
    rise by one per row for as long as kotekan runs, and across a
    restart of the search.
    """
    desc, meta = frame.get("frame_desc"), frame.get("metadata")
    if not isinstance(desc, dict) or not isinstance(meta, dict):
        return None
    extents = desc.get("extents")
    if (desc.get("value_type") != "int8" or not isinstance(extents, list) or len(extents) != 2
            or _positive_int(extents[0]) is None or _positive_int(extents[1]) is None):
        return None
    rows, columns = extents
    seq, step = meta.get("FPGA_SEQ_NUM"), _positive_int(meta.get("TIME_DOWNSAMPLING_FPGA"))
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0 or step is None:
        return None
    if frame.get("encoding") != "base64" or not isinstance(frame.get("data"), str):
        return None
    try:
        data = base64.b64decode(frame["data"], validate=True)
    except ValueError:
        return None
    if len(data) != rows * columns:
        return None
    return {"first": seq // step, "step": step, "rows": rows, "columns": columns, "data": data}


def rows_after(image: dict, after: int | None) -> tuple[int, bytes]:
    """The image's rows numbered above *after* (all of them for None):
    the number of the first one returned and their bytes."""
    skip = 0 if after is None else min(max(after + 1 - image["first"], 0), image["rows"])
    return image["first"] + skip, image["data"][skip * image["columns"]:]


class FrameCache:
    """The newest decoded waterfall frame, read from kotekan at most once
    per ``FRAME_TTL_S`` however many browsers ask."""

    def __init__(self):
        self._lock = threading.Lock()
        self._key = None
        self._at = 0.0
        self._value: dict | None = None

    def get(self, node, buffer_name: str) -> dict:
        """``{"image": ...}`` or ``{"error": text, "status": code}``."""
        with self._lock:
            key = (node.key, buffer_name)
            now = time.monotonic()
            if self._value is not None and self._key == key and now - self._at < FRAME_TTL_S:
                return self._value
            frame = node.get_buffer_frame(buffer_name, MAX_FRAME_BYTES)
            if frame is None:
                value = {"error": "kotekan unreachable", "status": 502}
            elif frame.get("error"):
                value = {"error": frame["error"], "status": 404}
            else:
                image = decode_waterfall(frame)
                value = ({"image": image} if image is not None
                         else {"error": "unexpected kotekan reply: not a waterfall frame",
                               "status": 502})
            self._key, self._at, self._value = key, time.monotonic(), value
            return value


def _tail_records(path, max_bytes: int) -> list[dict]:
    """The JSON objects on the last lines of *path*, oldest first: at most
    *max_bytes* of its end, without the line the cut falls in.  Blocking."""
    with open(path, "rb") as f:
        size = os.fstat(f.fileno()).st_size
        f.seek(max(size - max_bytes, 0))
        lines = f.read().split(b"\n")
    if size > max_bytes:
        lines = lines[1:]
    records = []
    for line in lines:
        try:
            rec = json.loads(line)
        except ValueError:          # the line being written, or damage
            continue
        if isinstance(rec, dict):
            records.append(rec)
    return records


def _number(value) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def read_candidates(path, limit: int) -> dict:
    """The newest events of the search's candidate file, newest first,
    and the file's newest time stamp.  Blocking (the file is on NFS):
    call it through ``datafiles.run_blocking``.

    The file lists every candidate from the reporting cut, about one a
    few seconds of thermal noise.  An event here is a candidate that
    passed the intensity dump cut (its line has ``cutout``) or has no
    flag.  ``clock`` is ``(unix_time, fpga_seq)`` of the newest line that
    has both, which dates the waterfall's rows.
    """
    events, clock = [], None
    for rec in reversed(_tail_records(path, CANDIDATE_TAIL_BYTES)):
        unix, seq = _number(rec.get("unix_time")), rec.get("fpga_seq")
        if clock is None and unix is not None and isinstance(seq, int):
            clock = (unix, seq)
        flags = rec.get("flags")
        flags = [f for f in flags if isinstance(f, str)] if isinstance(flags, list) else []
        dump = rec.get("cutout")
        if len(events) >= limit or (flags and not isinstance(dump, int)):
            if len(events) >= limit and clock is not None:
                break
            continue
        events.append({
            "unix": unix,
            "snr": _number(rec.get("snr")),
            "dm": _number(rec.get("dm")),
            "width": _number(rec.get("width")),
            "flags": flags,
            "dump": dump if isinstance(dump, int) and not isinstance(dump, bool) else None,
        })
    return {"events": events, "clock": clock}


class EventsCache:
    """The candidate file's newest events, read at most once per
    ``EVENTS_TTL_S``.  ``read`` is the blocking reader, already wrapped
    for the threadpool by the caller."""

    def __init__(self):
        self._lock = threading.Lock()
        self._key = None
        self._at = 0.0
        self._value: dict = {"events": [], "clock": None, "error": None}

    def get(self, path, read) -> dict:
        with self._lock:
            now = time.monotonic()
            if self._key == path and now - self._at < EVENTS_TTL_S:
                return self._value
            try:
                value = dict(read(path), error=None)
            except OSError as e:
                value = {"events": [], "clock": self._value["clock"] if self._key == path else None,
                         "error": str(e)}
            self._key, self._at, self._value = path, time.monotonic(), value
            return value

    def clock(self, path):
        """The last ``clock`` read for *path*, without reading."""
        with self._lock:
            return self._value["clock"] if self._key == path else None


def row_unix(clock, image: dict, row: int) -> float | None:
    """The UTC (unix seconds) at which row number *row* starts, from a
    candidate's ``clock``; None without one."""
    if clock is None:
        return None
    unix, seq = clock
    return unix + (row * image["step"] - seq) * FPGA_SEQ_S
