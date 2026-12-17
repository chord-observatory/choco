"""A triggered dump of kotekan's baseband beams, read back (jobs only).

numpy: never imported by the web process.  A dump request with
``beamformed`` makes kotekan's ``basebandBeamReadout`` send the formed
beams in place of the inputs, and the receiver writes them like a raw
dump:
``<root>/baseband_raw_<event_id>/baseband_<event_id>_<freq_id>.data``
(``recv_baseband.j2``: the root is ``beams/triggered``).  A file is a
row of frames.  Each frame is kotekan's ``BasebandMetadata`` and then
one beam of one frequency for up to ``SAMPLES`` samples, int8
``[polarization][sample][(real, imaginary)]``.  The metadata says which
frequency (``freq_id``) and which beam (``beam``, stored plus 1) a frame
is.

A file holds one frequency, or with the writer's
``frequencies_per_file`` a block of them, named for the first: one file
per event when the block is the whole band.  Its frames are in the
order the receiver got them, with frequencies and beams interleaved.

The receiver keeps a lock file ``.<name without .data>.lock`` beside a
file while it writes it: a file is complete once its lock file is gone,
and the lock file stays when a write failed.  A file still being
written can have frames that are not there yet, zero-filled.

The dump is best effort: samples that had left kotekan's ring are not
in the file.  :func:`open_file` lists a file's frequencies, and
:func:`read_frequency` returns every beam of one of them on one sample
axis and marks the samples that the file has.

``python -m choco.beamdump <dump directory>`` prints what a dump holds.
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np

from .acqtree import COARSE_CHANNEL_MHZ, RAW_DUMP_FILE_RE
from .observatory import SAMPLE_S

#: kotekan's BasebandMetadata, the head of every frame.
HDR = np.dtype([("event_id", "<u8"), ("freq_id", "<u8"), ("event_start_fpga", "<u8"),
                ("event_end_fpga", "<u8"), ("time0_fpga", "<u8"), ("time0_ctime", "<f8"),
                ("time0_ctime_offset", "<f8"), ("first_packet_recv_time", "<f8"),
                ("frame_fpga_seq", "<i8"), ("valid_to", "<i8"), ("fpga0_ns", "<u8"),
                ("num_elements", "<i4"), ("beam_plus_one", "<i4")])
#: Samples in a frame (``bb_dump_samples_per_frame``), and the bytes of a
#: sample: two polarizations, real and imaginary.  Dumps written before
#: 2026-12-15 have 8192.
SAMPLES = 1024
SAMPLE_BYTES = 4
#: A frame of a raw dump (the inputs, ``baseband_raw/``): the same head,
#: then 4096 samples of 128 inputs, a byte each: int4 + int4 with an
#: offset of 8, so a byte 0x00 is a flagged sample.
RAW_SAMPLES, RAW_INPUTS = 4096, 128
RAW_FRAME_BYTES = HDR.itemsize + RAW_SAMPLES * RAW_INPUTS


#: A frame as kotekan's ``BasebandWriter`` appends it.
FRAME = np.dtype([("meta", HDR), ("data", "i1", (2, SAMPLES, 2))])


def open_file(path) -> dict:
    """One file of a beam dump: what it holds, before its samples are
    read.

    Returns ``path``, ``event_id``, ``freq_ids`` (the frequencies of the
    file, ascending), ``complete`` (False while the file has a lock
    file), and for :func:`read_frequency` ``meta`` (the metadata of
    every frame written, in file order), ``rows`` (their places in the
    file) and ``frames`` (the frames, memory-mapped).  A frame that is
    all zeros, not written yet, is left out.

    Raises ``ValueError`` for a file without a frame written, or one
    that is not a beam dump (a raw dump has ``num_elements`` inputs and
    no beam), or whose frames disagree about the event.
    """
    path = Path(path)
    n = path.stat().st_size // FRAME.itemsize
    frames = np.memmap(path, FRAME, "r", shape=(n,)) if n else None
    meta = np.array(frames["meta"]) if n else np.zeros(0, HDR)
    # a written frame has num_elements set; a hole of a file being written is zeros
    rows = np.flatnonzero(meta["num_elements"] != 0)
    if rows.size == 0:
        raise ValueError(f"{path}: no frame written")
    h = meta[rows]
    if (h["num_elements"] != SAMPLE_BYTES).any() or (h["beam_plus_one"] < 1).any():
        raise ValueError(f"{path}: not a dump of beams (num_elements "
                         f"{int(h['num_elements'][0])}, beam {int(h['beam_plus_one'][0]) - 1})")
    if (h["event_id"] != h["event_id"][0]).any():
        raise ValueError(f"{path}: frames of more than one event_id")
    if (h["valid_to"] < 0).any() or (h["valid_to"] > SAMPLES).any():
        raise ValueError(f"{path}: a frame's valid_to is outside 0..{SAMPLES}")
    return {"path": path, "event_id": int(h["event_id"][0]),
            "freq_ids": sorted(int(f) for f in set(h["freq_id"])),
            "complete": not lock_file(path).exists(),
            "meta": h, "rows": rows, "frames": frames}


def lock_file(path) -> Path:
    """The lock file the receiver keeps beside a file it writes."""
    path = Path(path)
    return path.with_name(f".{path.name.removesuffix('.data')}.lock")


def read_frequency(opened: dict, freq_id: int) -> dict:
    """One frequency of a file that :func:`open_file` opened.

    Returns ``freq_id``, ``freq_mhz``, ``event_id``, the request's span
    ``event_start_fpga`` and ``event_end_fpga`` (sample numbers),
    ``seq0`` (the sample number of index 0 of the sample axis),
    ``t0_unix`` (its time), ``beams`` (the beam numbers, ascending),
    ``voltage`` (complex64 ``[beam][polarization][sample]``, 0 where the
    file has no sample) and ``valid`` (bool ``[beam][sample]``).

    Raises ``ValueError`` for a frequency the file does not have.
    """
    mine = np.flatnonzero(opened["meta"]["freq_id"] == freq_id)
    if mine.size == 0:
        raise ValueError(f"{opened['path']}: no frame of freq_id {freq_id}")
    h = opened["meta"][mine]
    rows = opened["rows"][mine]
    beams = sorted(int(b) for b in set(h["beam_plus_one"] - 1))
    row = {b: i for i, b in enumerate(beams)}
    seq0 = int(h["frame_fpga_seq"].min())
    nt = int((h["frame_fpga_seq"] + h["valid_to"]).max()) - seq0
    voltage = np.zeros((len(beams), 2, nt), np.complex64)
    valid = np.zeros((len(beams), nt), bool)
    for i, at in enumerate(rows):
        v = int(h["valid_to"][i])
        off = int(h["frame_fpga_seq"][i]) - seq0
        b = row[int(h["beam_plus_one"][i]) - 1]
        data = opened["frames"]["data"][at]
        voltage[b, :, off: off + v] = data[:, :v, 0] + 1j * data[:, :v, 1]
        valid[b, off: off + v] = True
    return {
        "freq_id": freq_id, "freq_mhz": freq_id * COARSE_CHANNEL_MHZ,
        "event_id": opened["event_id"],
        "event_start_fpga": int(h["event_start_fpga"][0]),
        "event_end_fpga": int(h["event_end_fpga"][0]),
        "seq0": seq0,
        "t0_unix": float(h["time0_ctime"][0]) + (seq0 - int(h["time0_fpga"][0])) * SAMPLE_S,
        "beams": beams, "voltage": voltage, "valid": valid,
    }


def dump_files(directory) -> list[Path]:
    """The files of a dump directory, by name."""
    return sorted(p for p in Path(directory).iterdir()
                  if RAW_DUMP_FILE_RE.match(p.name) and p.is_file())


def summarize(dump: dict) -> dict:
    """What one frequency holds, per beam: the share of the requested span
    that is there (``complete``), the rms of each polarization over the
    valid samples (real and imaginary together, in int8 counts) and the
    share of values at the int8 limits (``clipped``)."""
    asked = dump["event_end_fpga"] - dump["event_start_fpga"]
    out = {}
    for i, beam in enumerate(dump["beams"]):
        ok = dump["valid"][i]
        v = dump["voltage"][i][:, ok]
        count = max(v.shape[1], 1)
        rms = np.sqrt((np.abs(v) ** 2).sum(axis=1) / (2 * count))
        clipped = ((np.abs(v.real) >= 127) | (np.abs(v.imag) >= 127)).mean() if v.size else 0.0
        out[beam] = {"complete": float(ok.sum() / asked) if asked > 0 else 0.0,
                     "rms": [round(float(x), 2) for x in rms], "clipped": float(clipped)}
    return out


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 1:
        print(__doc__.strip().splitlines()[-1], file=sys.stderr)
        return 1
    files = dump_files(argv[0])
    if not files:
        print(f"{argv[0]}: no dump files", file=sys.stderr)
        return 2
    size = sum(p.stat().st_size for p in files)
    print(f"{argv[0]}: {len(files)} files, {size / 2 ** 30:.2f} GiB")
    bad = 0
    for path in files:
        try:
            opened = open_file(path)
        except (OSError, ValueError) as e:
            print(f"  {e}")
            bad += 1
            continue
        if not opened["complete"]:
            print(f"  {path.name}: still being written, or a write failed (lock file)")
        for freq_id in opened["freq_ids"]:
            dump = read_frequency(opened, freq_id)
            asked = dump["event_end_fpga"] - dump["event_start_fpga"]
            print(f"  freq_id {freq_id} ({dump['freq_mhz']:.2f} MHz): asked for "
                  f"{asked * SAMPLE_S:.3f} s from sample {dump['event_start_fpga']}")
            for beam, s in summarize(dump).items():
                print(f"    beam {beam:2d}: {100 * s['complete']:5.1f} % there, rms X "
                      f"{s['rms'][0]}, Y {s['rms'][1]}, clipped {100 * s['clipped']:.3f} %")
    return 2 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
