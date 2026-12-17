"""Cross-pol vs co-pol transit amplitude per element pair at a bright transit.

For the best-covered transit of each bright source in an acquisition, reads all products of
one frequency chunk (16 channels) near 610 MHz, subtracts the stationary (crosstalk) term estimated off
source, and records the median |V - c| on source for every product.  A dish whose X and Y
feeds are swapped relative to the array shows cross-pol (X_i Y_j) amplitudes larger than
co-pol (X_i X_j) ones.
"""
import glob
import os

import h5py
import hdf5plugin  # noqa: F401
import numpy as np

from extract import chunk_rows
from transit import GRID_S, beam_fwhm_ha, file_span, file_start, ha_deg, meridian_crossings, src_radec, time_axis

FC = 610.0              # MHz: the chunk read is the one that holds this frequency
MIN_COVERAGE = 0.7      # of the window around the transit that the files must cover


def run(d, source):
    """The on-source and off-source amplitude of every product at the transit of
    *source* the files of *d* cover best; None without a covered transit."""
    files = sorted(glob.glob(os.path.join(d, "*.h5")))
    if not files:
        return None
    starts = np.array([file_start(p) for p in files])
    span = file_span(files[0])
    t_end = starts[-1] + span
    grid = np.arange(starts[0], t_end, GRID_S)
    ra, dec = src_radec(source, grid[len(grid) // 2])       # mid-acquisition: the Sun moves
    fwhm = beam_fwhm_ha(FC, dec)
    half = 2.6 * fwhm / 15 * 3600       # seconds: the window is 2.6 beam widths either side
    best = None
    for t_transit in meridian_crossings(ra, starts[0], t_end):
        sel = np.where((starts > t_transit - half - span) & (starts < t_transit + half))[0]
        coverage = len(sel) * span / (2 * half)
        if best is None or coverage > best[1]:
            best = (t_transit, coverage, sel)
    if best is None or best[1] < MIN_COVERAGE:
        return None
    t_transit, coverage, sel = best
    ra, dec = src_radec(source, t_transit)
    with h5py.File(files[sel[0]], "r") as f:
        rows = chunk_rows(f["vis"])                   # one chunk: it holds every product
        c0 = (int(np.searchsorted(f["index_map/freq"]["centre"], FC)) // rows) * rows
        prod = f["index_map/prod"][()]
    blocks, times = [], []
    for k in sel:
        if abs(ha_deg(ra, starts[k] + span / 2)) > 0.6 * fwhm and (k % 2):
            continue  # off-source: every other file is enough
        with h5py.File(files[k], "r") as f:
            v = f["vis"][c0:c0 + rows, :, :]
            times.append(time_axis(f, starts[k], v.shape[2]))
        blocks.append(v)
    v = np.concatenate(blocks, axis=2)  # (channel, product, time)
    h = ha_deg(ra, np.concatenate(times))
    on = np.abs(h) < 0.25 * fwhm
    off = (np.abs(h) > 1.4 * fwhm) & (np.abs(h) < 2.6 * fwhm)
    if on.sum() < 3 or off.sum() < 6:
        return None
    v = np.where(np.isfinite(v), v, np.nan)
    # the stationary term (crosstalk), which the source does not make: the off-source median
    stationary = np.nanmedian(v[:, :, off].real, axis=2) + 1j * np.nanmedian(v[:, :, off].imag, axis=2)
    amp_on = np.nanmedian(np.abs(v[:, :, on] - stationary[:, :, None]), axis=2)  # (channel, product)
    amp_off = np.nanmedian(np.abs(v[:, :, off] - stationary[:, :, None]), axis=2)
    return {"source": source, "transit_unix": t_transit, "coverage": coverage,
            "prod_a": prod["input_a"].tolist(), "prod_b": prod["input_b"].tolist(),
            "amp_on": np.nanmedian(amp_on, axis=0).tolist(), "amp_off": np.nanmedian(amp_off, axis=0).tolist()}



def analyse(d):
    """Every bright transit with coverage, the in-beam source first.  With mixed pointing
    each source is in the beam of only some dishes (2026-10-18: rows A-B on Cyg A, the
    others on Tau A), so one transit cannot check them all.  ``result`` is the first, as
    before."""
    acq = os.path.basename(d)
    # before the summer re-pointing the dishes looked near Dec +20, where the Sun is the
    # bright in-beam source; afterwards Cyg A is
    order = ("Sun", "CygA", "TauA") if acq < "acq_20260601" else ("CygA", "TauA", "Sun")
    results = [r for r in (run(d, s) for s in order) if r]
    return {"acq": acq, "result": results[0] if results else None, "results": results}
