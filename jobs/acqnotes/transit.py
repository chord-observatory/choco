"""Per-element autocorrelation response to bright-source transits in one acquisition.

For each source transiting inside the acquisition (best-covered transit per source),
reads the autos of a few frequency bands around the transit and reports, per element and
band: the fractional power bump at transit, its significance, and the hour angle of the
peak (E-W beam centre).
"""
import glob
import os

import h5py
import hdf5plugin  # noqa: F401
import numpy as np
from astropy import units as u
from astropy.coordinates import EarthLocation, get_sun
from astropy.time import Time
from astropy.utils import iers

from choco.acqtree import file_time as file_start  # a file's first sample, from its name
from extract import chunk_rows
from choco.observatory import SITE_HEIGHT_M, SITE_LAT_DEG, SITE_LON_DEG
from choco.observatory import SOURCES as OBS_SOURCES

iers.conf.auto_download = False
# Offline: accept the bundled IERS-A table's predictions (UT1-UTC good to 0.1 s;
# astropy 8 refuses them once the table is 30 days old).
iers.conf.auto_max_age = None

LAT, LON = SITE_LAT_DEG, SITE_LON_DEG
SITE = EarthLocation(lat=LAT * u.deg, lon=LON * u.deg, height=SITE_HEIGHT_M * u.m)
# keyed as the acquisition metadata already stores them ("CygA")
SOURCES = {name.replace(" ", ""): OBS_SOURCES[name]
           for name in ("Cyg A", "Cas A", "Tau A", "Vir A")} | {"Sun": None}
BANDS = [(440, 460), (600, 620), (1400, 1420)]     # MHz


BIN_S = 10.0  # one time bin of a file (9.94-9.98 s)
GRID_S = 300.0          # the step of the search for a meridian crossing
DISH_M = 6.0
MIN_COVERAGE = 0.6      # of the window around a transit that the files must cover
FILE_STRIDE = 3         # every third file of the window is read: enough for the fit


def file_span(p):
    """Seconds one file of this acquisition covers: 20 bins (200 s) until 2026-10,
    40 bins (400 s) from 2026-10-10."""
    with h5py.File(p, "r") as f:
        return f["vis"].shape[2] * BIN_S


def src_radec(name, t_unix):
    """(RA, Dec) of *name* in degrees; the Sun's at *t_unix*."""
    if SOURCES[name] is None:
        s = get_sun(Time(t_unix, format="unix"))
        return float(s.ra.deg), float(s.dec.deg)
    return SOURCES[name]


def ha_deg(ra, t_unix):
    """Hour angle of right ascension *ra* at the site, degrees in [-180, 180)."""
    lst = Time(t_unix, format="unix", location=SITE).sidereal_time("apparent").deg
    return (np.asarray(lst) - ra + 180) % 360 - 180


def beam_fwhm_ha(freq_mhz, dec, min_cos=0.0):
    """Width of the primary beam along the transit, in degrees of hour angle:
    1.2 lambda / D on the sky, wider in hour angle by 1/cos(dec).  *min_cos*
    bounds that factor for a source near the pole."""
    return 1.2 * np.degrees(300.0 / freq_mhz / DISH_M) / max(np.cos(np.radians(dec)), min_cos)


def meridian_crossings(ra, t_start, t_end):
    """Unix times in [t_start, t_end) at which *ra* crosses the meridian,
    interpolated on a :data:`GRID_S` grid."""
    grid = np.arange(t_start, t_end, GRID_S)
    h = ha_deg(ra, grid)
    rising = np.where((h[:-1] < 0) & (h[1:] >= 0))[0]
    return [grid[i] + GRID_S * (-h[i]) / (h[i + 1] - h[i]) for i in rising]


def time_axis(f, t_start, n_bins):
    """Unix time of each bin of open file *f*: its own axis when it records one
    (files before 2026-10 hold zeros there), else even bins from *t_start*."""
    if "time_center_t_inst_ns" in f:
        recorded = f["time_center_t_inst_ns"][()].astype(float) / 1e9
        if np.all(recorded > 1e9):
            return recorded
    return t_start + (np.arange(n_bins) + 0.5) * BIN_S


def read_autos(path, chans_by_band):
    """``(times, elements, [|auto| per band])`` of one file; a band's array is
    (channel, element, time)."""
    with h5py.File(path, "r") as f:
        prod = f["index_map/prod"][()]
        auto = np.where(prod["input_a"] == prod["input_b"])[0]
        t = time_axis(f, file_start(path), f["vis"].shape[2])
        return t, prod["input_a"][auto], [np.abs(f["vis"][sl, auto.tolist(), :]) for sl in chans_by_band]


def band_chunks(f):
    """For each of :data:`BANDS`, the slice of the one frequency chunk of ``vis``
    that holds its lowest channel (a chunk holds every product, and reads are
    priced per chunk); None for a band the file does not cover."""
    centre = f["index_map/freq"]["centre"]
    rows = chunk_rows(f["vis"])
    out = []
    for lo, hi in BANDS:
        idx = np.where((centre >= lo) & (centre < hi))[0]
        if idx.size:
            c0 = (int(idx.min()) // rows) * rows
            out.append(slice(c0, c0 + rows))
        else:
            out.append(None)
    return out


def best_transit(name, starts, span):
    """The transit of *name* the files cover best: ``(time, coverage, file
    indices, dec, ra)``, or None without a crossing.  The window is 3.2 beam
    widths at 450 MHz either side, held between 1.6 and 2.6 hours."""
    t_end = starts[-1] + span
    ra, dec = src_radec(name, (starts[0] + t_end) / 2)
    best = None
    for t_transit in meridian_crossings(ra, starts[0], t_end):
        ra, dec = src_radec(name, t_transit)
        half = min(max(3.2 * beam_fwhm_ha(450.0, dec, min_cos=0.2) / 15.0 * 3600, 1.6 * 3600), 2.6 * 3600)
        sel = np.where((starts > t_transit - half - span) & (starts < t_transit + half))[0]
        coverage = len(sel) * span / (2 * half)
        if best is None or coverage > best[1]:
            best = (t_transit, coverage, sel, dec, ra)
    return best


def element_response(h, y, fwhm):
    """One element's response to the transit, from its power *y* (normalized to
    its median) against hour angle *h*: the fractional ``bump`` on source over a
    straight line fitted off source, the off-source ``rms``, and the peak's hour
    angle and width when the bump stands out.  None with too few samples on
    source or on either side."""
    ok = np.isfinite(y)
    on = np.abs(h) < 0.15 * fwhm
    off = (np.abs(h) > 1.5 * fwhm) & (np.abs(h) < 3.5 * fwhm)
    if (ok & on).sum() < 3 or (ok & off & (h < 0)).sum() < 3 or (ok & off & (h > 0)).sum() < 3:
        return None
    baseline = np.polyval(np.polyfit(h[ok & off], y[ok & off], 1), h)
    r = y / baseline - 1
    rms = float(np.nanstd(r[ok & off]))
    bump = float(np.nanmedian(r[ok & on]))
    # peak HA from a log-quadratic fit (a Gaussian) over the upper part of the bump
    ha_peak = fwhm_ha = None
    near = ok & (np.abs(h) < 1.2 * fwhm)
    if bump > 5 * rms and bump > 0.005:
        top = near & (r > 0.4 * np.nanmax(r[near]))
        if top.sum() >= 5:
            q = np.polyfit(h[top], np.log(np.clip(r[top], 1e-6, None)), 2)
            if q[0] < 0:
                ha_peak = float(-q[1] / (2 * q[0]))
                fwhm_ha = float(np.sqrt(-4 * np.log(2) / q[0]))
    return {"bump": bump, "rms": rms, "ha_peak": ha_peak, "fwhm_ha": fwhm_ha}


def analyse(d):
    """The transits of acquisition directory *d*: per source with a covered
    transit, per band and element, :func:`element_response`."""
    acq = os.path.basename(d)
    files = sorted(glob.glob(d + "/*.h5"))
    res = {"acq": acq, "transits": []}
    if not files:
        return res
    starts = np.array([file_start(p) for p in files])
    span = file_span(files[0])
    with h5py.File(files[0], "r") as f:
        chunks = band_chunks(f)
        res["labels_in_file"] = [x.decode() if isinstance(x, bytes) else str(x) for x in f["index_map/label"][()]] \
            if "index_map/label" in f else None
    bands = [(band, chunk) for band, chunk in zip(BANDS, chunks) if chunk is not None]
    for name in SOURCES:
        best = best_transit(name, starts, span)
        if best is None or best[1] < MIN_COVERAGE:
            continue
        t_transit, coverage, sel, dec, ra = best
        times, power = [], [[] for _ in bands]
        elements = None
        for k in sel[::FILE_STRIDE]:
            try:
                t, elements, per_band = read_autos(files[k], [chunk for _, chunk in bands])
            except (OSError, KeyError, ValueError, RuntimeError):
                continue        # a file that does not read (cut short, or of another layout) is left out
            times.append(t)
            for j, p in enumerate(per_band):
                power[j].append(p)
        if not times:
            continue
        h = ha_deg(ra, np.concatenate(times))
        transit = {"source": name, "transit_unix": t_transit, "dec": dec, "coverage": coverage,
                   "elements": elements.tolist(), "bands": []}
        for j, (band, _) in enumerate(bands):
            p = np.concatenate(power[j], axis=2)  # (channel, element, time)
            p = np.where(p > 0, p, np.nan)
            # normalise each channel by its median over time, then median over channels
            with np.errstate(all="ignore"):
                rel = np.nanmedian(p / np.nanmedian(p, axis=2, keepdims=True), axis=0)  # (element, time)
            fwhm = beam_fwhm_ha(0.5 * (band[0] + band[1]), dec, min_cos=0.2)
            transit["bands"].append({"band": band, "fwhm_ha_expected": fwhm,
                                     "rows": [element_response(h, y, fwhm) for y in rel]})
        res["transits"].append(transit)
    return res
