"""The transit and pol-swap measurements, on a small acquisition written here:
four elements over a Tau A transit, the source 0.3 degrees of hour angle late
in every beam, element 3 weak in its cross products."""
import os
from datetime import datetime, timezone

import h5py
import numpy as np
import pytest

import polswap
import transit

HA_OFFSET = 0.3
PAIRS = [(a, b) for a in range(4) for b in range(a, 4)]
N_BINS = 20


def write_file(directory, index, start, ra, dec, rng, with_times):
    t = start + (np.arange(N_BINS) + 0.5) * transit.BIN_S
    h = transit.ha_deg(ra, t)
    freq = np.zeros(64, dtype=[("centre", "f8"), ("width", "f8")])
    freq["centre"] = np.linspace(430.0, 1450.0, 64)
    vis = np.zeros((64, len(PAIRS), N_BINS), np.complex64)
    for c, f_mhz in enumerate(freq["centre"]):
        beam = np.exp(-4 * np.log(2) * ((h - HA_OFFSET) / transit.beam_fwhm_ha(f_mhz, dec)) ** 2)
        for p, (a, b) in enumerate(PAIRS):
            source = 8.0 * beam * (0.25 if 3 in (a, b) and a != b else 1.0)
            vis[c, p] = (100.0 if a == b else 2.0 + 1.0j) + source + rng.normal(0, 0.05, N_BINS)
    stamp = datetime.fromtimestamp(start, timezone.utc)
    with h5py.File(os.path.join(directory, f"vis_{index:06d}_{stamp:%Y%m%d}T_{stamp:%H%M%S}_000000000.h5"), "w") as f:
        f.create_dataset("vis", data=vis, chunks=(16, len(PAIRS), N_BINS))
        f.create_dataset("index_map/freq", data=freq)
        f.create_dataset("index_map/prod", data=np.array(PAIRS, dtype=[("input_a", "u2"), ("input_b", "u2")]))
        if with_times:
            f.create_dataset("time_center_t_inst_ns", data=(t * 1e9).astype("i8"))


@pytest.fixture(scope="module")
def acquisition(tmp_path_factory):
    directory = tmp_path_factory.mktemp("acq") / "acq_20261211_000000_000000000"
    directory.mkdir()
    ra, dec = transit.SOURCES["TauA"]
    h0 = float(transit.ha_deg(ra, 1797000000.0))
    start = float(round(1797000000.0 - h0 * 240.0 / 1.0027379 - 3.3 * 3600))    # the transit is mid-acquisition
    rng = np.random.default_rng(3)
    for k in range(120):
        # half the files record their own time axis, half leave it to the name
        write_file(directory, k, start + k * N_BINS * transit.BIN_S, ra, dec, rng, with_times=bool(k % 2))
    return str(directory)


def test_the_transit_is_found_and_every_element_peaks_where_the_source_was_put(acquisition):
    res = transit.analyse(acquisition)
    assert [t["source"] for t in res["transits"]] == ["TauA"]
    found = res["transits"][0]
    ra, _dec = transit.SOURCES["TauA"]
    assert abs(float(transit.ha_deg(ra, found["transit_unix"]))) < 0.01
    assert found["coverage"] > 0.9 and found["elements"] == [0, 1, 2, 3]
    assert [b["band"] for b in found["bands"]] == [tuple(b) for b in transit.BANDS]
    assert None not in found["bands"][0]["rows"]
    for band in found["bands"]:
        # a narrow beam can pass between the files read (one in three): no row then
        for row in filter(None, band["rows"]):
            assert row["bump"] == pytest.approx(0.08, abs=0.01)          # 8 on 100
            assert row["ha_peak"] == pytest.approx(HA_OFFSET, abs=0.02)
            # the chunk read spans many beam widths here (64 channels over the band), so only roughly
            assert 0.4 * band["fwhm_ha_expected"] < row["fwhm_ha"] < 1.5 * band["fwhm_ha_expected"]


def test_a_transit_the_files_do_not_cover_is_left_out(acquisition, tmp_path):
    short = tmp_path / "acq_20261211_000000_000000000"
    short.mkdir()
    for name in sorted(os.listdir(acquisition))[:20]:       # the first hour: no transit in it
        os.symlink(os.path.join(acquisition, name), short / name)
    assert transit.analyse(str(short))["transits"] == []
    assert polswap.analyse(str(short))["result"] is None


def test_polswap_measures_every_product_on_and_off_source(acquisition):
    res = polswap.analyse(acquisition)
    assert [r["source"] for r in res["results"]] == ["TauA"] and res["result"] is res["results"][0]
    r = res["result"]
    pairs = list(zip(r["prod_a"], r["prod_b"]))
    assert pairs == PAIRS
    for (a, b), on, off in zip(pairs, r["amp_on"], r["amp_off"]):
        assert off < 0.2                                     # the stationary term is taken out
        assert on == pytest.approx(2.0 if 3 in (a, b) and a != b else 8.0, rel=0.2)


def test_meridian_crossings_are_one_a_sidereal_day():
    crossings = transit.meridian_crossings(83.6, 1797000000.0, 1797000000.0 + 2.5 * 86400)
    assert len(crossings) in (2, 3)
    assert np.diff(crossings) == pytest.approx(86164.1, abs=1.0)
