"""choco.tracking: the targets file, when a target transits, how many
beams a list needs and which beam a target gets."""

import pytest

from choco import tracking
from choco.tracking import SIDEREAL_DAY_S, TICK_S

NOW = 1796100000.0          # 2026-12-01


def target(name="Tau A", ra=83.63308, dec=22.0145, half=10.0, enabled=True, write=True,
           sum_bins=1, truncation=0.1):
    return {"name": name, "ra_deg": ra, "dec_deg": dec, "half_window_min": half,
            "enabled": enabled, "write": write, "sum_bins": sum_bins, "truncation": truncation}


def spaced(n, minutes, half=10.0, ra0=100.0):
    """*n* targets whose transits follow each other by *minutes*."""
    return [target(f"t{i}", (ra0 + i * minutes / 4) % 360, 20.0, half) for i in range(n)]


class TestAngles:
    @pytest.mark.parametrize("text,hours,want", [
        ("83.633", True, 83.633), ("05:34:31.9", True, 83.632917),
        ("05h34m31.9s", True, 83.632917), ("+22 00 52", False, 22.014444),
        ("-00:30:00", False, -0.5), ("22d00m52s", False, 22.014444)])
    def test_reads(self, text, hours, want):
        assert tracking.parse_angle(text, hours=hours) == pytest.approx(want, abs=1e-6)

    @pytest.mark.parametrize("text", ["", "five", "05:61:00", "05:00:60", "nan", "inf", "1:2"])
    def test_refuses(self, text):
        with pytest.raises(ValueError):
            tracking.parse_angle(text, hours=True)


class TestTargets:
    def test_a_form_row_is_normalised(self):
        t = tracking.check_target({"name": " Crab ", "ra_deg": "05:34:31.9",
                                   "dec_deg": "+22:00:52", "half_window_min": "15"})
        assert t == {"name": "Crab", "ra_deg": 83.632917, "dec_deg": 22.014444,
                     "half_window_min": 15.0, "enabled": True, "write": True, "sum_bins": 1,
                     "truncation": 0.1}

    @pytest.mark.parametrize("change", [
        {"name": ""}, {"name": "a/b"}, {"name": "x" * 33}, {"name": "<b>"},
        {"ra_deg": 360}, {"ra_deg": -1}, {"dec_deg": 91}, {"dec_deg": "north"},
        {"half_window_min": 0}, {"half_window_min": 721}, {"half_window_min": "long"},
        {"enabled": "yes"}])
    def test_refuses(self, change):
        with pytest.raises(ValueError):
            tracking.check_target({**target(), **change})

    def test_round_trip_and_no_file(self, tmp_path):
        path = tmp_path / "tracking" / tracking.TARGETS_NAME
        assert tracking.read_targets(path) == []
        tracking.write_targets(path, [target(), target("B", 10, -5, 30, False)])
        assert tracking.read_targets(path) == [target(), target("B", 10, -5, 30, False)]
        assert path.read_text().startswith("# The tracking beams' targets")

    def test_a_name_twice_or_a_bad_file_is_refused(self, tmp_path):
        with pytest.raises(ValueError, match="twice"):
            tracking.check_targets([target(), target()])
        path = tmp_path / tracking.TARGETS_NAME
        for text in ("targets: [", "- a list", "targets: {a: 1}", "targets: [{name: x}]"):
            path.write_text(text)
            with pytest.raises(ValueError, match=path.name):
                tracking.read_targets(path)


class TestTransit:
    def test_tau_a(self):
        # 2026-12-01 23:33:52 UTC by astropy (CIRS RA against the Earth
        # rotation angle at the site's longitude); the job's suite checks
        # the same against astropy itself
        assert tracking.next_transit(target(), NOW) == pytest.approx(NOW + 15220.5, abs=5)

    def test_once_a_sidereal_day(self):
        first = tracking.next_transit(target(), NOW)
        assert first >= NOW
        assert tracking.next_transit(target(), first + 1) == pytest.approx(
            first + SIDEREAL_DAY_S, abs=0.1)

    def test_window_and_its_lead(self):
        t = target()
        transit = tracking.next_transit(t, NOW)
        assert tracking.window(t, NOW) == pytest.approx((transit - 600, transit + 600))
        assert not tracking.is_open(t, transit - 600 - TICK_S - 1)
        assert tracking.is_open(t, transit - 600 - TICK_S + 1)
        assert tracking.is_open(t, transit + 599)
        assert not tracking.is_open(t, transit + 601)
        # past its end, the window is the next day's
        assert tracking.window(t, transit + 601)[0] == pytest.approx(
            transit + SIDEREAL_DAY_S - 600, abs=0.1)

    def test_windows_in_a_span(self):
        t = target()
        got = tracking.windows(t, NOW, NOW + 2 * 86400)
        assert len(got) == 2 or len(got) == 3
        assert got[1][0] - got[0][0] == pytest.approx(SIDEREAL_DAY_S, abs=0.1)
        assert tracking.windows(target(half=720), NOW, NOW + 10) == [(NOW, NOW + 10)]
        assert tracking.is_open(target(half=720), NOW)


class TestOccupancy:
    def test_counts_the_lead(self):
        # 20 min windows with a minute's lead, transits 2 min apart: 11 at once
        assert tracking.occupancy(spaced(20, 2), NOW)[0] == 11
        # further apart than the 21 min (RA steps are sidereal minutes), none meet
        assert tracking.occupancy(spaced(5, 21.2), NOW)[0] == 1
        assert tracking.occupancy(spaced(5, 20.9), NOW)[0] == 2

    def test_the_same_whenever_it_is_asked(self):
        ts = spaced(4, 10, ra0=355.0)
        for now in (NOW, NOW + 20000, NOW + 40000, NOW + 80000):
            count, names = tracking.occupancy(ts, now)
            assert count == 3 and len(names) == 3

    def test_disabled_and_always_on(self):
        ts = spaced(3, 1) + [target("off", 100.0, 20.0, enabled=False),
                             target("ever", 250.0, 20.0, half=720)]
        count, names = tracking.occupancy(ts, NOW)
        assert count == 4 and "ever" in names and "off" not in names

    def test_refusal_names_the_targets(self):
        assert tracking.refusal(spaced(16, 0.5), NOW) is None
        message = tracking.refusal(spaced(17, 0.5), NOW)
        assert message.startswith("17 windows") and "16 beams" in message and "t16" in message
        assert tracking.refusal(spaced(3, 1), NOW, num=2) is not None


class TestAssign:
    def test_keeps_a_beam_and_fills_the_lowest(self):
        assert tracking.assign({"a": 3, "b": 0}, ["b", "c", "d"], 4) == (
            {"b": 0, "c": 1, "d": 2}, [])

    def test_none_left(self):
        slots, left = tracking.assign({}, ["a", "b", "c"], 2)
        assert slots == {"a": 0, "b": 1} and left == ["c"]

    def test_a_beam_out_of_range_is_not_kept(self):
        assert tracking.assign({"a": 16, "b": -1}, ["a", "b"], 16) == ({"a": 0, "b": 1}, [])

    def test_a_day_of_windows_never_runs_out(self):
        """Any list the refusal passes runs, minute by minute, on 16 beams."""
        ts = spaced(40, 1.5) + spaced(30, 7, half=45, ra0=300.0)
        ts = [dict(t, name=f"n{i}") for i, t in enumerate(ts)]
        assert tracking.refusal(ts, NOW) is None
        held: dict = {}
        most = 0
        for k in range(int(SIDEREAL_DAY_S // TICK_S) + 30):
            now = NOW + k * TICK_S
            opened = sorted((t["name"] for t in ts if tracking.is_open(t, now)))
            new, left = tracking.assign(held, opened)
            assert not left
            assert all(new[n] == held[n] for n in new if n in held)
            assert len(set(new.values())) == len(new)
            held, most = new, max(most, len(new))
        # the sweep also counts a meeting shorter than a tick, which no run sees
        assert 10 < most <= tracking.occupancy(ts, NOW)[0] <= tracking.NUM_BEAMS


class TestPage:
    def test_rows(self):
        ts = [target(), target("late", 200.0, 10.0), target("off", 90.0, 20.0, enabled=False)]
        transit = tracking.next_transit(ts[0], NOW)
        rows = tracking.rows(ts, transit, {"Tau A": 5, "late": 2})
        tau = next(r for r in rows if r["name"] == "Tau A")
        assert tau["open"] and tau["slot"] == 5
        late = next(r for r in rows if r["name"] == "late")
        assert not late["open"] and late["slot"] is None
        assert [r["transit"] for r in rows] == sorted(r["transit"] for r in rows)

    def test_timeline(self):
        ts = spaced(3, 5) + [target("off", 90.0, 20.0, enabled=False)]
        tl = tracking.timeline(ts, NOW)
        assert [lane["label"] for lane in tl["lanes"]] != [] and len(tl["lanes"]) == 3
        assert all(lane["bars"] for lane in tl["lanes"])
        assert max(u["count"] for u in tl["use"]) == 3
        assert all(u["kind"] == "some" for u in tl["use"])
        assert tl["gutter"] <= tl["now_x"] <= tl["plot_x1"]
        marks = {m["label"]: m["x"] for m in tl["marks"]}
        assert set(marks) == {"Tau A", "Vir A", "Cyg A", "Cas A"}
        assert all(tl["gutter"] <= x <= tl["plot_x1"] for x in marks.values())
        assert tracking.timeline([], NOW)["lanes"] == []
        full = tracking.timeline(spaced(3, 5), NOW, num=3)
        assert any(u["kind"] == "full" for u in full["use"])


class TestOutput:
    def test_defaults_and_refusals(self):
        raw = {"name": "A", "ra_deg": 1, "dec_deg": 2}
        assert tracking.check_target({**raw, "sum_bins": "32", "truncation": "0"})["sum_bins"] == 32
        assert tracking.check_target({**raw, "sum_bins": 32768})["sum_bins"] == 32768
        for bad in ({"sum_bins": 0}, {"sum_bins": 32769}, {"sum_bins": "x"},
                    {"truncation": -0.1}, {"truncation": 3}, {"write": "yes"}):
            with pytest.raises(ValueError):
                tracking.check_target({**raw, **bad})

    def test_rate(self):
        # 7424 channels, 4 products, int32, every 1.31072 ms
        sent, disk = tracking.output_rate(target())
        assert sent == pytest.approx(7424 * 16 / 1.31072e-3)
        assert 0.1 * sent < disk < 0.3 * sent
        slow, slow_disk = tracking.output_rate(target(sum_bins=32))
        assert slow == pytest.approx(sent / 32) and slow_disk < slow
        # a coarser truncation is smaller, and nothing is written with write off
        assert tracking.output_rate(target(sum_bins=32, truncation=1.0))[1] < slow_disk
        assert tracking.output_rate(target(write=False)) == (0.0, 0.0)
        assert tracking.fmt_cadence(tracking.cadence_s(target(sum_bins=32))) == "41.9 ms"
        assert tracking.fmt_per_min(sent) == "5.44 GB/min"


def fixed(name="fence 0", ha=0.0, dec=22.0, enabled=True, write=True):
    return {"name": name, "kind": "fixed", "ha_deg": ha, "dec_deg": dec, "enabled": enabled,
            "write": write, "sum_bins": 32, "truncation": 0.1}


class TestFixedPointings:
    def test_a_form_row_is_normalised(self):
        t = tracking.check_target({"name": " fence 0 ", "kind": "fixed", "ha_deg": "0",
                                   "dec_deg": "+22:00:00"})
        assert t == fixed()
        assert tracking.check_targets([t, target()])[0] == t

    @pytest.mark.parametrize("raw", [
        {"ha_deg": 200, "dec_deg": 22}, {"ha_deg": 0, "dec_deg": 95},
        {"ha_deg": 0, "dec_deg": -45},            # below the site's horizon
        {"ha_deg": 120, "dec_deg": 0},
        {"ha_deg": 0}, {"kind": "drift", "ha_deg": 0, "dec_deg": 22}])
    def test_refuses(self, raw):
        with pytest.raises(ValueError):
            tracking.check_target({"name": "F", "kind": "fixed", **raw})

    def test_azimuth_and_elevation(self):
        lat = tracking.SITE_LAT_DEG
        # on the meridian: due south below the zenith's declination, due north above it
        assert tracking.az_el(fixed(dec=22.0)) == pytest.approx((180.0, 90 - lat + 22.0), abs=1e-5)
        assert tracking.az_el(fixed(dec=80.0)) == pytest.approx((0.0, 90 + lat - 80.0), abs=1e-5)
        assert tracking.az_el(fixed(dec=lat))[1] == pytest.approx(90.0, abs=1e-4)
        # west of the meridian the azimuth is past south, and lower
        az, el = tracking.az_el(fixed(ha=15.0, dec=22.0))
        assert 180 < az < 270 and el < 90 - lat + 22.0
        east = tracking.az_el(fixed(ha=-15.0, dec=22.0))
        assert east == pytest.approx((360 - az, el), abs=1e-5)

    def test_it_holds_a_beam_all_the_time(self):
        f = fixed()
        assert tracking.always_on(f) and tracking.is_open(f, NOW)
        assert tracking.windows(f, NOW, NOW + 100) == [(NOW, NOW + 100)]
        count, names = tracking.occupancy([f, fixed("fence 1", dec=30.0), target()], NOW)
        assert count == 3 and "fence 0" in names
        assert tracking.refusal([fixed(f"f{i}", dec=10.0 + i) for i in range(17)], NOW)

    def test_the_page_rows_and_timeline(self):
        row = tracking.rows([fixed(), target()], NOW, {"fence 0": 3})[0]
        assert row["fixed"] and row["open"] and row["slot"] == 3
        assert row["az_el"] == tracking.az_el(fixed())
        lanes = tracking.timeline([fixed(), target()], NOW)["lanes"]
        assert {lane["label"] for lane in lanes} == {"fence 0", "Tau A"}
