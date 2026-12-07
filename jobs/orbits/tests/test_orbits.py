"""The orbits job: what is asked and when, what is archived, and the archive's reader."""

import gzip
import io
import json
import urllib.error
import zipfile
from email.message import Message

import pytest

import orbit_archive
import orbits

HEADER = ("OBJECT_NAME,OBJECT_ID,EPOCH,MEAN_MOTION,ECCENTRICITY,INCLINATION,RA_OF_ASC_NODE,"
          "ARG_OF_PERICENTER,MEAN_ANOMALY,EPHEMERIS_TYPE,CLASSIFICATION_TYPE,NORAD_CAT_ID,"
          "ELEMENT_SET_NO,REV_AT_EPOCH,BSTAR,MEAN_MOTION_DOT,MEAN_MOTION_DDOT")
T0 = 1796605200.0  # 2026-12-07T01:00:00Z
HOUR = 3600.0


def table(*sets) -> bytes:
    """A CelesTrak-style CSV (CRLF line ends) of ``(catalogue number, epoch)`` sets."""
    rows = [f"SAT-{num},2026-001A,{epoch},15.5,.0001,53.0,10.0,20.0,30.0,0,U,{num},999,100,"
            f".1E-3,.1E-5,0" for num, epoch in sets]
    return ("\r\n".join([HEADER, *rows]) + "\r\n").encode()


def zipped(data: bytes, *more) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        for i, member in enumerate((data, *more)):
            z.writestr(f"omm_data{i or ''}.csv", member)
    return buf.getvalue()


def http_error(code: int, body: bytes = b"") -> urllib.error.HTTPError:
    return urllib.error.HTTPError("https://example.org/x", code, "refused", Message(), io.BytesIO(body))


@pytest.fixture
def cfg(tmp_path):
    path = tmp_path / "orbits.yaml"
    path.write_text(f"""
orbits_dir: {tmp_path / 'archive'}
min_objects: 2
sources:
  active:
    url: https://example.org/active
  all:
    url: https://example.org/all
    min_interval_h: 23
""")
    return orbits.load_config(path)


@pytest.fixture
def replies(monkeypatch):
    """What each URL answers: bytes, or an exception to raise.  ``asked`` lists the fetches."""
    answers, asked = {}, []

    def fetch(url, timeout_s, max_bytes):
        asked.append(url)
        answer = answers[url]
        if isinstance(answer, BaseException):
            raise answer
        return answer

    monkeypatch.setattr(orbits, "fetch", fetch)
    answers["asked"] = asked
    return answers


def state_of(state_dir):
    return json.loads((state_dir / "state.json").read_text())


class TestRun:
    def test_a_fetch_is_archived_as_the_source_sent_it(self, cfg, replies, scratch_state_dir):
        scratch_state_dir.mkdir()
        active = table((900, "2026-12-06T13:58:02.220096"), (25544, "2026-12-06T20:00:00"))
        replies["https://example.org/active"] = active
        replies["https://example.org/all"] = zipped(table((1, "2026-12-05T00:00:00"), (2, "2026-12-05T00:00:00")))
        rc, facts = orbits.run(cfg, scratch_state_dir, now=T0)
        assert rc == 0
        assert facts["fetched"] == ["active", "all"] and facts["objects"] == {"active": 2, "all": 2}
        path = orbit_archive.fetch_path(cfg["orbits_dir"], "active", T0)
        assert path.name == "active_20261207T010000Z.csv.gz" and path.parent.name == "2026"
        assert gzip.decompress(path.read_bytes()) == active
        assert [p for _, p in orbit_archive.fetches(cfg["orbits_dir"], "all")] == [
            orbit_archive.fetch_path(cfg["orbits_dir"], "all", T0)]

    def test_a_source_is_not_asked_again_inside_its_interval(self, cfg, replies, scratch_state_dir):
        scratch_state_dir.mkdir()
        replies["https://example.org/active"] = table((1, "2026-12-06T00:00:00"), (2, "2026-12-06T00:00:00"))
        replies["https://example.org/all"] = zipped(table((1, "2026-12-05T00:00:00"), (2, "2026-12-05T00:00:00")))
        orbits.run(cfg, scratch_state_dir, now=T0)
        del replies["asked"][:]
        rc, facts = orbits.run(cfg, scratch_state_dir, now=T0 + 6 * HOUR)
        assert rc == 0 and replies["asked"] == [] and facts["skipped"] == ["active", "all"]
        rc, facts = orbits.run(cfg, scratch_state_dir, now=T0 + 8 * HOUR)
        assert replies["asked"] == ["https://example.org/active"] and facts["skipped"] == ["all"]

    def test_a_refused_source_degrades_the_run_and_waits_its_interval(self, cfg, replies, scratch_state_dir):
        scratch_state_dir.mkdir()
        replies["https://example.org/active"] = http_error(403, b"GP data has not updated\x00 since\nyour last download")
        replies["https://example.org/all"] = zipped(table((1, "2026-12-05T00:00:00"), (2, "2026-12-05T00:00:00")))
        rc, facts = orbits.run(cfg, scratch_state_dir, now=T0)
        assert rc == 2 and facts["fetched"] == ["all"]
        assert facts["degraded"] == ["active: HTTP 403: GP data has not updated since your last download"]
        assert not orbit_archive.fetches(cfg["orbits_dir"], "active")
        del replies["asked"][:]
        orbits.run(cfg, scratch_state_dir, now=T0 + HOUR)
        assert replies["asked"] == []

    @pytest.mark.parametrize("body, why", [
        (table((1, "2026-12-06T00:00:00")), "fewer than min_objects"),
        (b"<html>blocked</html>", "no NORAD_CAT_ID or EPOCH column"),
        (b"\xff\xfe", "not UTF-8"),
        (zipped(table((1, "x"), (2, "x")), b"second"), "zip holds 2 members"),
        (b"PK\x03\x04 not a zip", "bad zip"),
    ])
    def test_a_reply_that_is_not_a_table_is_not_archived(self, cfg, replies, scratch_state_dir, body, why):
        scratch_state_dir.mkdir()
        replies["https://example.org/active"] = body
        replies["https://example.org/all"] = OSError("unreachable")
        rc, facts = orbits.run(cfg, scratch_state_dir, now=T0)
        assert rc == 2 and why in facts["degraded"][0] and "unreachable" in facts["degraded"][1]
        assert not orbit_archive.fetches(cfg["orbits_dir"], "active")

    def test_an_unchanged_reply_is_not_written_twice(self, cfg, replies, scratch_state_dir):
        scratch_state_dir.mkdir()
        replies["https://example.org/active"] = table((1, "2026-12-06T00:00:00"), (2, "2026-12-06T00:00:00"))
        replies["https://example.org/all"] = OSError("unreachable")
        orbits.run(cfg, scratch_state_dir, now=T0)
        orbits.run(cfg, scratch_state_dir, now=T0 + 8 * HOUR)
        assert len(orbit_archive.fetches(cfg["orbits_dir"], "active")) == 1
        entry = state_of(scratch_state_dir)["active"]
        assert entry["unchanged"] is True and entry["last_ok"] == T0 + 8 * HOUR
        replies["https://example.org/active"] = table((1, "2026-12-07T00:00:00"), (2, "2026-12-07T00:00:00"))
        orbits.run(cfg, scratch_state_dir, now=T0 + 16 * HOUR)
        assert len(orbit_archive.fetches(cfg["orbits_dir"], "active")) == 2
        assert "unchanged" not in state_of(scratch_state_dir)["active"]

    def test_the_attempt_is_recorded_before_the_request(self, cfg, replies, scratch_state_dir, monkeypatch):
        scratch_state_dir.mkdir()
        seen = {}

        def fetch(url, timeout_s, max_bytes):
            seen[url] = state_of(scratch_state_dir)
            raise KeyboardInterrupt

        monkeypatch.setattr(orbits, "fetch", fetch)
        with pytest.raises(KeyboardInterrupt):
            orbits.run(cfg, scratch_state_dir, now=T0)
        assert seen["https://example.org/active"]["active"]["last_attempt"] == T0
        del replies["asked"][:]
        monkeypatch.setattr(orbits, "fetch", lambda *a: replies["asked"].append(a[0]) or b"")
        orbits.run(cfg, scratch_state_dir, now=T0 + HOUR)
        assert replies["asked"] == ["https://example.org/all"]

    def test_an_archive_that_cannot_be_written_is_not_asked_for(self, cfg, replies, scratch_state_dir):
        scratch_state_dir.mkdir()
        orbits.Path(cfg["orbits_dir"]).write_text("a file where the archive should be")
        rc, facts = orbits.run(cfg, scratch_state_dir, now=T0)
        assert rc == 2 and replies["asked"] == []
        assert all("not asked" in why for why in facts["degraded"])
        assert not (scratch_state_dir / "state.json").exists()

    def test_a_dry_run_asks_nothing(self, cfg, replies, scratch_state_dir):
        scratch_state_dir.mkdir()
        rc, facts = orbits.run(cfg, scratch_state_dir, dry_run=True, now=T0)
        assert rc == 0 and facts == {"due": ["active", "all"], "skipped": [], "would_expire": 0}
        assert replies["asked"] == [] and not (scratch_state_dir / "state.json").exists()

    def test_an_unreadable_state_asks_nothing(self, cfg, replies, scratch_state_dir):
        scratch_state_dir.mkdir()
        (scratch_state_dir / "state.json").write_text("{not json")
        with pytest.raises(orbits.Degraded):
            orbits.run(cfg, scratch_state_dir, now=T0)
        assert replies["asked"] == []


class TestExpire:
    DAY = 86400.0

    def put(self, cfg, source, t):
        path = orbit_archive.fetch_path(cfg["orbits_dir"], source, t)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(gzip.compress(table((1, "2026-12-06T00:00:00"))))
        return path

    def names(self, cfg, source):
        return [p.name for _, p in orbit_archive.fetches(cfg["orbits_dir"], source)]

    def test_nothing_expires_unless_keep_days_is_set(self, cfg):
        self.put(cfg, "active", T0 - 400 * self.DAY)
        self.put(cfg, "active", T0)
        assert orbits.expire(cfg, T0) == (0, [])
        assert len(self.names(cfg, "active")) == 2

    def test_files_older_than_keep_days_go_and_the_rest_stay(self, cfg, replies, scratch_state_dir):
        scratch_state_dir.mkdir()
        cfg["keep_days"] = 30
        old = self.put(cfg, "active", T0 - 400 * self.DAY)       # the only file of 2025
        self.put(cfg, "active", T0 - 31 * self.DAY)
        kept = self.put(cfg, "active", T0 - 29 * self.DAY)
        stray = kept.parent / "notes.txt"
        stray.write_text("not a fetch")
        other = self.put(cfg, "starlink", T0 - 400 * self.DAY)   # not a configured source
        replies["https://example.org/active"] = table((1, "2026-12-06T00:00:00"), (2, "2026-12-06T00:00:00"))
        replies["https://example.org/all"] = OSError("unreachable")
        rc, facts = orbits.run(cfg, scratch_state_dir, now=T0)
        assert facts["expired"] == 2 and facts["fetched"] == ["active"]
        assert self.names(cfg, "active") == [kept.name, "active_20261207T010000Z.csv.gz"]
        assert not old.parent.exists() and stray.exists() and other.exists()

    def test_the_newest_file_of_a_source_stays_whatever_its_age(self, cfg):
        cfg["keep_days"] = 30
        self.put(cfg, "all", T0 - 200 * self.DAY)
        last = self.put(cfg, "all", T0 - 100 * self.DAY)
        assert orbits.expire(cfg, T0) == (1, [])
        assert self.names(cfg, "all") == [last.name]

    def test_a_dry_run_removes_nothing(self, cfg, replies, scratch_state_dir):
        scratch_state_dir.mkdir()
        cfg["keep_days"] = 30
        self.put(cfg, "active", T0 - 60 * self.DAY)
        self.put(cfg, "active", T0 - 50 * self.DAY)
        rc, facts = orbits.run(cfg, scratch_state_dir, dry_run=True, now=T0)
        assert facts["would_expire"] == 1 and len(self.names(cfg, "active")) == 2

    def test_a_file_that_cannot_be_removed_degrades_the_run(self, cfg, monkeypatch):
        cfg["keep_days"] = 30
        self.put(cfg, "active", T0 - 60 * self.DAY)
        self.put(cfg, "active", T0)

        def refuse(self):
            raise PermissionError("read-only")

        monkeypatch.setattr(orbits.Path, "unlink", refuse)
        removed, failures = orbits.expire(cfg, T0)
        assert removed == 0 and "not removed" in failures[0] and len(self.names(cfg, "active")) == 2

    @pytest.mark.parametrize("value", ["0", "0.5", "-3", "true", "'30'"])
    def test_a_bad_keep_days_is_refused(self, tmp_path, value):
        path = tmp_path / "orbits.yaml"
        path.write_text(f"orbits_dir: /x\nkeep_days: {value}\nsources: {{a: {{url: 'https://x/'}}}}")
        with pytest.raises(ValueError, match="keep_days"):
            orbits.load_config(path)


class TestFetch:
    def test_a_gzipped_body_is_bounded_after_decompression(self, monkeypatch):
        class Reply(io.BytesIO):
            headers = {"Content-Encoding": "gzip"}

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

        class Opener:
            def open(self, req, timeout):
                assert req.get_header("User-agent") == orbits.USER_AGENT
                return Reply(gzip.compress(b"x" * 5000))

        monkeypatch.setattr(orbits.urllib.request, "build_opener", lambda *handlers: Opener())
        assert orbits.fetch("https://example.org/x", 1, 5000) == b"x" * 5000
        with pytest.raises(ValueError, match="longer than 4999"):
            orbits.fetch("https://example.org/x", 1, 4999)

    def test_a_redirect_is_not_followed(self):
        assert orbits._NoRedirect().redirect_request(None, None, 301, "Moved", {}, "https://example.org/y") is None


class TestConfig:
    def write(self, tmp_path, text):
        path = tmp_path / "orbits.yaml"
        path.write_text(text)
        return path

    def test_the_example_loads(self):
        cfg = orbits.load_config(orbits.Path(orbits.__file__).parent / "orbits.example.yaml")
        assert list(cfg["sources"]) == ["active", "starlink-supgp", "all-satchecker"]
        assert cfg["sources"]["all-satchecker"]["min_interval_h"] == 23
        assert cfg["sources"]["active"]["min_interval_h"] == 7

    @pytest.mark.parametrize("text, why", [
        ("sources: {a: {url: 'https://x/'}}", "missing config key"),
        ("orbits_dir: /x\nsources: {Active: {url: 'https://x/'}}", "source name"),
        ("orbits_dir: /x\nsources: {../a: {url: 'https://x/'}}", "source name"),
        ("orbits_dir: /x\nsources: {a: {url: 'http://x/'}}", "https://"),
        ("orbits_dir: /x\nsources: {a: {url: 'https://x/', path: /etc}}", "keys"),
        ("orbits_dir: /x\nmin_interval_h: 0\nsources: {a: {url: 'https://x/'}}", "min_interval_h"),
    ])
    def test_a_bad_config_is_refused(self, tmp_path, text, why):
        with pytest.raises(ValueError, match=why):
            orbits.load_config(self.write(tmp_path, text))

    def test_main_reports_a_config_error(self, tmp_path, scratch_state_dir):
        assert orbits.main(["--config", str(self.write(tmp_path, "sources: 3"))]) == 1
        assert json.loads((scratch_state_dir / "run.json").read_text())["status"] == "failed"


class TestArchive:
    def put(self, root, source, t, data):
        path = orbit_archive.fetch_path(root, source, t)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(gzip.compress(data))

    def test_elements_at_takes_the_nearest_epoch_from_the_files_around_a_time(self, tmp_path):
        day = 86400.0
        t = orbit_archive.epoch_unix("2026-12-06T12:00:00")
        self.put(tmp_path, "active", t - day, table((1, "2026-12-05T10:00:00"), (2, "2026-12-01T00:00:00")))
        self.put(tmp_path, "active", t - 2 * HOUR, table((1, "2026-12-06T08:00:00"), (3, "2026-12-06T09:00:00")))
        self.put(tmp_path, "active", t + 6 * HOUR, table((1, "2026-12-06T15:00:00"), (3, "2026-12-06T12:30:00Z")))
        self.put(tmp_path, "active", t + day, table((1, "2026-12-06T12:00:00"), (4, "2026-12-07T00:00:00")))
        got = orbit_archive.elements_at(tmp_path, "active", t)
        assert {k: v["EPOCH"] for k, v in got.items()} == {1: "2026-12-06T15:00:00", 3: "2026-12-06T12:30:00Z"}
        assert got[1]["OBJECT_NAME"] == "SAT-1" and got[3]["epoch_unix"] == t + 1800
        wide = orbit_archive.elements_at(tmp_path, "active", t, files_each_side=2)
        assert {k: v["EPOCH"] for k, v in wide.items()} == {
            1: "2026-12-06T12:00:00", 2: "2026-12-01T00:00:00", 3: "2026-12-06T12:30:00Z",
            4: "2026-12-07T00:00:00"}

    def test_a_source_without_files_is_empty(self, tmp_path):
        assert orbit_archive.elements_at(tmp_path, "active", T0) == {}
        assert orbit_archive.fetches(tmp_path, "active") == []

    def test_other_files_in_the_tree_are_not_fetches(self, tmp_path):
        self.put(tmp_path, "active", T0, table((1, "2026-12-06T00:00:00")))
        year = orbit_archive.fetch_path(tmp_path, "active", T0).parent
        (year / ".active_20261207T010000Z.csv.gz.abc.tmp").write_bytes(b"")
        (year / "starlink_20261207T010000Z.csv.gz").write_bytes(b"")
        assert len(orbit_archive.fetches(tmp_path, "active")) == 1
