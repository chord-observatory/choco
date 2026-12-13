"""Tests for the data-file scan and the /files routes."""

import json
import os
import time

import pytest
import yaml

from choco.app import create_app, load_config
from tests.helpers import login
from choco.datafiles import (
    DUMP_ARRIVING_S, DataFileScan, human_bytes, join_triggers, notes_html, probe_root, scan_dir,
    scan_root,
)


@pytest.fixture
def roots(tmp_path):
    """Two roots shaped like the real ones: acq dirs holding .h5 files.

    ``full/acq_a`` also carries a ``.partial`` staging dir, which the
    one-level scan must not count.
    """
    full = tmp_path / "full"
    subset = tmp_path / "subset"
    for d, files in (
        (full / "acq_a", ["vis_0.h5", "vis_1.h5", "vis_2.h5"]),
        (full / "acq_b", []),
        (subset / "acq_a", ["vis_0.h5"]),
    ):
        d.mkdir(parents=True)
        for i, name in enumerate(files):
            (d / name).write_bytes(b"x" * (100 + i))
    partial = full / "acq_a" / ".partial"
    partial.mkdir()
    (partial / "vis_9.h5").write_bytes(b"y" * 4096)
    # A stray non-h5 file must not be counted either.
    (full / "acq_a" / "notes.txt").write_text("hello")
    return [full, subset]


@pytest.fixture
def baseband(tmp_path):
    """A baseband root: a merged dump (two parts and its merge log) beside
    a raw per-node dump directory and a stray file, which the scan must
    leave out."""
    root = tmp_path / "baseband"
    merged = root / "20261029T170000Z_merged"
    merged.mkdir(parents=True)
    for n in ("00000000", "00000020"):
        (merged / f"baseband_subset.{n}.h5").write_bytes(b"b" * 200)
    (merged / "merge.log").write_text("=== 2026-10-29T23:57:44Z start on corrcal\n")
    (root / "20261029T170000Z").mkdir()
    (root / "20261029T170000Z" / "node.h5").write_bytes(b"r")
    (root / "20260904T181800Z.h5").write_bytes(b"s")
    return root


@pytest.fixture
def configs_dir(tmp_path):
    nodes = {"groups": {"cx": {"cx1": {"host": "cx1.example", "port": 12048}}}}
    (tmp_path / "configs").mkdir()
    (tmp_path / "configs" / "nodes.yaml").write_text(yaml.safe_dump(nodes))
    (tmp_path / "configs" / "cx").mkdir()
    (tmp_path / "configs" / "cx" / "cx1.yaml").write_text("num_elements: 2\n")
    return tmp_path / "configs"


def _app(configs_dir, roots):
    from choco.app import _DEFAULT_CONFIG
    config = dict(_DEFAULT_CONFIG)
    config["vis_files"] = {"roots": [str(r) for r in roots], "ttl": 30}
    app = create_app(configs_dir=configs_dir, config=config)
    app.config["TESTING"] = True
    app.config["state_dir"] = configs_dir.parent / "state"   # never the host's /var/lib/choco
    return app


# --- the scan itself ---

class TestScan:
    def test_counts_only_h5_one_level_deep(self, roots):
        row = scan_dir(str(roots[0] / "acq_a"))
        # 3 .h5 directly inside; the .partial file and notes.txt excluded.
        assert row["files"] == 3
        assert row["bytes"] == 100 + 101 + 102
        assert row["error"] is None
        assert row["newest"] is not None

    def test_empty_dir(self, roots):
        row = scan_dir(str(roots[0] / "acq_b"))
        assert row == {"files": 0, "bytes": 0, "oldest": None, "newest": None,
                       "notes": False, "h5": {}, "error": None}

    def test_files_by_name(self, roots):
        d = roots[0] / "acq_a"
        os.utime(d / "vis_0.h5", (1000, 1000.7))
        row = scan_dir(str(d))
        assert set(row["h5"]) == {"vis_0.h5", "vis_1.h5", "vis_2.h5"}
        assert row["h5"]["vis_0.h5"] == (100, 1000)        # bytes, whole-second mtime

    def test_span_and_notes(self, roots):
        d = roots[0] / "acq_a"
        os.utime(d / "vis_0.h5", (1000, 1000))
        os.utime(d / "vis_1.h5", (3000, 3000))
        os.utime(d / "vis_2.h5", (5000, 5000))
        row = scan_dir(str(d))
        assert (row["oldest"], row["newest"]) == (1000, 5000)
        assert row["notes"] is False
        (d / "README.md").write_text("# acq_a\n")
        row = scan_dir(str(d))
        assert row["notes"] is True
        assert row["files"] == 3      # the README is not counted

    def test_missing_dir_reports_error(self, tmp_path):
        row = scan_dir(str(tmp_path / "nope"))
        assert row["files"] == 0
        assert "FileNotFoundError" in row["error"]

    def test_root_lists_subdirs(self, roots):
        root = scan_root(str(roots[0]))
        assert root["error"] is None
        assert {d["name"] for d in root["dirs"]} == {"acq_a", "acq_b"}
        assert root["files"] == 3
        assert root["bytes"] == 303

    def test_root_sorts_newest_first(self, roots):
        old = roots[1] / "acq_old"
        old.mkdir()
        (old / "vis.h5").write_bytes(b"z")
        os.utime(old / "vis.h5", (1000, 1000))
        root = scan_root(str(roots[1]))
        # acq_a's file was written now, acq_old's in 1970.
        assert [d["name"] for d in root["dirs"]] == ["acq_a", "acq_old"]

    def test_missing_root_is_not_fatal(self, tmp_path):
        root = scan_root(str(tmp_path / "gone"))
        assert root["dirs"] == []
        assert "FileNotFoundError" in root["error"]

    def test_baseband_root_keeps_merged_dumps_only(self, baseband):
        from choco.acqtree import MERGE_LOG_NAME, MERGED_NAME_RE
        root = scan_root(str(baseband), MERGED_NAME_RE, MERGE_LOG_NAME)
        assert [d["name"] for d in root["dirs"]] == ["20261029T170000Z_merged"]
        merged = root["dirs"][0]
        assert merged["files"] == 2 and merged["notes"] is True
        assert set(merged["h5"]) == {"baseband_subset.00000000.h5", "baseband_subset.00000020.h5"}


class TestBasebandFacts:
    def test_odd_attributes_give_blanks(self):
        import choco.datafiles as df
        first = ("/nowhere/baseband_subset.00000000.h5", 1.0, 2)
        df._baseband_manifests[first[0]] = ((1.0, 2), {"attrs": {}, "datasets": [{
            "name": "baseband_subset", "extents": [4, 3], "bytes": 12,
            "attrs": {"coarse_freq": 1536, "seq_length_nsec": [5120], "fpga_seq_time_nsec": "x",
                      "dim_names": "T", "gps_time_enabled": True},
        }]})
        facts = df.baseband_facts(first, 3)
        assert facts["channels"] == 3 and facts["chan_first"] is None
        assert facts["file_s"] is None and facts["start"] is None and facts["start_utc"] is None
        assert facts["dim_names"] is None and facts["n_files"] == 3
        df._baseband_manifests.clear()

    def test_without_the_dataset(self):
        import choco.datafiles as df
        first = ("/nowhere/other.h5", 1.0, 2)
        df._baseband_manifests[first[0]] = ((1.0, 2), {"attrs": {}, "datasets": []})
        assert df.baseband_facts(first, 1) == {}
        assert df.baseband_facts(None, 1) == {}
        df._baseband_manifests.clear()


class TestDataFileScan:
    def test_unconfigured(self):
        scan = DataFileScan([])
        assert not scan.configured
        assert scan.get()["configured"] is False

    def test_totals_across_roots(self, roots):
        result = DataFileScan(roots).get()
        assert result["configured"] is True
        assert result["dirs"] == 3          # acq_a, acq_b, acq_a
        assert result["files"] == 4
        assert result["bytes"] == 303 + 100
        assert result["baseband"] is None

    def test_baseband_root_is_reported_apart(self, roots, baseband):
        scan = DataFileScan(roots, baseband=baseband)
        result = scan.get()
        assert result["dirs"] == 3 and result["files"] == 4      # the acquisitions only
        assert result["baseband"]["path"] == str(baseband)
        assert [d["name"] for d in result["baseband"]["dirs"]] == ["20261029T170000Z_merged"]
        assert result["baseband"]["files"] == 2
        # The badge probes it with the roots.
        scan.poll_once()
        assert [s["path"] for s in scan.root_status] == [str(r) for r in roots] + [str(baseband)]
        assert scan.health == "ok" and scan.to_dict()["n_roots"] == 3

    def test_calibration_counts_the_gains_of_its_nights(self, roots, tmp_path):
        night = tmp_path / "calibration" / "acq_20261201_185850_379246440_20261202"
        night.mkdir(parents=True)
        for name in ("gain_final_n.h5", "gain_kotekan_n.h5", "night.json", "ringmap_n.h5"):
            (night / name).write_bytes(b"g" * 10)
        (tmp_path / "calibration" / ".partial").mkdir()
        (tmp_path / "calibration" / "acq_20261201_185850_379246440").mkdir()   # not a night
        result = DataFileScan(roots, calibration=tmp_path / "calibration").get()
        assert result["dirs"] == 3 and result["files"] == 4      # the acquisitions only
        cal = result["calibration"]
        assert [d["name"] for d in cal["dirs"]] == [night.name]
        assert set(cal["dirs"][0]["h5"]) == {"gain_final_n.h5", "gain_kotekan_n.h5", "night.json"}
        assert cal["files"] == 3 and cal["bytes"] == 30
        assert DataFileScan(roots).get()["calibration"] is None

    def test_triggered_dumps_are_reported_apart(self, roots, tmp_path):
        raw = tmp_path / "baseband_raw"
        dump = raw / "baseband_raw_42"
        dump.mkdir(parents=True)
        for name in ("baseband_42_1000.data", "baseband_42_1001.data", "stray.h5"):
            (dump / name).write_bytes(b"d" * 10)
        (raw / "other").mkdir()
        scan = DataFileScan(roots, baseband_raw=raw)
        result = scan.get()
        assert result["dirs"] == 3 and result["files"] == 4      # the acquisitions only
        assert [d["name"] for d in result["baseband_raw"]["dirs"]] == ["baseband_raw_42"]
        assert result["baseband_raw"]["files"] == 2 and result["baseband_raw"]["bytes"] == 20
        scan.poll_once()
        assert [s["path"] for s in scan.root_status][-1] == str(raw)
        assert DataFileScan(roots).get()["baseband_raw"] is None
        beams = tmp_path / "beams"
        (beams / "baseband_raw_43").mkdir(parents=True)
        (beams / "baseband_raw_43" / "baseband_43_0.data").write_bytes(b"x" * 30)
        result = DataFileScan(roots, baseband_raw=raw, baseband_beams=beams).get()
        assert result["baseband_raw"]["files"] == 2
        assert [d["name"] for d in result["baseband_beams"]["dirs"]] == ["baseband_raw_43"]
        assert result["baseband_beams"]["bytes"] == 30

    def test_cached_until_stale(self, roots):
        scan = DataFileScan(roots, ttl_s=1000)
        first = scan.get()
        (roots[1] / "acq_a" / "vis_1.h5").write_bytes(b"x" * 50)
        assert scan.get()["files"] == first["files"]      # served from cache
        assert scan.get(force=True)["files"] == first["files"] + 1

    def test_stale_cache_refreshes(self, roots):
        scan = DataFileScan(roots, ttl_s=0)
        first = scan.get()
        (roots[1] / "acq_a" / "vis_1.h5").write_bytes(b"x" * 50)
        assert scan.get()["files"] == first["files"] + 1


class TestBlockingTimeouts:
    """A wedged mount costs a bounded wait and one thread, never the hub.

    The stand-in for a wedged mount is a read on an empty pipe: a real
    kernel block in the worker thread (threading primitives are gevent's
    under the monkey-patching), released by writing to it.
    """

    def test_run_blocking_returns_and_times_out(self):
        from choco.datafiles import run_blocking
        assert run_blocking(sum, [1, 2], timeout=5) == 3
        r, w = os.pipe()
        try:
            with pytest.raises(TimeoutError, match="no answer"):
                run_blocking(os.read, r, 1, timeout=0.05)
        finally:
            os.write(w, b"x")

    def test_wedged_root_reports_and_is_not_rewalked(self, roots, monkeypatch):
        import choco.datafiles as df
        r, w = os.pipe()
        calls = []
        real = df.scan_root

        def slow(path):
            calls.append(path)
            if path == str(roots[0]):
                os.read(r, 1)
            return real(path)

        monkeypatch.setattr(df, "scan_root", slow)
        scan = DataFileScan(roots, ttl_s=0)
        scan.SCAN_TIMEOUT_S = 0.05
        try:
            first = scan.get()
            wedged, ok = first["roots"]
            assert "no answer" in wedged["error"] and ok["error"] is None
            scan.get()                   # still wedged: waited on, not re-walked
            assert calls.count(str(roots[0])) == 1
        finally:
            os.write(w, b"x")
        scan.SCAN_TIMEOUT_S = 5
        assert scan.get()["roots"][0]["error"] is None   # the old walk's answer
        assert calls.count(str(roots[0])) == 1


class TestNotesHtml:
    def test_subset(self):
        html = str(notes_html(
            "# acq_x\n\n**Summary:** labels `A01X`\n\n## Pointing\n\n"
            "- one\n- two\n  wrapped\n\n| a | b |\n|---|---|\n| 1 | 2 |\n"))
        assert "<h4>acq_x</h4>" in html
        assert "<strong>Summary:</strong> labels <code>A01X</code>" in html
        assert "<h5>Pointing</h5>" in html
        assert "<li>two wrapped</li>" in html
        assert "<th>a</th>" in html and "<td>2</td>" in html
        assert "---" not in html

    def test_emphasis(self):
        html = str(notes_html("*About: `a.yaml` and 2 * 3*\n\nx * y * z\n"))
        assert "<em>About: <code>a.yaml</code> and 2 * 3</em>" in html
        assert "<p>x * y * z</p>" in html

    def test_markup_in_the_file_is_escaped(self):
        html = str(notes_html("<script>alert(1)</script>\n| <b>x</b> |\n"))
        assert "<script>" not in html and "<b>" not in html
        assert "&lt;script&gt;" in html


def test_human_bytes():
    assert human_bytes(0) == "0 B"
    assert human_bytes(None) == "0 B"
    assert human_bytes(512) == "512 B"
    assert human_bytes(1536) == "1.5 KiB"
    assert human_bytes(3 * 1024 ** 4) == "3.0 TiB"


# --- routes ---

class TestFilesRoutes:
    def test_page_renders_lazily(self, configs_dir, roots):
        client = _app(configs_dir, roots).test_client()
        login(client)
        resp = client.get("/files")
        assert resp.status_code == 200
        body = resp.get_data(as_text=True)
        # The page itself does not scan; it defers to the partial.
        assert "/partials/files" in body
        assert "acq_a" not in body
        # The waterfall renderer's status lives below the scan.
        assert "Waterfall renderer" in body
        assert "/partials/service-status/waterfall" in body

    def test_partial_lists_dirs_and_counts(self, configs_dir, roots):
        client = _app(configs_dir, roots).test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert "acq_a" in body and "acq_b" in body
        assert "4 files" in body
        assert str(roots[0]) in body

    def test_unconfigured_page(self, configs_dir):
        client = _app(configs_dir, []).test_client()
        login(client)
        body = client.get("/files").get_data(as_text=True)
        assert "No data roots configured" in body
        assert "/partials/files" not in body
        # the renderer's half of the page is still there
        assert "Waterfall renderer" in body

    def test_api_returns_raw_numbers(self, configs_dir, roots):
        client = _app(configs_dir, roots).test_client()
        login(client)
        data = json.loads(client.get("/api/files").get_data())
        assert data["configured"] is True
        assert data["files"] == 4
        assert data["bytes"] == 403
        names = {d["name"] for r in data["roots"] for d in r["dirs"]}
        assert names == {"acq_a", "acq_b"}

    def test_partial_offers_notes_only_where_present(self, configs_dir, roots):
        (roots[0] / "acq_a" / "README.md").write_text("# acq_a\n\n**hi**\n")
        client = _app(configs_dir, roots).test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert body.count('aria-label="Notes on') == 1
        assert ">Info</button>" in body
        assert 'popovertargetaction="hide"' in body         # the X
        assert 'hx-target="find .notes-body"' in body       # the X survives the load
        assert 'hx-get="/files/notes/0/acq_a"' in body
        assert "Span (UTC)" in body

    def test_notes_route(self, configs_dir, roots):
        (roots[0] / "acq_a" / "README.md").write_text("# acq_a\n\n**hi**\n")
        client = _app(configs_dir, roots).test_client()
        login(client)
        body = client.get("/files/notes/0/acq_a").get_data(as_text=True)
        assert "<h4>acq_a</h4>" in body and "<strong>hi</strong>" in body

    def test_notes_route_allowlist(self, configs_dir, roots):
        (roots[0] / "acq_a" / "README.md").write_text("x")
        client = _app(configs_dir, roots).test_client()
        login(client)
        # no notes there, unknown root, a name the scan did not list, traversal
        for url in ("/files/notes/0/acq_b", "/files/notes/5/acq_a",
                    "/files/notes/1/acq_a", "/files/notes/0/..",
                    "/files/notes/0/acq_a%2F..%2F..%2Fetc"):
            assert client.get(url).status_code == 404, url

    def test_timeline_button_and_route(self, configs_dir, roots):
        (roots[1] / "timeline.yaml").write_text(
            "entries:\n"
            "- topic: labels\n  from: 2026-09-09T04:56\n  to: 2026-10-01T20:18\n"
            "  source: \"audit <b>\"\n  text: The labels are `wrong`.\n  swapped: [A06]\n"
            "- topic: data\n  acqs: [acq_20260414_213532_313167493]\n  source: s\n  text: Early.\n")
        client = _app(configs_dir, roots).test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert body.count(">Timeline</button>") == 1          # only the root that has one
        assert 'hx-get="/files/timeline/1"' in body
        html = client.get("/files/timeline/1").get_data(as_text=True)
        assert "2026-09-09 04:56 → 2026-10-01 20:18" in html
        assert "The labels are <code>wrong</code>." in html
        assert "&lt;b&gt;" in html and "<b>" not in html
        assert "A06" in html
        # oldest first: the acqs-only entry (2026-04-14) sorts before 2026-09-09
        assert html.index("Early.") < html.index("The labels are")
        assert client.get("/files/timeline/0").status_code == 404
        assert client.get("/files/timeline/7").status_code == 404

    def test_timeline_route_reports_a_bad_file(self, configs_dir, roots):
        (roots[1] / "timeline.yaml").write_text("just: text\n")
        client = _app(configs_dir, roots).test_client()
        login(client)
        html = client.get("/files/timeline/1").get_data(as_text=True)
        assert "Timeline unavailable" in html

    def test_api_unconfigured(self, configs_dir):
        client = _app(configs_dir, []).test_client()
        login(client)
        data = json.loads(client.get("/api/files").get_data())
        assert data == {"configured": False, "roots": []}

    def test_api_refresh_bypasses_cache(self, configs_dir, roots):
        app = _app(configs_dir, roots)
        client = app.test_client()
        login(client)
        first = json.loads(client.get("/api/files").get_data())["files"]
        (roots[1] / "acq_a" / "vis_1.h5").write_bytes(b"x")
        assert json.loads(client.get("/api/files").get_data())["files"] == first
        fresh = json.loads(client.get("/api/files?refresh=1").get_data())
        assert fresh["files"] == first + 1


def test_load_config_reads_vis_files(tmp_path):
    cfg = tmp_path / "config.yaml"
    cfg.write_text(yaml.safe_dump({
        "server": {"secret_key": "k" * 32},  # a placeholder key is refused at load
        "vis_files": {"roots": ["/data/full", "/data/subset"], "ttl": 5},
    }))
    config = load_config(cfg)
    assert config["vis_files"]["roots"] == ["/data/full", "/data/subset"]
    assert config["vis_files"]["ttl"] == 5


def test_load_config_defaults_vis_files_empty(tmp_path):
    cfg = tmp_path / "config.yaml"
    cfg.write_text("configs_dir: configs\nserver: {secret_key: kkkkkkkkkkkkkkkkkkkkkkkkkkkkkkkk}\n")
    assert load_config(cfg)["vis_files"] == {}


# --- the DATA badge ---

class TestProbeRoot:
    def test_live_root(self, roots):
        assert probe_root(str(roots[0])) == {
            "path": str(roots[0]), "ok": True, "error": None}

    def test_missing_root(self, tmp_path):
        r = probe_root(str(tmp_path / "gone"))
        assert r["ok"] is False and "FileNotFoundError" in r["error"]

    def test_file_is_not_a_root(self, tmp_path):
        f = tmp_path / "afile"
        f.write_text("x")
        r = probe_root(str(f))
        assert r["ok"] is False and r["error"] == "not a directory"

    def test_empty_dir_is_healthy(self, tmp_path):
        # No acquisitions yet is not the same as no filesystem.
        d = tmp_path / "empty"
        d.mkdir()
        assert probe_root(str(d))["ok"] is True


class TestHealth:
    def test_unconfigured(self):
        scan = DataFileScan([])
        assert scan.health == "unconfigured"
        scan.poll_once()
        assert scan.health == "unconfigured"
        assert scan.to_dict()["health"] == "unconfigured"

    def test_all_roots_up_is_ok(self, roots):
        scan = DataFileScan(roots)
        scan.poll_once()
        d = scan.to_dict()
        assert d["health"] == "ok"
        assert (d["n_ok"], d["n_roots"]) == (2, 2)
        assert d["error"] is None and d["last_seen"]

    def test_one_root_missing_is_degraded(self, roots, tmp_path):
        scan = DataFileScan([roots[0], tmp_path / "gone"])
        scan.poll_once()
        assert scan.health == "degraded"
        assert "gone" in scan.error

    def test_all_roots_missing_is_down(self, tmp_path):
        scan = DataFileScan([tmp_path / "a", tmp_path / "b"])
        scan.poll_once()
        assert scan.health == "down"
        assert scan.to_dict()["n_ok"] == 0

    def test_recovers(self, tmp_path):
        root = tmp_path / "later"
        scan = DataFileScan([root])
        scan.poll_once()
        assert scan.health == "down"
        root.mkdir()
        scan.poll_once()
        assert scan.health == "ok"

    def test_stuck_probe_reads_as_down(self, roots, monkeypatch):
        """A wedged mount must flip the badge, not hang the strip."""
        import choco.datafiles as df
        scan = DataFileScan(roots)
        scan.CHECK_TIMEOUT_S = 0.2
        monkeypatch.setattr(df, "probe_roots",
                            lambda paths: (time.sleep(2), [])[1])
        t = time.time()
        scan.poll_once()
        assert scan.health == "down"
        assert "not responding" in scan.error
        assert time.time() - t < 1.5      # gave up, did not wait it out

    def test_stuck_probe_not_joined_twice(self, roots, monkeypatch):
        import choco.datafiles as df
        scan = DataFileScan(roots)
        scan.CHECK_TIMEOUT_S = 0.2
        monkeypatch.setattr(df, "probe_roots",
                            lambda paths: (time.sleep(2), [])[1])
        scan.poll_once()
        t = time.time()
        scan.poll_once()             # the thread is still stuck
        assert scan.health == "down"
        assert time.time() - t < 0.1  # answered immediately, no new wait


# The DATA badge also carries the waterfall renderer (the job that reads
# these mounts; tests/test_web_pages.py covers that half), so the renderer's
# job_status is stubbed ok here and the badge is the mounts' alone.
_RENDERER_OK = {"health": "ok", "running": False, "state_mtime": None,
                "result": "success", "systemd": True, "active_state": None,
                "sub_state": None, "exit_status": "0", "state_file": None,
                "unit": "choco-waterfall.service"}


def _strip(client) -> str:
    from unittest.mock import patch
    with patch("choco.web.job_status", return_value=dict(_RENDERER_OK)):
        return client.get("/partials/menu").get_data(as_text=True)


class TestDataBadge:
    def test_pill_rendered_green_when_up(self, configs_dir, roots):
        client = _app(configs_dir, roots).test_client()
        login(client)
        body = _strip(client)
        assert "Acquisitions" in body
        assert 'href="/files"' in body
        assert 'class="tag tag-ok quiet"' in body    # monitor_tone('ok'), quiet while nominal

    def test_pill_red_when_roots_gone(self, configs_dir, tmp_path):
        app = _app(configs_dir, [tmp_path / "gone"])
        client = app.test_client()
        login(client)
        app.config["datafile_scan"].poll_once()
        body = _strip(client)
        assert "Acquisitions" in body and 'class="tag tag-bad"' in body    # monitor_tone('down')
        assert "down" in body

    def test_unconfigured_pill_is_grey(self, configs_dir):
        client = _app(configs_dir, []).test_client()
        login(client)
        body = _strip(client)
        assert "Acquisitions" in body and "not configured" in body

    def test_dashboard_has_no_data_button(self, configs_dir, roots):
        client = _app(configs_dir, roots).test_client()
        login(client)
        body = client.get("/").get_data(as_text=True)
        assert "Data files" not in body

    def test_api_status_carries_data_health(self, configs_dir, roots):
        app = _app(configs_dir, roots)
        client = app.test_client()
        login(client)
        app.config["datafile_scan"].poll_once()
        data = json.loads(client.get("/api/status").get_data())
        assert data["services"]["data"] == "ok"

    def test_metrics_exposes_data_states(self, configs_dir, roots):
        app = _app(configs_dir, roots)
        client = app.test_client()
        app.config["datafile_scan"].poll_once()
        body = client.get("/metrics").get_data(as_text=True)
        assert 'choco_service_state{service="data",state="ok"} 1' in body
        assert 'choco_service_state{service="data",state="down"} 0' in body


def _fwd(event_id, files, unix=1000.0):
    return {"event_id": event_id, "unix": unix, "sender": "chime", "dm": 300.0,
            "duration_s": 0.1, "asked": 8, "answered": 1 if files else 0, "files": files}


def _dump(event_id, files, newest):
    return {"name": f"baseband_raw_{event_id}", "path": f"/r/baseband_raw_{event_id}",
            "files": files, "bytes": files * 10, "oldest": newest - 10, "newest": newest,
            "error": None, "notes": False, "h5": {}}


class TestJoinTriggers:
    def test_each_dump_with_its_trigger(self):
        now = 10_000.0
        root = {"dirs": [_dump(1, 2, 2000.0), _dump(2, 1, now - 10), _dump(3, 1, 2000.0),
                         _dump(9, 5, 3000.0)]}
        forwards = {1: _fwd(1, 2, 1000.0), 2: _fwd(2, 2, 1100.0), 3: _fwd(3, 2, 1200.0),
                    4: _fwd(4, 928, 1300.0), 5: _fwd(5, 0, 1400.0)}
        rows = {r["event_id"]: r for r in join_triggers(root, forwards, now)}
        assert rows[1]["state"] == "complete" and rows[1]["expected"] == 2
        assert rows[2]["state"] == "arriving"
        assert rows[3]["state"] == "incomplete"
        # The nodes named files and none came: a row without a directory.
        assert rows[4]["files"] == 0 and rows[4]["state"] == "incomplete"
        assert rows[4]["path"] is None
        # No node named a file and there is no directory: nothing to list.
        assert 5 not in rows
        # Not sent by choco: no trigger, no verdict, dated by its files.
        assert rows[9]["trigger"] is None and rows[9]["state"] is None
        assert rows[9]["when"] == 2990.0

    def test_beam_dumps_join_their_own_root(self):
        """A beam dump's directory has the raw dumps' name under another
        root; each table takes only the triggers of its kind."""
        now = 10_000.0
        beam = {**_fwd(1, 928, 1000.0), "beamformed": True}
        forwards = {1: beam, 2: {**beam, "event_id": 2}, 3: {**beam, "event_id": 3},
                    4: _fwd(4, 928, 1000.0)}
        root = {"dirs": [_dump(1, 1, 2000.0), _dump(2, 1, now - 10)]}
        rows = {r["event_id"]: r for r in join_triggers(root, forwards, now, beamformed=True)}
        assert rows[1]["state"] == "written" and rows[1]["expected"] is None
        assert rows[2]["state"] == "arriving"
        assert rows[3]["state"] == "incomplete" and rows[3]["files"] == 0
        assert 4 not in rows
        raw = {r["event_id"] for r in join_triggers({"dirs": []}, forwards, now)}
        assert raw == {4}

    def test_no_file_yet_after_a_fresh_trigger_is_arriving(self):
        now = 10_000.0
        rows = join_triggers({"dirs": []}, {7: _fwd(7, 928, now - DUMP_ARRIVING_S / 2)}, now)
        assert [r["state"] for r in rows] == ["arriving"]

    def test_newest_first(self):
        root = {"dirs": [_dump(1, 1, 5000.0), _dump(2, 1, 2000.0)]}
        rows = join_triggers(root, {1: _fwd(1, 1, 1000.0), 2: _fwd(2, 1, 1500.0)}, 9000.0)
        assert [r["event_id"] for r in rows] == [2, 1]
