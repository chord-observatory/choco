"""Tests for the archive monitor: the listing poll, its join with the
scan, and the /files table that shows both."""

import os
import re

import pytest
import yaml
from gevent.server import StreamServer

from choco.app import create_app
from choco.archive import (ACQ_NAME_RE, MERGED_NAME_RE, ArchiveMonitor, compare_dir,
                           join_root, parse_listing)
from tests.helpers import login

ACQ_A = "acq_20260414_213532_313167493"
ACQ_B = "acq_20260911_232919_986789057"
ACQ_C = "acq_20261030_211235_770745271"
ACQ_GONE = "acq_20260417_024809_098082229"       # on the archive only
MERGED = "20261029T170000Z_merged"
MERGED_GONE = "20261030T105920Z_merged"
NIGHT_A = ACQ_C + "_20261201"
NIGHT_B = ACQ_C + "_20261202"
NIGHT_SKIPPED = ACQ_C + "_20261203"              # too short a night: its record only
NIGHT_GONE = ACQ_B + "_20261101"                 # on the archive only


@pytest.fixture
def verify_socket():
    """A fake kotekan-vis-verify socket: records each request line and
    answers with whatever ``reply`` holds at the time."""
    state = {"reply": "", "seen": []}

    def handle(sock, _addr):
        state["seen"].append(sock.makefile("rb").readline().decode())
        sock.sendall(state["reply"].encode())
        sock.close()

    server = StreamServer(("127.0.0.1", 0), handle)
    server.start()
    state["port"] = server.server_port
    yield state
    server.stop()


def listing(*entries):
    """A ``list -l`` answer from ``(dir, path, bytes, mtime)`` tuples."""
    return "".join(f"{d}/{p} {b} {m}\n" for d, p, b, m in entries)


class TestParseListing:
    def test_lines(self):
        dirs = parse_listing(listing((ACQ_A, "vis_0.h5", 100, 1000),
                                     (ACQ_A, ".partial/baseband_gains.h5", 5, 1),
                                     (MERGED, "merge.log", 7, 2)) + "\n")
        assert dirs == {ACQ_A: {"vis_0.h5": (100, 1000), ".partial/baseband_gains.h5": (5, 1)},
                        MERGED: {"merge.log": (7, 2)}}

    def test_a_calibrated_night_is_a_name_of_its_own(self):
        dirs = parse_listing(listing((NIGHT_A, "night.json", 300, 5000),
                                     (ACQ_A, "vis_0.h5", 100, 1000)))
        assert dirs[NIGHT_A] == {"night.json": (300, 5000)}
        # ... and not an acquisition's: the subset root's join leaves it out
        assert not ACQ_NAME_RE.match(NIGHT_A)

    @pytest.mark.parametrize("text", ["", "\n"])
    def test_empty_answer_is_refused(self, text):
        with pytest.raises(ValueError, match="empty answer"):
            parse_listing(text)

    def test_error_line(self):
        with pytest.raises(ValueError, match="transfer host says: ls on fir exited 255"):
            parse_listing("error ls on fir exited 255: no route\n")

    @pytest.mark.parametrize("text", [f"{ACQ_A} 5 0\n", f"{ACQ_A}/x y 2\n", f"{ACQ_A}/ 1 2\n",
                                      "nope/x 1 2\n", f"{ACQ_A}/x 1\n"])
    def test_bad_shapes(self, text):
        with pytest.raises(ValueError, match="unexpected answer line"):
            parse_listing(text)


class TestCompareAndJoin:
    def test_compare_counts_top_level_h5_and_the_files_held(self):
        there = {"vis_0.h5": (100, 1000), "vis_1.h5": (101, 2000), "README.md": (9, 3000),
                 ".partial/baseband_gains.h5": (5, 1), ".rsync-partial/vis_2.h5": (50, 4000)}
        here = {"vis_0.h5": (100, 1000), "vis_1.h5": (999, 2000), "vis_2.h5": (102, 2500)}
        a = compare_dir(there, here)
        assert (a["files"], a["bytes"], a["oldest"], a["newest"]) == (2, 201, 1000, 2000)
        assert a["held"] == 1                    # vis_1 differs in size, vis_2 is not there
        assert compare_dir(None, here)["held"] == 0
        assert compare_dir(there, None)["held"] == 0

    def test_join_rows_from_both_sides(self):
        root = {"dirs": [
            {"name": ACQ_B, "path": "/r/b", "files": 1, "bytes": 1, "oldest": 5000, "newest": 5000,
             "notes": False, "error": None, "h5": {"vis_0.h5": (1, 5000)}},
            {"name": ACQ_A, "path": "/r/a", "files": 2, "bytes": 2, "oldest": 1000, "newest": 2000,
             "notes": True, "error": None, "h5": {"vis_0.h5": (1, 1000), "vis_1.h5": (1, 2000)}},
            {"name": ACQ_C, "path": "/r/c", "files": 0, "bytes": 0, "oldest": None, "newest": None,
             "notes": False, "error": None, "h5": {}},
        ]}
        dirs = {ACQ_A: {"vis_0.h5": (1, 1000), "vis_1.h5": (1, 2000)},
                ACQ_GONE: {"vis_0.h5": (10, 3000), "vis_1.h5": (10, 3500), "README.md": (1, 1)},
                MERGED: {"baseband_subset.00000000.h5": (3, 9000)}}
        rows, summary = join_root(root, dirs, ACQ_NAME_RE)
        assert [r["name"] for r in rows] == [ACQ_B, ACQ_GONE, ACQ_A, ACQ_C]   # newest first
        assert summary == {"full": 1, "part": 0, "none": 1, "archive_only": 1}
        gone = rows[1]
        assert gone["on_site"] is False and gone["path"] is None
        assert (gone["files"], gone["bytes"], gone["oldest"], gone["newest"]) == (2, 20, 3000, 3500)
        assert rows[2]["on_site"] is True and rows[2]["archive"]["held"] == 2
        assert rows[0]["archive"]["held"] == 0 and rows[0]["notes"] is False
        # The scan's own rows are not touched.
        assert "archive" not in root["dirs"][0]
        # A directory emptied on site, its notes kept: Fir's numbers, the scan's row.
        root["dirs"][1].update(files=0, bytes=0, oldest=None, newest=None, h5={})
        rows, summary = join_root(root, dirs, ACQ_NAME_RE)
        assert [r["name"] for r in rows] == [ACQ_B, ACQ_GONE, ACQ_A, ACQ_C]
        assert summary == {"full": 0, "part": 0, "none": 1, "archive_only": 2}
        kept = rows[2]
        assert kept["on_site"] is False and kept["notes"] is True and kept["path"] == "/r/a"
        assert (kept["files"], kept["bytes"], kept["oldest"], kept["newest"]) == (2, 2, 1000, 2000)
        assert rows[3]["on_site"] is True and rows[3]["files"] == 0   # empty on both sides
        # The merged dump belongs to the baseband table.
        rows, summary = join_root({"dirs": []}, dirs, MERGED_NAME_RE)
        assert [r["name"] for r in rows] == [MERGED] and summary["archive_only"] == 1


def test_raw_dumps_held_counts_the_assembled_files():
    from choco.archive import raw_dumps_held
    root = {"dirs": [{"name": "baseband_raw_42"}, {"name": "baseband_raw_43"}, {"name": "x"}]}
    dirs = parse_listing(listing(("baseband_dumps", "baseband_42.h5", 9, 1),
                                 ("baseband_dumps", "baseband_7.h5", 9, 1)))
    assert raw_dumps_held(root, dirs) == 1
    assert raw_dumps_held(root, {}) == 0 and raw_dumps_held(root, None) is None


class TestArchiveMonitor:
    def test_unconfigured_without_every_part(self):
        assert not ArchiveMonitor().configured
        assert not ArchiveMonitor(host="h", port=1).configured
        assert ArchiveMonitor(host="h", port=1, root="/r").configured
        assert ArchiveMonitor(host="h", port=1, root="/r", interval_s=60).INTERVAL_S == 60

    def test_covers_ignores_trailing_slash(self):
        monitor = ArchiveMonitor(host="h", port=1, root="/data/subset/")
        assert monitor.covers("/data/subset")
        assert not monitor.covers("/data/full")

    def test_a_second_root_is_listed_under_its_name(self):
        """upchan's acquisitions are named like subset's: the transfer
        host lists them as upchan/<acquisition>."""
        monitor = ArchiveMonitor(host="h", port=1, root="/data/subset")
        assert monitor.listing_of("/data/subset") == {}
        assert monitor.listing_of("/data/upchan") is None      # not listed: no column
        monitor.dirs = parse_listing(listing((ACQ_A, "vis_0.h5", 100, 1000),
                                             ("upchan/" + ACQ_A, "vis_0.h5", 7, 8),
                                             ("upchan/" + ACQ_B, ".partial/x.h5", 1, 2),
                                             (MERGED, "merge.log", 7, 2)))
        assert monitor.listing_of("/data/subset/") is monitor.dirs
        assert monitor.listing_of("/data/upchan/") == {ACQ_A: {"vis_0.h5": (7, 8)},
                                                       ACQ_B: {".partial/x.h5": (1, 2)}}
        assert monitor.listing_of("/data/full") is None
        assert monitor.listing_of("/other/upchan") is None
        rows, summary = join_root({"dirs": []}, monitor.dirs, ACQ_NAME_RE)
        assert [r["name"] for r in rows] == [ACQ_A]            # subset sees none of upchan's
        for bad in ("upchan/notanacq/vis_0.h5 1 2\n", "up chan/" + ACQ_A + "/v.h5 1 2\n",
                    "upchan/" + ACQ_A + " 1 2\n"):
            with pytest.raises(ValueError):
                parse_listing(bad)

    def test_poll_asks_for_the_listing(self, verify_socket):
        verify_socket["reply"] = listing((ACQ_A, "vis_0.h5", 100, 1000))
        monitor = ArchiveMonitor("127.0.0.1", verify_socket["port"], "/r", timeout_s=5)
        monitor.poll_once()
        assert verify_socket["seen"] == ["list -l\n"]
        assert monitor.health == "ok" and monitor.error is None
        assert monitor.dirs == {ACQ_A: {"vis_0.h5": (100, 1000)}}
        assert monitor.checked_at == monitor.last_polled > 0
        assert monitor.to_dict()["dirs"] == 1

    def test_failure_keeps_the_last_listing(self, verify_socket):
        verify_socket["reply"] = listing((ACQ_A, "vis_0.h5", 100, 1000))
        monitor = ArchiveMonitor("127.0.0.1", verify_socket["port"], "/r", timeout_s=5)
        monitor.poll_once()
        taken = monitor.checked_at
        verify_socket["reply"] = "error ls on fir exited 255: ssh: connect timed out\n"
        monitor.poll_once()
        assert monitor.health == "down"
        assert "transfer host says" in monitor.error
        assert monitor.dirs == {ACQ_A: {"vis_0.h5": (100, 1000)}}
        assert monitor.checked_at == taken < monitor.last_polled

    def test_refused_connection(self):
        monitor = ArchiveMonitor("127.0.0.1", 1, "/r", timeout_s=5)
        monitor.poll_once()
        assert monitor.health == "down" and monitor.error.startswith("127.0.0.1:1:")
        assert monitor.checked_at is None


# --- the /files table ---

@pytest.fixture
def roots(tmp_path):
    full = tmp_path / "full"
    subset = tmp_path / "subset"
    for d, n in ((full / ACQ_A, 3), (subset / ACQ_A, 1), (subset / ACQ_B, 2),
                 (subset / ACQ_C, 0)):
        d.mkdir(parents=True)
        for i in range(n):
            f = d / f"vis_{i}.h5"
            f.write_bytes(b"x" * 100)
            os.utime(f, (1000 + i, 1000 + i))
    (subset / "timeline.yaml").write_text("[]\n")
    return [full, subset]


@pytest.fixture
def baseband(tmp_path):
    root = tmp_path / "baseband"
    merged = root / MERGED
    merged.mkdir(parents=True)
    f = merged / "baseband_subset.00000000.h5"
    f.write_bytes(b"b" * 200)
    os.utime(f, (9000, 9000))
    (merged / "merge.log").write_text(
        "=== 2026-10-29T23:57:44Z start on corrcal\nscanning 1536 files\n"
        "   50.0%  60 GiB written\nmerged: 15728640 samples x 6144 channels\n"
        "=== 2026-10-30T08:18:24Z all parts written\n")
    return root


@pytest.fixture
def configs_dir(tmp_path):
    nodes = {"groups": {"cx": {"cx1": {"host": "cx1.example", "port": 12048}}}}
    (tmp_path / "configs").mkdir()
    (tmp_path / "configs" / "nodes.yaml").write_text(yaml.safe_dump(nodes))
    (tmp_path / "configs" / "cx").mkdir()
    (tmp_path / "configs" / "cx" / "cx1.yaml").write_text("num_elements: 2\n")
    return tmp_path / "configs"


@pytest.fixture
def calibration(tmp_path):
    """The nightly calibration's product directory: two nights with their
    gains (and the products that stay on site), a skipped night, and what
    else the job keeps there."""
    root = tmp_path / "calibration"
    for night in (NIGHT_A, NIGHT_B):
        (root / night / "logs").mkdir(parents=True)
        for name, size in ((f"gain_final_{night}.h5", 100), (f"gain_kotekan_{night}.h5", 50),
                           ("night.json", 10), (f"ringmap_{night}.h5", 4000),
                           (f"rfimask_sens_mad_{night}.h5", 30), ("logs/band.log", 5)):
            f = root / night / name
            f.write_bytes(b"g" * size)
            os.utime(f, (7000, 7000))
    (root / NIGHT_SKIPPED).mkdir()
    (root / NIGHT_SKIPPED / "night.json").write_bytes(b"s" * 10)
    os.utime(root / NIGHT_SKIPPED / "night.json", (8000, 8000))
    (root / ".partial").mkdir()
    (root / "run.json").write_text("{}")
    return root


def _app(configs_dir, roots, archive=None, baseband=None, calibration=None, baseband_raw=None,
         baseband_beams=None, baseband_dumps=None):
    from choco.app import _DEFAULT_CONFIG
    config = dict(_DEFAULT_CONFIG)
    config["vis_files"] = {"roots": [str(r) for r in roots], "ttl": 30}
    if archive:
        config["vis_files"]["archive"] = archive
    if baseband:
        config["vis_files"]["baseband"] = str(baseband)
    if calibration:
        config["vis_files"]["calibration"] = str(calibration)
    if baseband_raw:
        config["vis_files"]["baseband_raw"] = str(baseband_raw)
    if baseband_beams:
        config["vis_files"]["baseband_beams"] = str(baseband_beams)
    if baseband_dumps:
        config["vis_files"]["baseband_dumps"] = str(baseband_dumps)
    app = create_app(configs_dir=configs_dir, config=config)
    app.config["TESTING"] = True
    app.config["state_dir"] = configs_dir.parent / "state"
    return app


def _archive(verify_socket, roots):
    return {"host": "127.0.0.1", "port": verify_socket["port"],
            "root": str(roots[1]) + "/", "timeout": 5, "interval": 3600}


def _polled(app):
    """The listing as it stands: one explicit poll (the background
    greenlet asks the same question whenever it gets its turn)."""
    monitor = app.config["archive_monitor"]
    monitor.poll_once()
    return monitor


SUBSET_LISTING = listing(
    (ACQ_A, "vis_0.h5", 100, 1000), (ACQ_A, "README.md", 9, 1),
    (ACQ_B, "vis_0.h5", 100, 1000), (ACQ_B, "vis_1.h5", 100, 9999),       # vis_1 differs in mtime
    (ACQ_GONE, "vis_0.h5", 100, 3000), (ACQ_GONE, "vis_1.h5", 100, 3500),
    (MERGED, "baseband_subset.00000000.h5", 200, 9000), (MERGED, "merge.log", 1, 1),
    (MERGED_GONE, "baseband_subset.00000000.h5", 300, 9500),
)


class TestFilesTable:
    def test_column_only_for_the_archived_root(self, configs_dir, roots, verify_socket):
        verify_socket["reply"] = SUBSET_LISTING
        app = _app(configs_dir, roots, _archive(verify_socket, roots))
        _polled(app)
        client = app.test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert body.count(">Transfer</th>") == 1 and "Fir, the Alliance (Compute Canada) cluster" in body
        assert all(line == "list -l\n" for line in verify_socket["seen"])
        assert "Check archive" not in body

    def test_no_column_without_archive(self, configs_dir, roots):
        client = _app(configs_dir, roots).test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert ">Transfer</th>" not in body
        assert "Fir holds" not in body and "on Fir only" not in body

    def test_cells_from_the_listing(self, configs_dir, roots, verify_socket):
        verify_socket["reply"] = SUBSET_LISTING
        app = _app(configs_dir, roots, _archive(verify_socket, roots))
        _polled(app)
        client = app.test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert "Fir holds 1 of 2 in full, 1 in part; 1 only there" in body
        assert re.search(rf"{ACQ_A}.*?<small class=\"t-ok\"[^>]*>all 1<", body, re.S)
        assert re.search(rf"{ACQ_B}.*?<small class=\"t-warn\"[^>]*>1 of 2<", body, re.S)
        # The acquisition only the archive has: folded under the table (closed),
        # a row with its count and span there and no Transfer cell.
        fold = re.search(r'<details class="fir-only">.*?</details>', body, re.S).group(0)
        assert re.search(r"<summary[^>]*>1 on Fir only · 200 B</summary>", fold)
        m = re.search(rf"{ACQ_GONE}</td>.*?</tr>", fold, re.S)
        assert m and 'data-label="files">2<' in m.group(0)
        assert "1970-01-01 00:50 &rarr; 01-01 00:58" in m.group(0)       # mtimes 3000..3500
        assert 'data-label="transfer"' not in fold and ACQ_A not in fold
        # The empty acquisition has nothing to hold; the other root no column.
        assert re.search(rf"{ACQ_C}.*?data-label=\"transfer\"><small class=\"muted\">&mdash;<", body, re.S)
        assert body.count("on Fir only") == 1                              # the fold's heading alone
        assert body.count("<details") == 1 and "<details open" not in body

    def test_emptied_on_site_with_its_notes_kept(self, configs_dir, roots, verify_socket):
        """The clean-up deletes an acquisition's data files and keeps its
        README: the row reads Fir's numbers and its notes still open."""
        (roots[1] / ACQ_A / "vis_0.h5").unlink()
        (roots[1] / ACQ_A / "README.md").write_text("# notes\n")
        verify_socket["reply"] = SUBSET_LISTING
        app = _app(configs_dir, roots, _archive(verify_socket, roots))
        _polled(app)
        client = app.test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert "Fir holds 0 of 1 in full, 1 in part; 2 only there" in body
        # Its row is in the fold, beside the directory only Fir has.
        fold = re.search(r'<details class="fir-only">.*?</details>', body, re.S).group(0)
        assert re.search(r"<summary[^>]*>2 on Fir only · 300 B</summary>", fold)
        row = re.search(rf'<td class="name stack-lead">{ACQ_A}</td>.*?</tr>', fold, re.S).group(0)
        assert 'data-label="files">1<' in row
        assert "1970-01-01 00:16 &rarr;" in row                           # Fir's mtime, 1000
        assert f"/files/notes/1/{ACQ_A}" in row
        # The popover ids of the fold's rows and the table's do not collide.
        ids = re.findall(r'<div id="([^"]+)" popover', body)
        assert len(ids) == len(set(ids))
        assert client.get(f"/files/notes/1/{ACQ_A}").status_code == 200

    def test_none_held(self, configs_dir, roots, verify_socket):
        verify_socket["reply"] = listing((ACQ_B, "vis_0.h5", 1, 1))        # another size
        app = _app(configs_dir, roots, _archive(verify_socket, roots))
        _polled(app)
        client = app.test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert "Fir holds 0 of 2 in full, 2 not at all" in body
        assert re.search(rf"{ACQ_B}.*?<small class=\"t-bad\"[^>]*>none of 2<", body, re.S)

    def test_before_the_first_listing(self, configs_dir, roots, verify_socket):
        verify_socket["reply"] = "error ls on fir exited 255: no route\n"
        app = _app(configs_dir, roots, _archive(verify_socket, roots))
        _polled(app)
        client = app.test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert body.count("Fir not listed yet") == 2       # the note and the root header
        assert body.count(">?</small>") == 3                    # every row of the archived root
        assert "transfer host says: ls on fir exited 255" in body

    def test_failed_poll_shows_the_last_listing(self, configs_dir, roots, verify_socket):
        verify_socket["reply"] = SUBSET_LISTING
        app = _app(configs_dir, roots, _archive(verify_socket, roots))
        monitor = _polled(app)
        verify_socket["reply"] = "error ls on fir exited 255: no route\n"
        monitor.poll_once()
        client = app.test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert "(the latest poll failed)" in body
        assert re.search(rf"{ACQ_A}.*?>all 1<", body, re.S)

    def test_old_archive_route_is_gone(self, configs_dir, roots, verify_socket):
        client = _app(configs_dir, roots, _archive(verify_socket, roots)).test_client()
        login(client)
        assert client.get("/partials/files/archive/1").status_code == 404


class TestBasebandTable:
    def test_dumps_at_the_end_with_the_archive(self, configs_dir, roots, baseband, verify_socket):
        verify_socket["reply"] = SUBSET_LISTING
        app = _app(configs_dir, roots, _archive(verify_socket, roots), baseband)
        _polled(app)
        client = app.test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        head = body.index(str(baseband))
        assert head > body.index(str(roots[1]))                 # after the acquisition roots
        tail = body[head:]
        assert re.search(r"1 merged dump ·\s+1 file ·\s+200 B", tail)
        assert "Fir holds 1 of 1 in full; 1 only there" in tail
        assert ">Dump</th>" in tail and ">Info</th>" in tail and ">Waterfalls</th>" not in tail
        assert re.search(rf"{MERGED}.*?<small class=\"t-ok\"[^>]*>all 1<", tail, re.S)
        assert re.search(rf'<details class="fir-only">\s*<summary[^>]*>1 on Fir only · 300 B</summary>'
                         rf"(?:(?!</details>).)*{MERGED_GONE}</td>", tail, re.S)
        assert f'hx-get="/files/baseband/{MERGED}"' in tail
        assert f'hx-get="/files/baseband/{MERGED_GONE}"' not in tail

    def test_dumps_without_an_archive(self, configs_dir, roots, baseband):
        client = _app(configs_dir, roots, baseband=baseband).test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert MERGED in body and ">Transfer</th>" not in body

    def test_info_reads_the_log_and_the_part(self, configs_dir, roots, baseband):
        h5py = pytest.importorskip("h5py")
        np = pytest.importorskip("numpy")
        part = baseband / MERGED / "baseband_subset.00000000.h5"
        with h5py.File(part, "w") as f:
            d = f.create_dataset("baseband_subset", data=np.zeros((4, 3, 2, 2), np.uint8))
            d.attrs["coarse_freq"] = np.arange(1536, 1539, dtype=np.int32)
            d.attrs["fpga_seq_time_nsec"] = np.int64(1793293199959241010)
            d.attrs["seq_length_nsec"] = np.uint64(5120)
            d.attrs["num_dishes"] = np.uint64(2)
            d.attrs["num_polarizations"] = np.uint64(2)
            d.attrs["type"] = "int4x2_swapped_withoffset"
            d.attrs["dim_names"] = np.array(["T", "F", "P", "D"], dtype=object)
            d.attrs["merge_num_sources"] = np.int64(16)
            d.attrs["merge_tool"] = "merge_baseband_freq.py"
            f.attrs["digital_gains_source_file"] = "/scratch/x/.partial/baseband_gains_0.h5"
        client = _app(configs_dir, roots, baseband=baseband).test_client()
        login(client)
        client.get("/partials/files")
        r = client.get(f"/files/baseband/{MERGED}")
        assert r.status_code == 200
        body = r.get_data(as_text=True)
        assert "2026-10-29 16:59:59" in body                      # fpga_seq_time_nsec, 41 ms before the trigger
        assert "channels 1536–1538 (3)" in body and "300.0–300.6 MHz" in body
        assert "1 part of 0.000 s (4 samples of 5120 ns)" in body
        assert "2 dishes × 2 polarizations" in body
        assert "int4x2_swapped_withoffset; 4 × 3 × 2 × 2 (T, F, P, D), 48 B a part" in body
        assert "16 X-engine streams by merge_baseband_freq.py" in body
        assert "baseband_gains_0.h5" in body
        assert "=== 2026-10-29T23:57:44Z start on corrcal" in body
        assert "merged: 15728640 samples" in body and "60 GiB written" not in body

    def test_info_only_for_a_listed_dump(self, configs_dir, roots, baseband):
        client = _app(configs_dir, roots, baseband=baseband).test_client()
        login(client)
        client.get("/partials/files")
        assert client.get("/files/baseband/20261030T105920Z_merged").status_code == 404
        assert client.get("/files/baseband/../etc").status_code == 404

    def test_info_without_a_part_file(self, configs_dir, roots, baseband):
        os.remove(baseband / MERGED / "baseband_subset.00000000.h5")
        client = _app(configs_dir, roots, baseband=baseband).test_client()
        login(client)
        client.get("/partials/files")
        body = client.get(f"/files/baseband/{MERGED}").get_data(as_text=True)
        assert "No part file to read" in body and "start on corrcal" in body


class TestTriggeredLines:
    """The triggered dumps: a line for the files Fir gets, one for each raw root."""

    @pytest.fixture
    def dirs(self, tmp_path):
        out = {k: tmp_path / k for k in ("baseband_raw", "baseband_beams", "baseband_dumps")}
        for d in out.values():
            d.mkdir()
        (out["baseband_raw"] / "baseband_raw_11").mkdir()
        (out["baseband_raw"] / "baseband_raw_11" / "baseband_11_1000.data").write_bytes(b"d" * 100)
        for event_id in (11, 12, 13):
            f = out["baseband_dumps"] / f"baseband_{event_id}.h5"
            f.write_bytes(b"d" * 100)
            os.utime(f, (5000, 5000))
        return out

    def test_how_many_fir_holds(self, configs_dir, roots, dirs, verify_socket):
        verify_socket["reply"] = SUBSET_LISTING + listing(
            ("baseband_dumps", "baseband_11.h5", 100, 5000),
            ("baseband_dumps", "baseband_12.h5", 60, 5000),         # half sent: not held
            ("baseband_dumps", "baseband_7.h5", 100, 4000))
        app = _app(configs_dir, roots, archive=_archive(verify_socket, roots), **dirs)
        client = app.test_client()
        login(client)
        _polled(app)
        body = client.get("/partials/files").get_data(as_text=True)
        tail = body[body.index(str(dirs["baseband_dumps"])):]
        assert re.search(r"3 HDF5 files ·\s+300 B", tail)
        assert re.search(r"Fir holds 1 of 3; 1 only there", tail)
        assert re.search(r"1 raw dump ·\s+1 file ·\s+100 B", tail)
        assert re.search(r"0 beam dumps ·\s+0 files", tail)
        assert "baseband_11" not in tail and ">11<" not in tail     # no row per event

    def test_without_an_archive(self, configs_dir, roots, dirs):
        client = _app(configs_dir, roots, **dirs).test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert "3 HDF5 files" in body and "Fir" not in body[body.index("3 HDF5 files"):]

    def test_absent_without_the_key(self, configs_dir, roots):
        client = _app(configs_dir, roots).test_client()
        login(client)
        assert "triggered dump" not in client.get("/partials/files").get_data(as_text=True)


class TestGainsLine:
    """The calibrated nights: one line for the gains of every night."""

    LISTING = SUBSET_LISTING + listing(
        (NIGHT_A, f"gain_final_{NIGHT_A}.h5", 100, 7000),
        (NIGHT_A, f"gain_kotekan_{NIGHT_A}.h5", 50, 7000), (NIGHT_A, "night.json", 10, 7000),
        (NIGHT_B, f"gain_final_{NIGHT_B}.h5", 100, 7000),        # the other two not there yet
        (NIGHT_SKIPPED, "night.json", 10, 8000),
        (NIGHT_GONE, f"gain_final_{NIGHT_GONE}.h5", 100, 6000),
    )

    def test_one_line_with_the_archive(self, configs_dir, roots, calibration, verify_socket):
        verify_socket["reply"] = self.LISTING
        app = _app(configs_dir, roots, _archive(verify_socket, roots), calibration=calibration)
        _polled(app)
        client = app.test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        tail = body[body.index(str(calibration)):]
        # The gains and the record of each night, not its ring map, mask or logs
        assert re.search(r"gains of 3 nights ·\s+7 files ·\s+330 B", tail)
        assert "Fir holds 2 of 3 in full, 1 in part; 1 only there" in tail
        # One item: no row per night, here or under the acquisitions
        assert "<table" not in tail and NIGHT_A not in body and NIGHT_GONE not in body
        assert "Fir holds 1 of 2 in full, 1 in part; 1 only there" in body     # subset/, unchanged

    def test_one_line_without_an_archive(self, configs_dir, roots, calibration):
        client = _app(configs_dir, roots, calibration=calibration).test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert "gains of 3 nights" in body and "Fir holds" not in body

    def test_a_missing_directory_costs_its_line_only(self, configs_dir, roots, tmp_path):
        client = _app(configs_dir, roots, calibration=tmp_path / "nowhere").test_client()
        login(client)
        body = client.get("/partials/files").get_data(as_text=True)
        assert "FileNotFoundError" in body and ACQ_A in body and "gains of" not in body

    def test_no_line_unconfigured(self, configs_dir, roots):
        client = _app(configs_dir, roots).test_client()
        login(client)
        assert "gains of" not in client.get("/partials/files").get_data(as_text=True)
