"""The beam page: its events and the waterfall rows it serves."""

import json
from unittest.mock import PropertyMock, patch

import pytest

from choco import beam
from choco.state import Node

from tests.helpers import job_dir, login
from tests.test_beam import SEARCH, candidate, frame


def config(tmp_path, **fields):
    return {"incoherent_beam_search": dict(SEARCH, candidate_file=str(tmp_path / "c.jsonl"),
                                           **fields)}


def desired(value):
    return patch.object(Node, "desired_config", new_callable=PropertyMock, return_value=value)


class TestBeamPage:
    def test_requires_login(self, client):
        for path in ("/incoherent", "/incoherent/waterfall", "/incoherent/eventmap.png",
                     "/triggers", "/triggers/1.png"):
            assert client.get(path, follow_redirects=False).status_code == 302

    def test_menu_lists_the_beam_pages_under_acquisitions(self, client):
        login(client)
        body = client.get("/files").data.decode()
        assert (body.index('href="/files"') < body.index('href="/beams"')
                < body.index('href="/incoherent"') < body.index('href="/triggers"')
                < body.index("Sky maps"))
        assert "Tracking beams" in body and "Triggered dumps" in body

    def test_the_old_addresses_redirect(self, client):
        login(client)
        for path in ("/beam", "/triggering"):
            resp = client.get(path, follow_redirects=False)
            assert resp.status_code == 302 and resp.headers["Location"].endswith("/incoherent")

    def test_page_without_a_search(self, client, jobs):
        login(client)
        body = client.get("/incoherent").data.decode()
        assert "nothing to draw" in body and "static/beam.js" not in body
        assert "no search with a candidate_file" in body
        assert "No map yet" in body and 'class="beam-events-row"' not in body
        assert client.get("/incoherent/eventmap.png").status_code == 404
        assert client.get("/incoherent/eventmap-small.png").status_code == 404
        assert client.get("/incoherent/state.png").status_code == 404

    def test_the_event_map(self, app, client, jobs):
        login(client)
        png = b"\x89PNG\r\n\x1a\n" + b"\0" * 8
        (job_dir(app, "eventmap") / "eventmap.png").write_bytes(png)
        body = client.get("/incoherent").data.decode()
        # Before the job has drawn the small map, the page shows the full one.
        assert 'src="/incoherent/eventmap.png"' in body and "No map yet" not in body
        assert 'class="beam-events-row"' in body
        assert 'hx-get="/partials/service-status/eventmap"' in body
        resp = client.get("/incoherent/eventmap.png")
        assert resp.status_code == 200 and resp.data == png and resp.mimetype == "image/png"
        (job_dir(app, "eventmap") / "eventmap-small.png").write_bytes(png + b"s")
        body = client.get("/incoherent").data.decode()
        assert 'src="/incoherent/eventmap-small.png"' in body
        assert 'href="/incoherent/eventmap.png"' in body
        assert client.get("/incoherent/eventmap-small.png").data == png + b"s"
        resp = client.get("/service/eventmap", follow_redirects=False)
        assert resp.status_code == 302 and resp.headers["Location"].endswith("/incoherent")

    def test_page_with_a_search(self, client, tmp_path, jobs):
        login(client)
        (tmp_path / "c.jsonl").write_text(json.dumps(candidate(1795807533.4, cutout=3)) + "\n")
        with desired(config(tmp_path)):
            body = client.get("/incoherent").data.decode()
            partial = client.get("/partials/incoherent/events").data.decode()
        assert 'id="beam-waterfall"' in body and "static/beam.js" in body
        assert 'data-column-mhz="1.5625"' in body
        for text in (body, partial):
            assert "19:25:33" in text and "300.5" in text        # the candidate
        assert "<html" not in partial


class TestTriggersPage:
    def test_empty(self, client, jobs):
        login(client)
        body = client.get("/triggers").data.decode()
        assert "No baseband trigger on record" in body and "The newest plot" not in body
        assert 'hx-get="/partials/service-status/dumpplot"' in body
        assert client.get("/triggers/10106.png").status_code == 404
        resp = client.get("/service/dumpplot", follow_redirects=False)
        assert resp.status_code == 302 and resp.headers["Location"].endswith("/triggers")

    def test_plots(self, client, app, jobs):
        login(client)
        log = app.config["state_dir"] / "server" / "baseband_triggers.jsonl"
        log.parent.mkdir(parents=True)
        log.write_text("".join(
            json.dumps({"time": f"2026-12-07T16:4{i}:00.000+00:00", "sender": "chime",
                        "result": "forwarded", "event_id": 10100 + i, "request": {"dm": 242.4},
                        "nodes": {"cx/cx1": {"a": 1, "b": 2, "c": 3}}}) + "\n" for i in range(5)))
        d = job_dir(app, "dumpplot")
        (d / "state.json").write_text(json.dumps({"events": {
            "10100": {"status": "plotted", "files": 3, "expected": 3, "peak_snr": 3.57,
                      "peak_ms": -1.884, "plotted": 100.0},
            "10101": {"status": "plotted", "files": 2, "expected": 3, "peak_snr": None,
                      "peak_ms": None, "plotted": 200.0},
            "10102": {"status": "failed", "files": 3, "expected": 3, "error": "bad <file>"},
            "10103": {"status": "arriving", "files": 1, "expected": 3},
            "../x": {"status": "plotted", "plotted": 300.0}}}))
        (d / "10101.png").write_bytes(b"\x89PNG\r\n\x1a\n")
        (job_dir(app, "dumpfile") / "state.json").write_text(json.dumps({"events": {
            "10100": {"status": "assembled", "file": "/d/baseband_10100.h5", "bytes": 17.2e9},
            "10101": {"status": "assembled", "file": "/d/baseband_10101.h5", "bytes": 9e9,
                      "missing": ["1 of 3 files absent"]},
            "10102": {"status": "waiting", "lacks": ["no <gains>"]},
            "10103": "x"}}))
        body = client.get("/triggers").data.decode()
        partial = client.get("/partials/triggers").data.decode()
        for text in (body, partial):
            assert 'href="/triggers/10100.png">plot</a>' in text and "S/N 3.6 at -1.9 ms" in text
            assert "2 of 3" in text and 'title="bad &lt;file&gt;">failed' in text
            assert ">arriving<" in text
            assert "17.2 GB" in text and 'title="1 of 3 files absent: 0 in the file">incomplete' in text
            assert 'title="Waits for: no &lt;gains&gt;">waiting' in text
        assert 'src="/triggers/10101.png"' in body              # the newest plot
        assert client.get("/triggers/10101.png").data == b"\x89PNG\r\n\x1a\n"

    def test_a_beam_dump_has_a_plot_per_beam(self, client, app, jobs):
        login(client)
        log = app.config["state_dir"] / "server" / "baseband_triggers.jsonl"
        log.parent.mkdir(parents=True)
        log.write_text(json.dumps({
            "time": "2026-12-13T16:40:00.000+00:00", "sender": "chime", "result": "forwarded",
            "event_id": 10200, "request": {"dm": 56.8, "beamformed": True, "beams": [0, 3]},
            "nodes": {"cx/cx1": {"a": 1, "b": 2}}}) + "\n")
        d = job_dir(app, "dumpplot")
        (d / "state.json").write_text(json.dumps({"events": {"10200": {
            "status": "plotted", "files": 1, "expected": 2, "plotted": 100.0,
            "beams": {"3": {"peak_snr": 9.04, "peak_ms": 1.2}, "0": {"peak_snr": None},
                      "../x": {}}}}}))
        (d / "10200_3.png").write_bytes(b"\x89PNG\r\n\x1a\n")
        body = client.get("/triggers").data.decode()
        partial = client.get("/partials/triggers").data.decode()
        for text in (body, partial):
            assert "beams 0, 3" in text and "1 (2 freq.)" in text
            assert 'href="/triggers/10200/3.png">beam 3</a>' in text and "S/N 9.0 at 1.2 ms" in text
            assert 'href="/triggers/10200/0.png">beam 0</a>' in text
        assert 'src="/triggers/10200/0.png"' in body and "event 10200, beam 0" in body
        assert client.get("/triggers/10200/3.png").data == b"\x89PNG\r\n\x1a\n"
        assert client.get("/triggers/10200/1.png").status_code == 404

    def test_api_lists_the_forwards_oldest_first(self, client, app):
        log = app.config["state_dir"] / "server" / "baseband_triggers.jsonl"
        log.parent.mkdir(parents=True)
        log.write_text("".join(json.dumps(r) + "\n" for r in (
            {"time": "2026-12-07T16:48:56.499+00:00", "sender": "chime", "result": "forwarded",
             "event_id": 10106, "nodes": {"cx/cx1": {"a": 1}},
             "request": {"dm": 242.4, "dm_error": 0.5, "duration_nano": 100000000,
                         "start_unix_seconds": 1796662132, "start_unix_nano": 948858022}},
            {"time": "2026-12-07T16:50:00.000+00:00", "result": "duplicate", "event_id": 10106})))
        forwards = client.get("/api/triggers").get_json()["forwards"]     # loopback: no login
        assert [f["event_id"] for f in forwards] == [10106]
        assert forwards[0]["start_unix"] == pytest.approx(1796662132.948858)
        assert forwards[0]["files"] == 1 and forwards[0]["dm"] == 242.4

    def test_lists_the_triggers_newest_first(self, client, app, jobs):
        login(client)
        log = app.config["state_dir"] / "server" / "baseband_triggers.jsonl"
        log.parent.mkdir(parents=True)
        log.write_text(
            json.dumps({"time": "2026-11-27T17:07:40.094+00:00", "sender": "chime",
                        "result": "forwarded", "event_id": 10103, "request": {"dm": 242.4},
                        "nodes": {"cx/cx1": {}, "cx/cx2": {"a": 1, "b": 2}}}) + "\n"
            + json.dumps({"time": "2026-11-27T17:08:00.000+00:00", "sender": "chime",
                          "result": "too_soon", "event_id": 10104}) + "\n")
        body = client.get("/triggers").data.decode()
        partial = client.get("/partials/triggers").data.decode()
        for text in (body, partial):
            assert "2026-11-27 17:07:40" in text and "242.4" in text
            assert "1 / 2" in text and "too_soon" in text
            assert text.index("10104") < text.index("10103")
        assert "<html" not in partial


class TestBeamWaterfall:
    def get(self, client, tmp_path, url, frames, **fields):
        with desired(config(tmp_path, **fields)), \
                patch.object(Node, "get_buffer_frame", side_effect=frames) as peek:
            resp = client.get(url)
        return resp, peek

    def test_rows_after_a_number(self, client, tmp_path):
        login(client)
        resp, peek = self.get(client, tmp_path, "/incoherent/waterfall?after=1001", [frame()])
        assert resp.status_code == 200 and resp.content_type == "application/octet-stream"
        assert resp.data == bytes(range(6, 12))
        assert resp.headers["X-Beam-First"] == "1002"
        assert resp.headers["X-Beam-Newest"] == "1003"
        assert resp.headers["X-Beam-Columns"] == "3"
        assert abs(float(resp.headers["X-Beam-Row-Seconds"]) - 8192 * 5.12e-6) < 1e-12
        assert "X-Beam-End-Unix" not in resp.headers
        assert resp.headers["Cache-Control"] == "no-store"
        peek.assert_called_once_with("incoherent_waterfall_buffer", beam.MAX_FRAME_BYTES)

    def test_everything_without_after_and_dated_by_a_candidate(self, client, tmp_path):
        login(client)
        (tmp_path / "c.jsonl").write_text(json.dumps(candidate(5000.0, fpga_seq=8192 * 1000)) + "\n")
        with desired(config(tmp_path)):
            client.get("/partials/incoherent/events")          # reads the candidate file
        resp, _ = self.get(client, tmp_path, "/incoherent/waterfall", [frame()])
        assert resp.data == bytes(range(12)) and resp.headers["X-Beam-First"] == "1000"
        # The newest row, 1003, ends four rows after the candidate's sequence number.
        assert abs(float(resp.headers["X-Beam-End-Unix"]) - (5000.0 + 4 * 8192 * 5.12e-6)) < 2e-3

    def test_viewers_share_one_read(self, client, tmp_path):
        login(client)
        with desired(config(tmp_path)), \
                patch.object(Node, "get_buffer_frame", side_effect=[frame()]) as peek:
            assert client.get("/incoherent/waterfall?after=1000").data == bytes(range(3, 12))
            assert client.get("/incoherent/waterfall?after=1002").data == bytes(range(9, 12))
        assert peek.call_count == 1

    def test_errors(self, client, app, tmp_path):
        login(client)
        assert client.get("/incoherent/waterfall").status_code == 404
        resp, _ = self.get(client, tmp_path, "/incoherent/waterfall?after=-1", [frame()])
        assert resp.status_code == 400
        resp, _ = self.get(client, tmp_path, "/incoherent/waterfall?after=1e3", [frame()])
        assert resp.status_code == 400
        resp, _ = self.get(client, tmp_path, "/incoherent/waterfall", [None])
        assert resp.status_code == 502 and resp.get_json() == {"error": "kotekan unreachable"}
        app.config.pop("beam_frames")
        resp, _ = self.get(client, tmp_path, "/incoherent/waterfall",
                           [{"error": "no full frame currently in buffer"}])
        assert resp.status_code == 404
        app.config.pop("beam_frames")
        resp, peek = self.get(client, tmp_path, "/incoherent/waterfall", [frame()],
                              waterfall_buf="../etc")
        assert resp.status_code == 404 and peek.call_count == 0
        assert beam.FRAME_TTL_S < 0.34          # one read per search pass at most
