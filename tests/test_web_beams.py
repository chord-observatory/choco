"""/beams: the tracking beams' targets, their edits and the page."""

import json

import pytest

from choco import tracking
from tests.helpers import csrf, job_dir, login


@pytest.fixture
def targets_file(app):
    return job_dir(app, "tracking") / tracking.TARGETS_NAME


def post(client, action, **form):
    return client.post(f"/beams/{action}", data={"_csrf_token": csrf(client), **form},
                       follow_redirects=True)


class TestPage:
    def test_requires_login(self, client):
        assert client.get("/beams", follow_redirects=False).status_code == 302
        assert client.get("/partials/beams", follow_redirects=False).status_code == 302

    def test_empty(self, client, jobs):
        login(client)
        body = client.get("/beams").data.decode()
        assert "No targets" in body and "no window is open" in body
        assert 'action="/beams/set"' in body and '<svg class="tl"' not in body

    def test_menu_and_the_job_page(self, client, jobs):
        login(client)
        body = client.get("/files").data.decode()
        assert body.index('href="/files"') < body.index('href="/beams"') < body.index('href="/incoherent"')
        resp = client.get("/service/tracking", follow_redirects=False)
        assert resp.status_code == 302 and resp.headers["Location"].endswith("/beams")

    def test_lists_targets_and_the_open_beam(self, app, client, jobs, targets_file):
        tau = {"name": "Tau A", "ra_deg": 83.63308, "dec_deg": 22.0145,
               "half_window_min": 720.0, "enabled": True}
        off = {"name": "Cyg A", "ra_deg": 299.86815, "dec_deg": 40.73392,
               "half_window_min": 10.0, "enabled": False}
        tracking.write_targets(targets_file, [tau, off])
        (job_dir(app, "tracking") / "state.json").write_text(json.dumps(
            {"beams": {"Tau A": {"slot": 4}}, "written": ["4"]}))
        login(client)
        for url in ("/beams", "/partials/beams"):
            body = client.get(url).data.decode()
            assert "Tau A (beam 4)" in body and "1 of 16 beams" in body
            assert "always" in body and "disabled" in body
            assert '<svg class="tl"' in body and "beams in use" in body
            assert 'action="/beams/enable"' in body and 'action="/beams/disable"' in body
            assert "has not run since" not in body

    def test_a_file_that_does_not_check_is_reported(self, client, jobs, targets_file):
        targets_file.write_text("targets: [{name: x}]\n")
        login(client)
        body = client.get("/beams").data.decode()
        assert "cannot be read" in body
        assert "not rewritten" in post(client, "set", name="A", ra="1", dec="2").data.decode()
        assert targets_file.read_text() == "targets: [{name: x}]\n"


class TestEdits:
    def test_needs_csrf(self, client, targets_file):
        login(client)
        assert client.post("/beams/set", data={"name": "A", "ra": "1", "dec": "2"}).status_code == 403
        assert not targets_file.exists()

    def test_add_replace_disable_delete(self, client, jobs, targets_file, caplog):
        login(client)
        body = post(client, "set", name="Crab", ra="05:34:31.9", dec="+22:00:52").data.decode()
        assert "Crab set to" in body and "within a minute" in body
        assert tracking.read_targets(targets_file) == [
            {"name": "Crab", "ra_deg": 83.632917, "dec_deg": 22.014444,
             "half_window_min": 10.0, "enabled": True, "write": True, "sum_bins": 1,
             "truncation": 0.1}]
        assert "written every 1.31 ms with truncation 0.1" in body
        assert "requested by tester" in caplog.text

        assert "Crab disabled" in post(client, "disable", name="Crab").data.decode()
        # a replacement keeps the switch
        body = post(client, "set", name="Crab", ra="83.6", dec="22", half_window_min="30",
                    sum_bins="32", truncation="0", write="off").data.decode()
        assert "not written" in body
        assert tracking.read_targets(targets_file) == [
            {"name": "Crab", "ra_deg": 83.6, "dec_deg": 22.0,
             "half_window_min": 30.0, "enabled": False, "write": False, "sum_bins": 32,
             "truncation": 0.0}]
        assert "not saved" in post(client, "set", name="Crab", ra="83.6", dec="22",
                                   sum_bins="0").data.decode()
        assert "not saved" in post(client, "set", name="Crab", ra="83.6", dec="22",
                                   truncation="-1").data.decode()
        assert "Crab enabled" in post(client, "enable", name="Crab").data.decode()
        assert "Crab deleted" in post(client, "delete", name="Crab").data.decode()
        assert tracking.read_targets(targets_file) == []

    def test_a_fixed_pointing(self, client, jobs, targets_file):
        login(client)
        body = post(client, "fix", name="fence 0", ha="", dec="22").data.decode()
        assert "fence 0 fixed at hour angle +0, declination +22" in body
        assert tracking.read_targets(targets_file) == [
            {"name": "fence 0", "kind": "fixed", "ha_deg": 0.0, "dec_deg": 22.0, "enabled": True,
             "write": True, "sum_bins": 32, "truncation": 0.1}]
        page = client.get("/beams").data.decode()
        assert "HA +0.0000" in page and ">fixed<" in page
        # written all the time at one sample per 42 ms frame
        assert "41.9 ms" in page and "GB a day" in page
        assert 'data-write="on" data-sum_bins="32" data-truncation="0.1"' in page
        # the row's Edit button carries what fills the form of its kind
        assert 'data-form="fix-form" data-ha="0.0" data-dec="22.0"' in page and 'id="fix-form"' in page
        post(client, "set", name="Crab", ra="05:34:31.9", dec="22", half_window_min="30")
        page = client.get("/beams").data.decode()
        assert ('data-name="Crab" data-form="set-form" data-ra="83.632917" data-dec="22.0" '
                'data-half_window_min="30.0"') in page and 'id="set-form"' in page
        post(client, "delete", name="Crab")
        assert "not saved" in post(client, "fix", name="low", ha="0", dec="-45").data.decode()
        assert "fence 0 deleted" in post(client, "delete", name="fence 0").data.decode()

    @pytest.mark.parametrize("form", [
        {"name": "a/b", "ra": "1", "dec": "2"}, {"name": "A", "ra": "400", "dec": "2"},
        {"name": "A", "ra": "1", "dec": "north"},
        {"name": "A", "ra": "1", "dec": "2", "half_window_min": "0"}])
    def test_a_bad_target_is_not_saved(self, client, jobs, targets_file, form):
        login(client)
        assert "not saved" in post(client, "set", **form).data.decode()
        assert not targets_file.exists()

    def test_only_a_listed_name_and_a_known_action(self, client, jobs, targets_file):
        login(client)
        post(client, "set", name="A", ra="1", dec="2")
        token = csrf(client)
        for action in ("enable", "disable", "delete"):
            resp = client.post(f"/beams/{action}", data={"_csrf_token": token, "name": "B"})
            assert resp.status_code == 400
        assert client.post("/beams/rename", data={"_csrf_token": token, "name": "A"}).status_code == 404
        assert [t["name"] for t in tracking.read_targets(targets_file)] == ["A"]

    def test_more_windows_than_beams_is_refused(self, client, jobs, targets_file):
        tracking.write_targets(targets_file, [
            {"name": f"t{i}", "ra_deg": 100 + i * 0.1, "dec_deg": 20.0,
             "half_window_min": 10.0, "enabled": i < 16} for i in range(17)])
        login(client)
        body = post(client, "enable", name="t16").data.decode()
        assert "not saved: 17 windows would be open together" in body
        body = post(client, "set", name="new", ra="100.5", dec="20").data.decode()
        assert "not saved: 17 windows" in body
        assert sum(t["enabled"] for t in tracking.read_targets(targets_file)) == 16
        # a target elsewhere on the sky fits
        assert "new set to" in post(client, "set", name="new", ra="200", dec="20").data.decode()
