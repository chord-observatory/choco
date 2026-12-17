"""Tests for the ``choco`` command-line client (choco/cli.py).

The transport is patched to Flask's test client, whose requests come
from 127.0.0.1, so every command exercises the real routes through the
same localhost bypass a shell on the choco host gets -- no mocked
server, and no network.
"""

import io
import json
import urllib.error
from unittest.mock import patch

import pytest
from tests import fakehttp as responses

from choco import cli
from choco.state import Mode
from choco.sync import ChangeType


@pytest.fixture
def urls():
    """Every URL the CLI asked for, for the tests about where it points."""
    return []


@pytest.fixture
def run(app, urls, monkeypatch, capsys):
    """``run(*argv) -> (exit_code, stdout, stderr)`` with HTTP routed to
    the Flask test client."""
    client = app.test_client()

    def fake_http(method, url, body=None, timeout=60.0):
        urls.append(url)
        base, _, path = url.partition("//")[2].partition("/")
        kwargs = {"method": method}
        if body is not None:
            kwargs["json"] = body
        resp = client.open("/" + path, **kwargs)
        return resp.status_code, resp.get_data(as_text=True)

    monkeypatch.setattr(cli, "_http", fake_http)

    def _run(*argv):
        try:
            code = cli.main(list(argv))
        except SystemExit as e:  # argparse usage errors
            code = e.code
        out, err = capsys.readouterr()
        return code, out, err

    return _run


def _node(app, key):
    return app.config["registry"].get_node(key)


# --- reads ---------------------------------------------------------------

def test_status_is_pretty_json(run):
    job_ok = {"health": "ok", "state_mtime": None, "result": "success",
              "systemd": True, "active_state": None, "sub_state": None,
              "exit_status": None, "state_file": None, "unit": "test.service"}
    with patch("choco.web.job_status", return_value=job_ok):
        code, out, err = run("status")
    assert code == 0 and err == ""
    data = json.loads(out)
    assert data["up"] is True
    assert data["nodes"]["total"] == 3
    assert "\n  " in out  # indented, not a single line


def test_nodes_table_names_a_hold(run, app):
    cx1 = app.config["registry"].get_node("cx/cx1")
    app.config["orchestrator"].hold(cx1, "after a restart of choco, it runs, and was last set idle")
    code, out, _ = run("nodes")
    row = next(r for r in out.splitlines() if r.startswith("cx/cx1"))
    assert code == 0 and row.endswith("held: after a restart of choco, it runs, and was last set idle")


def test_nodes_table_and_raw_json(run):
    code, out, err = run("nodes")
    assert code == 0 and err == ""
    header, *rows = out.splitlines()
    assert header.split() == ["KEY", "STATUS", "CONFIG", "UPDATABLE", "STARTED", "MODE",
                              "VERSION", "WORKER", "ERROR"]
    keys = [r.split()[0] for r in rows if r.startswith(("cx/", "recv/"))]
    assert keys == ["cx/cx1", "cx/cx2", "recv/recv1"]
    # Fresh registries are in maintenance; the table says so.  Nothing has
    # been polled, so nothing runs ("none" in both state columns).
    assert all(r.split()[2:6] == ["none", "none", "no", "maintenance"]
               for r in rows if r.startswith("cx/"))
    assert "total 3" in out

    code, out, err = run("nodes", "-j")
    assert code == 0
    assert json.loads(out)["summary"]["total"] == 3


def test_get_any_endpoint(run):
    code, out, err = run("get", "/api/nodes")
    assert code == 0
    assert set(json.loads(out)["groups"]) == {"cx", "recv"}

    code, out, err = run("get", "/api/config/cx")
    assert code == 0
    assert json.loads(out) == {"num_elements": 2048}

    code, out, err = run("get", "api/nodes")
    assert code == 1
    assert "must start with '/'" in err


# --- desired state -------------------------------------------------------

def test_stop_and_start_take_several_targets(run, app):
    for key in ("cx/cx1", "cx/cx2", "recv/recv1"):
        _node(app, key).started = True

    code, out, err = run("stop", "cx", "recv/recv1")
    assert code == 0 and err == ""
    assert all(not _node(app, k).started
               for k in ("cx/cx1", "cx/cx2", "recv/recv1"))
    # One reply per target, both printed.
    assert out.count('"status": "ok"') == 2
    # Each node's worker was woken with a POLL, as the dashboard does.
    for key in ("cx/cx1", "cx/cx2", "recv/recv1"):
        assert [i.type for i in _node(app, key)._queue] == [ChangeType.POLL]

    code, out, err = run("start", "cx/cx2")
    assert code == 0
    assert _node(app, "cx/cx2").started is True
    assert _node(app, "cx/cx1").started is False


def test_maint_on_off(run, app):
    code, out, err = run("maint", "off", "cx/cx1")
    assert code == 0
    assert _node(app, "cx/cx1").maintenance is False
    assert _node(app, "cx/cx2").maintenance is True

    code, out, err = run("maint", "on", "cx")
    assert code == 0
    assert _node(app, "cx/cx1").maintenance is True

    code, out, err = run("maint", "sideways", "cx")
    assert code == 1
    assert "invalid choice" in err


def test_mode(run, app):
    code, out, err = run("mode", "development", "cx/cx1")
    assert code == 0, err
    assert _node(app, "cx/cx1").mode is Mode.DEVELOPMENT
    # Development to normal is refused, for the whole group.
    code, out, err = run("mode", "normal", "cx")
    assert code == 1
    assert "put it in maintenance first" in err
    assert _node(app, "cx/cx1").mode is Mode.DEVELOPMENT
    assert _node(app, "cx/cx2").maintenance is True
    # maint off lifts only the nodes in maintenance.
    code, out, err = run("maint", "off", "cx")
    assert code == 0, err
    assert _node(app, "cx/cx1").mode is Mode.DEVELOPMENT
    assert _node(app, "cx/cx2").mode is Mode.NORMAL
    code, out, err = run("mode", "sideways", "cx")
    assert code == 1
    assert "invalid choice" in err


def test_bad_target_is_rejected_before_anything_is_sent(run, app, urls):
    _node(app, "cx/cx1").started = True
    code, out, err = run("stop", "cx", "cx/cx1/extra")
    assert code == 1
    assert "target must be <group> or <group>/<node>" in err
    assert urls == []
    assert _node(app, "cx/cx1").started is True


def test_unknown_group_is_exit_1_with_the_servers_error(run):
    code, out, err = run("start", "nope")
    assert code == 1
    assert "HTTP 404" in err and "Group 'nope' not found" in err
    assert json.loads(out)["error"].startswith("Group 'nope'")


# --- config pushes -------------------------------------------------------

def test_push_from_file_and_stdin(run, app, tmp_path, monkeypatch):
    submitted = []
    orch = app.config["orchestrator"]
    orch.submit_node = lambda key, item: submitted.append((key, item))
    orch
    text = "num_elements: 4096\nlog_level: debug\n"
    path = tmp_path / "new.yaml"
    path.write_text(text)
    code, out, err = run("push", "cx/cx1", str(path))
    assert code == 0 and err == ""
    assert json.loads(out)["status"] == "queued"
    assert [(i.type, k, i.config_content) for k, i in submitted] == \
        [(ChangeType.BASE_CONFIG, "cx/cx1", text)]

    submitted.clear()
    monkeypatch.setattr("sys.stdin", io.StringIO(text))
    code, out, err = run("push", "cx", "-")
    assert code == 0
    assert [(k, i.config_content) for k, i in submitted] == \
        [("cx/cx1", text), ("cx/cx2", text)]

    submitted.clear()
    path.write_text("not: [valid")
    code, out, err = run("push", "cx/cx1", str(path))
    assert code == 1
    assert "HTTP 400" in err and "Invalid config" in err
    assert submitted == []

    code, out, err = run("push", "cx/cx1", str(tmp_path / "missing.yaml"))
    assert code == 1 and "missing.yaml" in err


def test_set_takes_a_literal_a_file_or_stdin(run, app, tmp_path, monkeypatch):
    submitted = []
    app.config["orchestrator"].submit_node = lambda key, item: submitted.append((key, item))
    values = {"bad_inputs": [1, 2], "update_id": "x"}

    code, out, err = run("set", "cx/cx1", "updatable_config/bad_inputs",
                         json.dumps(values))
    assert code == 0 and err == ""
    _, item = submitted.pop()
    assert (item.type, item.endpoint, item.values) == \
        (ChangeType.UPDATABLE_CONFIG, "updatable_config/bad_inputs", values)

    path = tmp_path / "values.json"
    path.write_text(json.dumps(values))
    code, out, err = run("set", "cx/cx1", "updatable_config/bad_inputs",
                         "@" + str(path))
    assert code == 0
    assert submitted.pop()[1].values == values

    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(values)))
    code, out, err = run("set", "cx/cx1", "updatable_config/bad_inputs", "-")
    assert code == 0
    assert submitted.pop()[1].values == values

    code, out, err = run("set", "cx/cx1", "updatable_config/bad_inputs",
                         "{not json")
    assert code == 1 and "error:" in err and submitted == []

    code, out, err = run("set", "cx/cx1", "updatable_config/bad_inputs",
                         "values.json")
    assert code == 1 and "write @values.json" in err and submitted == []


# --- one-off configs -----------------------------------------------------

@pytest.fixture
def quiet_cluster(app):
    """No REST write leaves the process; probes answer per ``statuses``."""
    from choco.state import Node, NodeStatus
    statuses = {}
    calls = []

    def get_status(node):
        return statuses.get(node.key, NodeStatus.IDLE)

    def start(node, config, *, override_maintenance=False):
        if node.key in app.config["registry"].nodes:
            calls.append((node.key, config))
        return True

    with patch.object(Node, "get_status", get_status), \
         patch.object(Node, "start", start), \
         patch.object(Node, "kill", lambda self: True), \
         patch.object(Node, "get_version_info", lambda self: None):
        yield statuses, calls


def test_oneshot_reports_started_and_skipped(run, app, tmp_path, quiet_cluster):
    from choco.state import NodeStatus
    statuses, calls = quiet_cluster
    statuses["cx/cx2"] = NodeStatus.STARTED
    path = tmp_path / "once.yaml"
    path.write_text("num_elements: 8\n")

    code, out, err = run("oneshot", "cx", str(path))
    assert code == 0 and err == ""
    body = json.loads(out)
    assert body["started"] == ["cx/cx1"]
    assert body["skipped"] == {"cx/cx2": "running"}
    assert calls == [("cx/cx1", {"num_elements": 8})]


def test_oneshot_with_nothing_started_is_exit_1(run, app, tmp_path, quiet_cluster):
    from choco.state import NodeStatus
    statuses, calls = quiet_cluster
    statuses["cx/cx1"] = NodeStatus.STARTED
    path = tmp_path / "once.yaml"
    path.write_text("num_elements: 8\n")

    code, out, err = run("oneshot", "cx/cx1", str(path))
    assert code == 1
    assert "HTTP 409" in err
    assert json.loads(out)["skipped"] == {"cx/cx1": "running"}
    assert calls == []


# --- where it points, and when it cannot ---------------------------------

def test_url_flag_and_environment(run, urls, monkeypatch):
    run("status")
    assert urls[-1] == "https://localhost:5000/api/status"

    run("--url", "http://127.0.0.1:5050/", "status")
    assert urls[-1] == "http://127.0.0.1:5050/api/status"

    monkeypatch.setenv("CHOCO_URL", "http://dev:1")
    run("status")
    assert urls[-1] == "http://dev:1/api/status"


def test_unreachable_is_exit_2(monkeypatch, capsys):
    def refused(method, url, body=None, timeout=60.0):
        raise urllib.error.URLError("connection refused")
    monkeypatch.setattr(cli, "_http", refused)
    code = cli.main(["status"])
    out, err = capsys.readouterr()
    assert code == 2
    assert "cannot reach choco at https://localhost:5000" in err
    assert "connection refused" in err
    assert out == ""


def test_help_command_and_bare_invocation(run):
    for argv in ((), ("help",)):
        code, out, err = run(*argv)
        assert code == 0 and err == ""
        assert out.startswith("usage: choco ")
        assert "oneshot" in out and "help" in out

    code, out, err = run("help", "push")
    assert code == 0
    assert out.startswith("usage: choco push ")
    assert "base config" in out

    code, out, err = run("help", "nope")
    assert code == 1
    assert "unknown command 'nope'" in err


def test_url_is_accepted_after_the_command_too(run, urls):
    code, out, err = run("nodes", "--url", "http://x:1")
    assert code == 0
    assert urls[-1] == "http://x:1/api/nodes/status"


def test_target_path_quotes_and_validates():
    assert cli.target_path("cx") == "/cx"
    assert cli.target_path("cx/cx19") == "/cx/cx19"
    assert cli.target_path("/cx/a b/") == "/cx/a%20b"
    for bad in ("", "/", "cx//cx1", "cx/cx1/x"):
        with pytest.raises(ValueError):
            cli.target_path(bad)


def test_login_redirect_is_an_error_not_followed(monkeypatch, capsys):
    """Off the choco host the API answers with a redirect to /login;
    a CLI that followed it would print the login form and exit 0."""
    html = '<!doctype html><title>Redirecting...</title>'
    monkeypatch.setattr(cli, "_http", lambda *a, **k: (302, html))
    for argv in (["status"], ["nodes"], ["stop", "cx"]):
        code = cli.main(argv)
        out, err = capsys.readouterr()
        assert code == 1, argv
        assert out == ""  # the HTML is noise
        assert "HTTP 302" in err and "login" in err and "--url" in err


def test_broken_pipe_is_not_an_error(monkeypatch, capsys):
    """`choco nodes | head`: the reader closing the pipe must not be
    reported as choco being unreachable (BrokenPipeError is an OSError)."""
    def boom(*a, **k):
        raise BrokenPipeError(32, "Broken pipe")
    monkeypatch.setattr(cli, "_emit", boom)
    monkeypatch.setattr(cli, "_http", lambda *a, **k: (200, "{}"))
    code = cli.main(["status"])
    out, err = capsys.readouterr()
    assert code == 0
    assert err == ""


def test_unreadable_file_is_exit_1(run, tmp_path):
    code, out, err = run("push", "cx/cx1", str(tmp_path))  # a directory
    assert code == 1
    assert "error:" in err and "cannot reach" not in err


def test_usage_lines_read_as_placeholders(run):
    code, out, err = run("help", "oneshot")
    assert out.splitlines()[0] == \
        "usage: choco oneshot [-h] [--url URL] <target> <file>"
    code, out, err = run("help", "maint")
    assert out.splitlines()[0] == \
        "usage: choco maint [-h] [--url URL] on|off <target> [<target> ...]"
    code, out, err = run("help", "set")
    assert "<target> <endpoint> <json|@file|->" in out.splitlines()[0]


def test_usage_error_is_exit_1(capsys):
    with pytest.raises(SystemExit) as e:
        cli.main(["frobnicate"])
    assert e.value.code == 1
    assert "invalid choice" in capsys.readouterr().err


# --- config library ------------------------------------------------------

def test_config_put_ls_get_and_use(run, app, configs_dir, tmp_path):
    from choco.state import Node, NodeStatus

    src = tmp_path / "t.j2"
    src.write_text("telescope: {name: cli}\n")
    code, out, err = run("config", "put", "chord/telescope.j2", str(src))
    assert code == 0 and err == ""
    body = json.loads(out)
    assert body["status"] == "saved" and body["created"] is True
    assert (configs_dir / "chord" / "telescope.j2").read_text() == \
        "telescope: {name: cli}\n"

    code, out, err = run("config", "ls")
    assert code == 0
    assert out.splitlines()[0].startswith("PATH")
    assert "chord/telescope.j2" in out and "cx/cx1.yaml" in out
    code, out, err = run("config", "ls", "-j")
    assert any(f["path"] == "chord/telescope.j2"
               for f in json.loads(out)["files"])

    code, out, err = run("config", "get", "chord/telescope.j2")
    assert code == 0 and out == "telescope: {name: cli}\n"

    with patch.object(Node, "get_status", return_value=NodeStatus.IDLE):
        code, out, err = run("config", "use", "cx/cx1", "chord/telescope.j2")
    assert code == 0 and json.loads(out)["status"] == "reloaded"
    assert _node(app, "cx/cx1").config_filename == "chord/telescope.j2"
    assert _node(app, "cx/cx1").rendered_config == {"telescope": {"name": "cli"}}
    assert _node(app, "cx/cx2").explicit_config is None
    assert all(n.maintenance for n in app.config["registry"].nodes.values())

    with patch.object(Node, "get_status", return_value=NodeStatus.IDLE):
        code, out, err = run("config", "use", "cx/cx1", "none")
    assert code == 0
    assert _node(app, "cx/cx1").explicit_config is None
    assert _node(app, "cx/cx1").config_filename == "cx/cx1.yaml"


def test_config_put_pause(run, app, configs_dir, tmp_path):
    """``put --pause`` puts the nodes the file re-renders in maintenance
    before the write, as a pull does; vars.yaml re-renders every node."""
    nodes = app.config["registry"].nodes
    for n in nodes.values():
        n.mode = Mode.NORMAL
    src = tmp_path / "vars.yaml"
    src.write_text("dish_coelev_deg: -27.3\n")
    code, out, err = run("config", "put", "vars.yaml", str(src))
    assert code == 0, err
    body = json.loads(out)
    assert body["paused"] == [] and set(body["reloaded"]) == set(nodes)
    assert not any(n.maintenance for n in nodes.values())

    src.write_text("dish_coelev_deg: -8.6\n")
    code, out, err = run("config", "put", "--pause", "vars.yaml", str(src))
    assert code == 0, err
    body = json.loads(out)
    assert set(body["paused"]) == set(nodes)
    assert all(n.maintenance for n in nodes.values())
    assert (configs_dir / "vars.yaml").read_text() == "dish_coelev_deg: -8.6\n"

    # Already paused nodes are not named again.
    src.write_text("dish_coelev_deg: 0.0\n")
    code, out, err = run("config", "put", "--pause", "vars.yaml", str(src))
    assert code == 0 and json.loads(out)["paused"] == []


def test_config_errors_are_the_servers(run, tmp_path):
    code, out, err = run("config", "get", "chord/absent.j2")
    assert code == 1 and "HTTP 404" in err
    src = tmp_path / "t.j2"
    src.write_text("x: 1\n")
    code, out, err = run("config", "put", "../escape.j2", str(src))
    assert code == 1 and "HTTP 400" in err
    code, out, err = run("config", "use", "cx/cx1", "chord/absent.j2")
    assert code == 1 and "HTTP 404" in err
    code, out, err = run("config", "put", "chord/x.j2", str(tmp_path / "missing"))
    assert code == 1 and "missing" in err


# --- the upstream pull ---------------------------------------------------

@responses.activate
def test_config_pull_dry_run_then_pull(run, configs_dir):
    from choco.upstream import git_blob_sha

    commit = "b29e72d4e" + "f" * 31
    data = b"telescope: {name: upstream}\n"
    responses.get("https://api.github.com/repos/kotekan/kotekan/commits/chord",
                  json={"sha": commit})
    responses.get("https://api.github.com/repos/kotekan/kotekan/contents/"
                  f"config/chord?ref={commit}",
                  json=[{"name": "telescope.j2", "type": "file",
                         "sha": git_blob_sha(data), "size": len(data)}])
    responses.get(f"https://raw.githubusercontent.com/kotekan/kotekan/{commit}"
                  "/config/chord/telescope.j2", body=data)

    code, out, err = run("config", "pull", "-n")
    assert code == 0 and err == ""
    body = json.loads(out)
    assert body["status"] == "planned" and body["added"] == ["chord/telescope.j2"]
    assert not (configs_dir / "chord" / "telescope.j2").exists()

    code, out, err = run("config", "pull")
    assert code == 0
    body = json.loads(out)
    assert body["status"] == "pulled" and body["commit"] == commit
    assert (configs_dir / "chord" / "telescope.j2").read_bytes() == data
    assert "Pulled kotekan/kotekan@chord:config/chord" in body["summary"]


@responses.activate
def test_config_pull_failure_is_the_servers(run):
    responses.get("https://api.github.com/repos/kotekan/kotekan/commits/chord",
                  status=404, json={"message": "Not Found"})
    code, out, err = run("config", "pull")
    assert code == 1 and "HTTP 502" in err and "GitHub" in err
