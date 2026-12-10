"""Shared fixtures: a choco app over a small two-group registry.

``configs_dir`` / ``app`` / ``client`` serve every route-level suite
(test_web_*, test_cli, ...).  A module that needs a different registry
defines its own fixture of the same name, which overrides these.
"""

import tempfile

import pytest
import yaml

from choco.app import _DEFAULT_CONFIG, create_app
from choco.auth import _users
from tests.helpers import JOB_STUB

# No app a test creates keeps its state in the host's /var/lib/choco: the
# sync loop reads the node modes there when it starts, and writes them.
# Set here for an app created while the tests are collected
# (test_route_auth), and per test below.
_SHIPPED_STATE_DIR = _DEFAULT_CONFIG["state_dir"]
_COLLECTION_STATE = tempfile.TemporaryDirectory(prefix="choco-test-state-")
_DEFAULT_CONFIG["state_dir"] = _COLLECTION_STATE.name


@pytest.fixture
def shipped_state_dir(monkeypatch):
    """The default ``state_dir`` as choco ships it, back in place for a
    test of the default itself (which must not create an app)."""
    monkeypatch.setitem(_DEFAULT_CONFIG, "state_dir", _SHIPPED_STATE_DIR)
    return _SHIPPED_STATE_DIR


@pytest.fixture(autouse=True)
def scratch_state_dir(tmp_path, monkeypatch):
    """The default ``state_dir`` is this test's own scratch directory, so
    one test's node modes are never another's to restore."""
    monkeypatch.setitem(_DEFAULT_CONFIG, "state_dir", str(tmp_path / "default-state"))


@pytest.fixture(autouse=True)
def clear_users():
    """The in-memory user store is per process: empty it around each test."""
    _users.clear()
    yield
    _users.clear()


@pytest.fixture
def configs_dir(tmp_path):
    """Temporary configs directory with a starting set of two groups."""
    nodes = {
        "groups": {
            "cx": {
                "cx1": {"host": "cx1.example", "port": 12048},
                "cx2": {"host": "cx2.example", "port": 12048},
            },
            "recv": {
                "recv1": {"host": "recv1.example", "port": 12048},
            },
        }
    }
    (tmp_path / "nodes.yaml").write_text(yaml.safe_dump(nodes))
    (tmp_path / "cx").mkdir()
    (tmp_path / "cx" / "cx1.yaml").write_text("num_elements: 2048\n")
    (tmp_path / "cx" / "cx2.yaml").write_text("num_elements: 2048\n")
    (tmp_path / "recv").mkdir()
    (tmp_path / "recv" / "recv1.yaml").write_text("buffer_depth: 12\n")
    return tmp_path


@pytest.fixture
def app(configs_dir, tmp_path):
    app = create_app(configs_dir=configs_dir)
    app.config["TESTING"] = True
    # The jobs' state root.  A scratch directory, never /var/lib/choco:
    # the host running the tests may have real job state there.
    app.config["state_dir"] = tmp_path / "state"
    return app


@pytest.fixture
def client(app):
    return app.test_client()


@pytest.fixture
def jobs(monkeypatch):
    """systemd stubbed out: every job's ``job_status`` is ``JOB_STUB``
    (``jobs(**fields)`` changes what they all report) and no job has a
    timer.  The hermetic default for any page that lists the services."""
    state = dict(JOB_STUB)
    monkeypatch.setattr("choco.web.job_status", lambda *a, **k: dict(state))
    monkeypatch.setattr("choco.web.timer_status", lambda *a, **k: None)

    def set_fields(**fields):
        state.clear()
        state.update(JOB_STUB, **fields)
    return set_fields
