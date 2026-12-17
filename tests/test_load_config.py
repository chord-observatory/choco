"""load_config refuses retired keys instead of quietly reading them, and
resolves the one state root the jobs share."""

import pytest

from choco.app import load_config

_VALID = "server:\n  secret_key: 0123456789abcdef0123456789abcdef\n"


def _load(tmp_path, extra: str):
    path = tmp_path / "config.yaml"
    path.write_text(_VALID + extra)
    return load_config(path)


class TestRetiredKeys:
    def test_clean_config_loads(self, tmp_path):
        cfg = _load(tmp_path, "pdb:\n  host: p\n  port: 5000\n"
                              "eop:\n  service_unit: choco-eop-broadcast.service\n")
        assert cfg["pdb"]["host"] == "p"

    @pytest.mark.parametrize("extra, fix", [
        ("sync:\n  num_workers: 4\n", "max_concurrent_pushes"),
        ("psu:\n  host: p\n", "pdb:"),
        ("eop:\n  fpga_master_host: chive\n", "fpga_master.host"),
        ("eop:\n  fpga_master_port: 54321\n", "fpga_master.port"),
        # 2026-10: the eop job's own settings moved to its own config
        ("eop:\n  intervals_before: 2\n", "/etc/choco/eop.yaml"),
        # 2026-10: choco has no login of its own
        ("ldap:\n  host: ldaps://ipa.example\n", "server.proxy_auth"),
        ("ldap:\n  host:\n  port: 636\n", "server.proxy_auth"),
        ("eop:\n  endpoint: earth_rotation_data\n", "/etc/choco/eop.yaml"),
        # 2026-10: state paths are a convention, not configuration
        ("eop:\n  state_file: /var/lib/choco/eop/state.json\n", "state_dir"),
        ("bffs:\n  state_file: /var/lib/choco/bffs/state.json\n", "state_dir"),
        ("bffs:\n  run_file: /var/lib/choco/bffs/run.json\n", "state_dir"),
        ("bffs:\n  manual_file: /x/manual.yaml\n", "state_dir"),
        # 2026-12: the trigger relay's fixed hold-off gave way to a data budget
        ("baseband_trigger:\n  min_interval_s: 600\n", "max_backlog_gb"),
        # 2026-12: the eigencal job is retired, block and all
        ("eigencal:\n  service_unit: choco-eigencal.service\n", "eigencal job is retired"),
        ("waterfall:\n  state_file: /x/state.json\n", "state_dir"),
        # 2026-11: the skymap job is retired, block and all
        ("skymap:\n  service_unit: choco-skymap.service\n", "/observatory/"),
        ("skymap:\n  image_file: /x/skymap.png\n", "skymap job is retired"),
        ("mapmaker:\n  state_file: /x/s.json\n", "state_dir"),
        ("mapmaker:\n  image_file: /x/m.png\n", "mapmaker/sky.png"),
    ])
    def test_each_retired_key_is_refused_with_the_fix(self, tmp_path, extra, fix):
        with pytest.raises(ValueError, match=fix):
            _load(tmp_path, extra)

    def test_all_problems_reported_at_once(self, tmp_path):
        with pytest.raises(ValueError) as exc:
            _load(tmp_path, "psu:\n  host: p\nsync:\n  num_workers: 2\n")
        assert "psu" in str(exc.value) and "num_workers" in str(exc.value)


class TestStateDir:
    def test_defaults_to_the_systemd_root(self, tmp_path, shipped_state_dir):
        # conftest points the default at a scratch directory; this is
        # the one choco ships.
        assert shipped_state_dir == "/var/lib/choco"
        assert _load(tmp_path, "")["state_dir"] == "/var/lib/choco"

    def test_override_for_a_dev_instance(self, tmp_path):
        assert _load(tmp_path, f"state_dir: {tmp_path}/state\n")["state_dir"] == f"{tmp_path}/state"

    def test_relative_root_is_refused(self, tmp_path):
        with pytest.raises(ValueError, match="absolute"):
            _load(tmp_path, "state_dir: dev/state\n")


class TestUpstream:
    """The config library's ``upstream:`` block: defaults to kotekan's
    config/chord, merged with overrides, and a malformed block is a
    startup error rather than a button that pulls from the wrong place."""

    def test_defaults_to_kotekan_chord(self, tmp_path):
        cfg = _load(tmp_path, "")
        assert cfg["upstream"] == {
            "enabled": True, "repo": "kotekan/kotekan", "ref": "chord",
            "path": "config/chord", "into": "chord", "timeout": 20,
        }

    def test_overrides_merge(self, tmp_path):
        cfg = _load(tmp_path, "upstream:\n  ref: develop\n  timeout: 5\n")
        assert cfg["upstream"]["ref"] == "develop"
        assert cfg["upstream"]["timeout"] == 5
        assert cfg["upstream"]["repo"] == "kotekan/kotekan"

    def test_disabled(self, tmp_path):
        from choco.upstream import Upstream
        cfg = _load(tmp_path, "upstream:\n  enabled: false\n")
        assert cfg["upstream"]["enabled"] is False
        assert Upstream.from_config(cfg["upstream"]) is None

    @pytest.mark.parametrize("extra, message", [
        ("upstream:\n  branch: chord\n", "unknown upstream key"),
        ("upstream:\n  repo: kotekan\n", "owner/name"),
        ("upstream:\n  into: ../etc\n", "upstream.into"),
        ("upstream:\n  path: /\n", "upstream.path"),
        ("upstream: chord\n", "mapping"),
        ("upstream: false\n", "mapping"),
    ])
    def test_malformed_block_is_refused(self, tmp_path, extra, message):
        with pytest.raises(ValueError, match=message):
            _load(tmp_path, extra)


class TestBlocks:
    @pytest.mark.parametrize("extra", ["eop: false\n", "bffs: yes\n", "pdb: chive\n",
                                       "vis_files: /data\n"])
    def test_scalar_block_is_refused(self, tmp_path, extra):
        """A block must be a mapping or absent: a scalar is a typo that
        would otherwise be read as an empty block."""
        with pytest.raises(ValueError, match="must be a mapping"):
            _load(tmp_path, extra)

    def test_absent_blocks_are_empty(self, tmp_path):
        cfg = _load(tmp_path, "")
        assert cfg["eop"] == {} and cfg["vis_files"] == {}
        assert "ldap" not in cfg
        assert cfg["sync"]["poll_interval"] == 5


class TestUnknownKeys:
    """A misspelt key is refused: it would otherwise run as its default."""

    @pytest.mark.parametrize("extra, named", [
        ("fpga_masters:\n  host: h\n", "config.yaml: unknown key fpga_masters"),
        ("sync:\n  poll_intervall: 5\n", "config.yaml: sync: unknown key poll_intervall"),
        ("pointing:\n  timeout: 5\n", "config.yaml: pointing: unknown key timeout"),
        ("instrument:\n  switch_eapi:\n    url: u\n  wiring: w.csv\n", "instrument: unknown key wiring"),
    ])
    def test_refused_and_named(self, tmp_path, extra, named):
        with pytest.raises(ValueError, match=named):
            _load(tmp_path, extra)

    def test_a_jobs_block_takes_its_unit(self, tmp_path):
        _load(tmp_path, "tracking:\n  service_unit: choco-tracking.service\n")

    def test_the_template_names_only_known_keys(self, tmp_path):
        """config.yaml.template documents every key; this keeps it and
        ``app._BLOCK_KEYS`` in step."""
        from pathlib import Path
        text = (Path(__file__).parent.parent / "config.yaml.template").read_text()
        path = tmp_path / "config.yaml"
        path.write_text(text.replace("change-me", "0123456789abcdef0123456789abcdef"))
        load_config(path)
