"""choco Flask application."""

from gevent import monkey
monkey.patch_all()

import logging
import ssl
import stat
import sys
from pathlib import Path

import gevent
import yaml
from flask import Flask

from .archive import ArchiveMonitor
from .auth import init_auth, parse_proxy_auth, parse_trusted_hosts
from .datafiles import DataFileScan
from .jobclient import CALIBRATION_ARCHIVE_GLOB, refuse_unknown, STATE_NAME, STATE_ROOT
from .waterfalls import WaterfallStore, site_tz
from .pdbmap import DEFAULT_MAP_FILENAME, PdbMapFile
from .fengine import FengineMonitor
from .fpga import FileArchive, FpgaMonitor, GainArchive, newest_file
from .devices import PduSnmp, SwitchEapi, SwitchSnmp
from .instrument import DEFAULT_WIRING_FILENAME, InstrumentMonitor, WiringFile
from .powerdb import PdbMonitor
from .gnss import TransitMonitor
from .hosttool import run_tool
from .jobstatus import read_state_json
from .state import Registry
from .sync import NODE_STATE_NAME, Orchestrator
from .trigger import parse_config as parse_trigger_config
from .upstream import DEFAULTS as _UPSTREAM_DEFAULTS, Upstream
from .jobdetail import JOBS
from .web import bp
# Each area's routes register on bp when its module is imported.
from . import web_beams, web_configs, web_files, web_fpga, web_power  # noqa: F401

logger = logging.getLogger(__name__)

_DEFAULT_CONFIG = {
    "server": {
        "host": "0.0.0.0",
        "port": 5000,
        "secret_key": "dev-key-change-me",
        "log_level": "INFO",
        "ssl": True,
        "dev_auth": None,
        "trusted_hosts": {},
        "proxy_auth": None,
    },
    "configs_dir": "configs",
    "kotekan": {
        "timeout": 10,
    },
    "sync": {
        "poll_interval": 5,
        "restart_timeout": 10,
        "max_concurrent_pushes": 4,
        "max_retry_interval": 60,
    },
    # The config library's upstream: the kotekan directory the /configs
    # pull mirrors into <configs_dir>/<into>/ (choco/upstream.py).
    "upstream": dict(_UPSTREAM_DEFAULTS),
    "fpga_master": {},
    "fengine_service": {},
    "pdb": {},
    "instrument": {},
    "gnss": {},
    "eop": {},
    "bffs": {},
    "calibration": {},
    "waterfall": {},
    "mapmaker": {},
    "acqnotes": {},
    "vis_files": {},
    # Baseband dump triggers relayed by the site proxy (choco/trigger.py).
    # Off until the block names the proxy (peer) and a secret.
    "baseband_trigger": {},
    # Where the jobs keep their state (systemd's StateDirectory=choco/<job>).
    # choco reads <state_dir>/<job>/... here; a dev instance points it at
    # a scratch directory.  The per-job state_file keys this replaced are
    # refused (see _RETIRED_KEYS).
    "state_dir": str(STATE_ROOT),
}

# Secret keys that ship in a template or a default and were never meant
# to sign anything.  A key this weak is refused at startup, not warned
# about: forging a session cookie needs nothing but the key.
_PLACEHOLDER_SECRETS = frozenset({
    "change-me", "dev-key-change-me", "dev-only-not-a-secret",
})
_MIN_SECRET_LEN = 16

# Config keys that were renamed or moved.  They are refused, not read: a
# key that is silently ignored, or quietly folded into its successor,
# leaves a config.yaml that lies about what is running.  Each entry
# names the fix; extend this table rather than adding a fallback.
_STATE_FIX = ("remove it; every job keeps its files under <state_dir>/<job>/ "
              "(default /var/lib/choco, systemd's StateDirectory) and choco "
              "reads them there")
_RETIRED_KEYS = (
    (("sync", "num_workers"), "rename it to sync.max_concurrent_pushes"),
    (("psu",), "rename the block to pdb:"),
    (("eop", "fpga_master_host"), "move it to a top-level fpga_master.host"),
    (("eop", "fpga_master_port"), "move it to a top-level fpga_master.port"),
    # 2026-10: choco's own LDAP login is gone.  People sign in at the site
    # proxy (Authelia), which also knows their groups.
    (("ldap",), "remove the block: choco has no login of its own; people sign "
                "in through the site proxy (server.proxy_auth) and the hosts in "
                "server.trusted_hosts are signed in by address"),
    # 2026-10: the eop job has its own /etc/choco/eop.yaml like every job
    # (choco.sh install carries these values over into it).
    (("eop", "intervals_before"), "move it to /etc/choco/eop.yaml"),
    (("eop", "intervals_after"), "move it to /etc/choco/eop.yaml"),
    (("eop", "endpoint"), "move it to /etc/choco/eop.yaml"),
    # 2026-10: state paths are a convention shared with the jobs, not
    # configuration -- two copies of the same path only ever drifted.
    (("eop", "state_file"), _STATE_FIX),
    (("bffs", "state_file"), _STATE_FIX),
    (("bffs", "run_file"), _STATE_FIX),
    (("bffs", "manual_file"), _STATE_FIX),
    (("waterfall", "state_file"), _STATE_FIX),
    (("waterfall", "images_dir"), "remove it: choco reads the tree's location from the "
                                  "waterfall job's state.json (waterfalls_dir in "
                                  "/etc/choco/waterfall.yaml)"),
    # 2026-11: the skymap job (the current-sky strip plot) is retired; the
    # observatory page on the site proxy took its place.
    (("skymap",), "remove the block: the skymap job is retired; the site proxy's "
                  "/observatory/ page replaced it"),
    # 2026-12: the eigencal job is retired; the calibration job relays the
    # gains of the nightly pipeline on the calibration host.
    (("eigencal",), "remove the block: the eigencal job is retired; the "
                    "calibration job took its place (calibration: service_unit)"),
    (("mapmaker", "state_file"), _STATE_FIX),
    (("mapmaker", "image_file"), _STATE_FIX + "; the job writes mapmaker/sky.png and daily.png"),
    (("mapmaker", "maps_dir"), _STATE_FIX),
    # 2026-12: the fixed hold-off after each trigger gave way to a data budget.
    (("baseband_trigger", "min_interval_s"),
     "remove it: the relay now limits the data it forwards (write_mb_s, max_backlog_gb, "
     "max_gb_per_day)"),
)


def _refuse_retired_keys(raw: dict) -> None:
    problems = []
    for path, fix in _RETIRED_KEYS:
        node = raw
        for part in path:
            node = node.get(part) if isinstance(node, dict) else None
            if node is None:
                break
        if node is not None:
            problems.append(f"{'.'.join(path)}: {fix}")
    if problems:
        raise ValueError("config.yaml carries retired keys: "
                         + "; ".join(problems))


#: The keys of each block of config.yaml (config.yaml.template documents
#: them).  A key that is in neither is refused: a misspelt key would
#: otherwise run as its default and say nothing.  upstream and
#: baseband_trigger check their own (their modules hold the defaults); a
#: job's block not listed here takes service_unit alone.
_BLOCK_KEYS = {
    "server": ("host", "port", "secret_key", "log_level", "ssl", "ssl_cert", "ssl_key",
               "http_redirect_port", "dev_auth", "trusted_hosts", "proxy_auth"),
    "kotekan": ("timeout",),
    "sync": ("poll_interval", "restart_timeout", "max_concurrent_pushes", "max_retry_interval"),
    "fpga_master": ("host", "port", "timeout", "control", "gain_ttl"),
    "fengine_service": ("host", "port", "timeout", "control"),
    "pdb": ("host", "port", "timeout", "control", "map_file", "kotekan_group"),
    "instrument": ("prometheus_url", "switch_instance", "timeout", "wiring_file", "kotekan_group",
                   "switch_snmp", "switch_eapi", "pdu", "dish_supply"),
    "gnss": ("host", "port", "timeout", "min_quiet_s"),
    "vis_files": ("roots", "ttl", "baseband", "baseband_raw", "baseband_beams", "baseband_dumps",
                  "calibration", "archive"),
    "bffs": ("service_unit", "control"),
    "waterfall": ("service_unit", "ttl", "timezone"),
}


def _refuse_unknown_keys(raw: dict) -> None:
    refuse_unknown(raw, (*_DEFAULT_CONFIG, *JOBS), "config.yaml")
    for name, block in raw.items():
        if isinstance(block, dict) and name not in ("upstream", "baseband_trigger"):
            refuse_unknown(block, _BLOCK_KEYS.get(name, ("service_unit",)), f"config.yaml: {name}")


def load_config(path: str | Path) -> dict:
    """Load configuration from a YAML file, filling in defaults."""
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(
            f"Config file not found: {path}\n"
            f"Copy config.yaml.template to config.yaml and edit it."
        )
    # Warn if config is world-readable (contains secrets)
    mode = path.stat().st_mode
    if mode & stat.S_IROTH:
        logger.warning(
            f"Config file {path} is world-readable. It contains secrets. "
            f"Fix with: chmod 600 {path}"
        )

    with open(path) as f:
        raw = yaml.safe_load(f) or {}

    config = dict(_DEFAULT_CONFIG)
    config["server"] = {**_DEFAULT_CONFIG["server"], **(raw.get("server") or {})}
    config["server"]["port"] = int(config["server"]["port"])
    # Dev mode disables login *and* CSRF, so the only thing standing
    # between it and an unauthenticated cluster control plane is the
    # bind address.  Refuse to start rather than warn: a warning in a
    # scrollback is not a security boundary, and the failure this
    # prevents (a dev instance answering on 0.0.0.0) is silent.
    if config["server"].get("dev_auth"):
        host = str(config["server"].get("host") or "")
        if host not in ("127.0.0.1", "::1", "localhost"):
            raise ValueError(
                f"server.dev_auth is set but server.host is {host!r}. "
                f"Dev mode has no authentication, so it may only bind "
                f"loopback (127.0.0.1). Reach it over an ssh tunnel."
            )
    else:
        # A forged session cookie is a complete login bypass, and forging
        # one needs only the secret key -- so a placeholder is refused on
        # the same reasoning as the bind check above.  Dev mode is exempt:
        # it has no login for a cookie to bypass.  ``choco.sh install``
        # seeds a random key so a fresh install never trips this.
        key = str(config["server"].get("secret_key") or "")
        if key in _PLACEHOLDER_SECRETS or len(key) < _MIN_SECRET_LEN:
            raise ValueError(
                "server.secret_key is a placeholder or shorter than "
                f"{_MIN_SECRET_LEN} characters; it signs the session cookie, "
                "so a guessable one lets anyone log in.  Generate one with: "
                "python3 -c 'import secrets; print(secrets.token_hex(32))'"
            )
    # Validated here as well as in init_auth so a typo in the mapping is a
    # startup error with the offending key named, not a peer silently let
    # in or silently locked out.
    trusted = parse_trusted_hosts(config["server"].get("trusted_hosts"))
    # Likewise proxy_auth, which also checks its peer against trusted_hosts.
    # Dev mode binds loopback, where no proxy can reach it.
    if parse_proxy_auth(config["server"].get("proxy_auth"), trusted) \
            and config["server"].get("dev_auth"):
        raise ValueError("server.proxy_auth and server.dev_auth cannot both be set")
    _refuse_retired_keys(raw)
    _refuse_unknown_keys(raw)
    config["configs_dir"] = raw.get("configs_dir", "configs")
    # The jobs resolve the same root from systemd, so a relative path here
    # would name a different place depending on choco's working directory.
    state_dir = str(raw.get("state_dir") or _DEFAULT_CONFIG["state_dir"])
    if not Path(state_dir).is_absolute():
        raise ValueError(f"state_dir must be an absolute path, not {state_dir!r}")
    config["state_dir"] = state_dir
    # Every other block is the file's mapping over the block's defaults
    # (most have none); an absent block is empty, a scalar where a
    # mapping belongs is a startup error, never an empty block.
    for key, defaults in _DEFAULT_CONFIG.items():
        if key == "server" or not isinstance(defaults, dict):
            continue
        block = raw.get(key)
        if block is not None and not isinstance(block, dict):
            hint = " (enabled: false turns the pull off)" if key == "upstream" else ""
            raise ValueError(f"{key} must be a mapping{hint}")
        config[key] = {**defaults, **(block or {})}
    Upstream.from_config(config["upstream"])  # a bad block is a startup error
    parse_trigger_config(config["baseband_trigger"],
                         (config["server"].get("proxy_auth") or {}).get("secret"))
    return config


def create_app(
    configs_dir: str | Path | None = None,
    config: dict | None = None,
) -> Flask:
    """Create and configure the Flask application.

    Args:
        configs_dir: Override configs directory (convenience for tests).
        config: Full config dict (for tests). If not provided, not loaded here —
                main() handles loading from file for production.
    """
    app = Flask(__name__)

    if config is None:
        config = _DEFAULT_CONFIG

    app.config["SECRET_KEY"] = config["server"]["secret_key"]
    # Session-cookie hardening.  Secure follows server.ssl: choco also runs
    # a plain-HTTP listener that only redirects to HTTPS, and without the
    # flag a browser sends the cookie there in cleartext first; a dev
    # instance is plain HTTP over an ssh tunnel, where a Secure cookie
    # would never be sent back at all.  SameSite=Lax is defence in depth
    # behind the CSRF token; HttpOnly is Flask's default, stated anyway.
    app.config["SESSION_COOKIE_SECURE"] = bool(config["server"].get("ssl", True))
    # Not Flask's default "session": behind the site proxy choco shares a
    # host with other Flask apps (padloper), whose cookie of that name
    # would overwrite choco's and log the user out on every switch.
    app.config["SESSION_COOKIE_NAME"] = "choco_session"
    app.config["SESSION_COOKIE_HTTPONLY"] = True
    app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

    if configs_dir is None:
        configs_dir = config.get("configs_dir", "configs")
    configs_dir = Path(configs_dir).resolve()

    # Initialize registry and sync loop
    kotekan_timeout = int(config["kotekan"]["timeout"])
    registry = Registry(configs_dir, kotekan_timeout=kotekan_timeout)

    sync_cfg = config["sync"]
    orchestrator = Orchestrator(
        registry,
        poll_interval=int(sync_cfg["poll_interval"]),
        restart_timeout=int(sync_cfg["restart_timeout"]),
        max_concurrent_pushes=int(sync_cfg["max_concurrent_pushes"]),
        max_retry_interval=int(sync_cfg["max_retry_interval"]),
        # The server's own state (StateDirectory=choco/server), read when
        # used: a state_dir set later (tests) takes effect.
        state_file=lambda: Path(app.config["state_dir"]) / "server" / NODE_STATE_NAME,
    )

    # Hardware service monitors: separate concern from kotekan polling,
    # used by the service-status strip in the page header.  Instantiated
    # unconditionally so the UI is uniform; unconfigured ones don't poll.
    # With an F-engine service configured, fpga_master is read and
    # controlled through it, and its own port is not used.
    fpga_cfg = config.get("fpga_master") or {}
    fengine_cfg = config.get("fengine_service") or {}
    via_service = bool(fengine_cfg.get("host") and fengine_cfg.get("port"))
    fpga_at = fengine_cfg if via_service else fpga_cfg
    fpga_monitor = FpgaMonitor(
        host=fpga_at.get("host") or None,
        port=fpga_at.get("port") or None,
        timeout=float(fpga_at.get("timeout") or 5.0),
        via_service=via_service,
    )
    # The digital-gain archive is fetched on demand (and cached), not
    # polled: it changes when someone recalibrates, and nothing in the
    # header depends on it.
    gain_archive = GainArchive(
        fpga_monitor.base_url,
        ttl_s=float(fpga_cfg.get("gain_ttl") or GainArchive.DEFAULT_TTL_S),
    )
    # The F-engine service on crs-control: the crate supply and
    # fpga_master's supervisor.
    fengine_monitor = FengineMonitor(
        host=fengine_cfg.get("host") or None,
        port=fengine_cfg.get("port") or None,
        timeout=float(fengine_cfg.get("timeout") or 5.0),
    )
    pdb_cfg = config.get("pdb") or {}
    pdb_monitor = PdbMonitor(
        host=pdb_cfg.get("host") or None,
        port=pdb_cfg.get("port") or None,
        timeout=float(pdb_cfg.get("timeout") or 5.0),
    )
    # The GNSS transit forecast (kvand's gnss-fengine service).  Its
    # boresight is checked against the pointing job's latest array value.
    # The site's zone, for local times beside UTC (the transit and Beams pages)
    app.config["site_tz"] = site_tz((config.get("waterfall") or {}).get("timezone"))
    gnss_cfg = config.get("gnss") or {}
    transit_monitor = TransitMonitor(
        host=gnss_cfg.get("host") or None,
        port=gnss_cfg.get("port") or None,
        timeout=float(gnss_cfg.get("timeout") or 5.0),
        min_quiet_s=gnss_cfg.get("min_quiet_s"),
        pointing=lambda: (read_state_json(Path(app.config["state_dir"]) / "pointing" / STATE_NAME)
                          or {}).get("array_value"),
        tz=app.config["site_tz"],
    )

    # Data-file roots for /files.  The scan runs on demand and is cached:
    # the roots are NFS mounts we would rather not walk on a timer.  Only
    # the DATA tag's small probe is polled.
    vis_cfg = config.get("vis_files") or {}
    datafile_scan = DataFileScan(
        vis_cfg.get("roots") or (),
        ttl_s=float(vis_cfg.get("ttl") or DataFileScan.DEFAULT_TTL_S),
        baseband=vis_cfg.get("baseband") or None,
        baseband_raw=vis_cfg.get("baseband_raw") or None,
        baseband_beams=vis_cfg.get("baseband_beams") or None,
        baseband_dumps=vis_cfg.get("baseband_dumps") or None,
        calibration=vis_cfg.get("calibration") or None,
    )
    # What the remote archive holds of one of those roots and of the
    # baseband dumps: the transfer host's listing, polled on its own
    # interval and read by the page as it stands.
    arc_cfg = vis_cfg.get("archive") or {}
    archive_monitor = ArchiveMonitor(
        host=arc_cfg.get("host"), port=arc_cfg.get("port"),
        root=arc_cfg.get("root"),
        timeout_s=float(arc_cfg.get("timeout") or ArchiveMonitor.DEFAULT_TIMEOUT_S),
        interval_s=float(arc_cfg.get("interval") or 0) or None,
    )

    # The master dish-input <-> power-channel table.  Lives beside
    # nodes.yaml by default, so it version-controls and deploys with the
    # rest of the desired state; re-read on mtime change, never at import.
    map_file = Path(pdb_cfg.get("map_file") or DEFAULT_MAP_FILENAME)
    pdb_map_path = (map_file if map_file.is_absolute()
                    else configs_dir / map_file)

    # The instrument page reads the X-engine NICs from kotekan, the Dell
    # switch over SNMP, the Arista from its eAPI given a read-only account
    # (else Prometheus), and the hand-kept switch wiring beside nodes.yaml,
    # like the PDB map.
    inst_cfg = config.get("instrument") or {}
    wiring_file = Path(inst_cfg.get("wiring_file") or DEFAULT_WIRING_FILENAME)
    eapi_cfg = inst_cfg.get("switch_eapi") or {}
    dell_cfg = inst_cfg.get("switch_snmp") or {}
    pdu_cfg = inst_cfg.get("pdu") or {}
    supply_cfg = inst_cfg.get("dish_supply") or {}
    instrument_monitor = InstrumentMonitor(
        inst_cfg.get("prometheus_url") or None,
        switch_instance=inst_cfg.get("switch_instance") or None,
        wiring=WiringFile(wiring_file if wiring_file.is_absolute() else configs_dir / wiring_file),
        timeout=float(inst_cfg.get("timeout") or 5.0),
        nodes=lambda: [(n.name, f"http://{n.host}:{n.port}") for n in registry.nodes.values()],
        switch_eapi=SwitchEapi(eapi_cfg["url"], eapi_cfg["username"], eapi_cfg["password"],
                               timeout=float(inst_cfg.get("timeout") or 5.0))
        if eapi_cfg.get("url") and eapi_cfg.get("username") else None,
        pdu=PduSnmp(pdu_cfg["host"], str(pdu_cfg.get("community") or "public"),
                    timeout=float(inst_cfg.get("timeout") or 5.0)) if pdu_cfg.get("host") else None,
        # the transfer runs on the host whose socket lists the archive
        transfer_host=arc_cfg.get("host") or None,
        switch_snmp=SwitchSnmp(dell_cfg["host"], str(dell_cfg.get("community") or "public"),
                               timeout=float(inst_cfg.get("timeout") or 5.0)) if dell_cfg.get("host") else None,
        supply=(supply_cfg["exporter"], str(supply_cfg["target"]))
        if supply_cfg.get("exporter") and supply_cfg.get("target") else None,
    )

    # Store on app for access in routes
    app.config["registry"] = registry
    app.config["orchestrator"] = orchestrator
    app.config["fpga_monitor"] = fpga_monitor
    app.config["fpga_cfg"] = fpga_cfg
    app.config["fengine_monitor"] = fengine_monitor
    app.config["fengine_cfg"] = fengine_cfg
    app.config["gain_archive"] = gain_archive
    # The calibration job's newest copy of a night's gains, read from the
    # job's state directory on demand; the path is looked up at each refresh
    # so a state_dir set later (tests) and a new night both take effect.
    app.config["calibration_archive"] = FileArchive(
        lambda: newest_file(Path(app.config["state_dir"]) / "calibration",
                            CALIBRATION_ARCHIVE_GLOB))
    app.config["pdb_monitor"] = pdb_monitor
    app.config["pdb_cfg"] = pdb_cfg
    app.config["transit_monitor"] = transit_monitor
    app.config["pdb_map"] = PdbMapFile(pdb_map_path)
    app.config["instrument_monitor"] = instrument_monitor
    app.config["instrument_cfg"] = inst_cfg
    app.config["state_dir"] = Path(config.get("state_dir") or _DEFAULT_CONFIG["state_dir"])
    # Triggers from outside telescopes: None unless configured.  The record
    # is the server's own state (StateDirectory=choco/server).
    app.config["trigger_cfg"] = parse_trigger_config(
        config.get("baseband_trigger"),
        (config["server"].get("proxy_auth") or {}).get("secret"))
    app.config["trigger_log"] = None
    # Each job's block, as the registry and its page read it.
    for name in JOBS:
        app.config[f"{name}_cfg"] = config.get(name) or {}
    # Read-only view of the tree jobs/waterfall writes, found where the job
    # says it writes it (its state.json).  No greenlet: the images are read
    # on demand from the /files page, not polled.
    app.config["waterfall_store"] = WaterfallStore(
        ttl_s=float(app.config["waterfall_cfg"].get("ttl") or WaterfallStore.DEFAULT_TTL_S),
        state_file=lambda: Path(app.config["state_dir"]) / "waterfall" / STATE_NAME,
    )
    app.config["datafile_scan"] = datafile_scan
    app.config["archive_monitor"] = archive_monitor
    app.config["configs_dir"] = configs_dir
    # None when upstream.enabled is false: the pull button and routes are off.
    app.config["upstream"] = Upstream.from_config(config.get("upstream"))
    # Initialize authentication
    init_auth(app, config)

    app.register_blueprint(bp)

    # Start background sync loop immediately (not deferred to first request)
    gevent.spawn(orchestrator.run)
    if fpga_monitor.configured:
        gevent.spawn(fpga_monitor.run)
    if fengine_monitor.configured:
        gevent.spawn(fengine_monitor.run)
    if pdb_monitor.configured:
        gevent.spawn(pdb_monitor.run)
    if transit_monitor.configured:
        gevent.spawn(transit_monitor.run)
    if datafile_scan.configured:
        gevent.spawn(datafile_scan.run)
    if archive_monitor.configured:
        gevent.spawn(archive_monitor.run)
    if instrument_monitor.configured:
        gevent.spawn(instrument_monitor.run)

    return app


def _start_http_redirect(host: str, http_port: int, https_port: int):
    """Start a background HTTP server that redirects all requests to HTTPS."""
    from flask import redirect, request
    from gevent.pywsgi import WSGIServer

    redirect_app = Flask("choco-redirect")

    @redirect_app.route("/", defaults={"path": ""})
    @redirect_app.route("/<path:path>")
    def _redirect(path):
        url = request.url.replace("http://", "https://", 1)
        # Strip the internal HTTP port — the public HTTPS port (443) is the default
        url = url.replace(f":{http_port}", "", 1)
        return redirect(url, code=301)

    server = WSGIServer((host, http_port), redirect_app, log=None)
    gevent.spawn(server.serve_forever)
    logger.info(f"HTTP redirect: :{http_port} -> :{https_port}")


def _make_ssl_context(server_config: dict) -> ssl.SSLContext | None:
    """Build an SSL context from config, auto-generating a self-signed cert if needed.

    ``ssl: false`` opts out entirely (plain HTTP).  That is a dev-mode
    convenience — a loopback-bound instance reached through an ssh
    tunnel is already encrypted on the wire, and dropping TLS drops the
    cert warning and the self-signed cert's interaction with the
    browser's per-host (port-blind) cookie jar along with it.
    """
    if not server_config.get("ssl", True):
        logger.warning("server.ssl is false. Serving plain HTTP, no TLS")
        return None

    cert = server_config.get("ssl_cert")
    key = server_config.get("ssl_key")

    if cert and key:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(cert, key)
        return ctx

    # Auto-generate a self-signed certificate, persisted to disk so it
    # survives restarts (avoids new browser cert warnings each time).
    # Generated by the openssl CLI — present on any Linux host we deploy
    # to — rather than the `cryptography` package, whose entire (large,
    # Rust-built) dependency existed for these few lines.
    # Under systemd that is the service's own StateDirectory (choco.service
    # runs as User=choco, which cannot write into the venv).
    import os

    state_dir = os.environ.get("STATE_DIRECTORY")
    cert_dir = Path(state_dir) if state_dir else Path(__file__).parent.parent / ".ssl"
    cert_path = cert_dir / "cert.pem"
    key_path = cert_dir / "key.pem"

    if cert_path.exists() and key_path.exists():
        logger.info(f"Using existing self-signed certificate from {cert_path.parent}")
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(str(cert_path), str(key_path))
        return ctx

    logger.info(f"Generating self-signed SSL certificate in {cert_path.parent}")
    cert_path.parent.mkdir(parents=True, exist_ok=True)
    # Pre-create the key file 0600 so it is never world-readable, even
    # briefly — openssl truncates it in place, preserving the mode.
    key_path.touch(mode=0o600)
    done = run_tool(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
         "-keyout", key_path, "-out", cert_path, "-days", "365", "-subj", "/CN=choco"],
        timeout=60, log_level=logging.ERROR)
    if done is None:
        raise RuntimeError(
            "openssl is not installed or did not run. Install it, or set "
            "server.ssl_cert / server.ssl_key to an existing certificate")
    if done.returncode != 0:
        raise RuntimeError(f"openssl failed to generate a certificate: {done.stderr.strip()}")

    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(str(cert_path), str(key_path))
    return ctx


def _sd_notify_ready():
    """Send READY=1 to systemd if running under Type=notify. No-op otherwise."""
    import os
    import socket as _socket
    addr = os.environ.get("NOTIFY_SOCKET")
    if not addr:
        return
    if addr[0] == "@":
        addr = "\0" + addr[1:]
    sock = _socket.socket(_socket.AF_UNIX, _socket.SOCK_DGRAM)
    try:
        sock.sendto(b"READY=1", addr)
    finally:
        sock.close()
    logger.info("Notified systemd: READY=1")


def main():
    """Entry point for the choco command."""
    config_path = sys.argv[1] if len(sys.argv) > 1 else "config.yaml"
    config = load_config(config_path)

    logging.basicConfig(
        level=config["server"]["log_level"],
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )

    # Deduplicate repeated /partials/ polling requests in access logs.
    # Logs the first request per path, then suppresses repeats for 60s.
    import re
    import time

    class _PartialsDedup(logging.Filter):
        _partials_re = re.compile(r'"GET /partials/(\S+)')
        _cooldown = 60

        def __init__(self):
            super().__init__()
            self._last_logged: dict[str, float] = {}

        def filter(self, record: logging.LogRecord) -> bool:
            m = self._partials_re.search(record.getMessage())
            if not m:
                return True
            path = m.group(1)
            now = time.monotonic()
            if now - self._last_logged.get(path, 0) >= self._cooldown:
                self._last_logged[path] = now
                return True
            return False

    access_logger = logging.getLogger("choco.access")
    access_logger.addFilter(_PartialsDedup())

    app = create_app(config=config)
    host = config["server"]["host"]
    port = config["server"]["port"]

    ssl_context = _make_ssl_context(config["server"])

    # Start HTTP->HTTPS redirect server if SSL is enabled
    if ssl_context:
        http_port = config["server"].get("http_redirect_port")
        if http_port:
            _start_http_redirect(host, int(http_port), port)

    # Suppress noisy SSL handshake tracebacks (e.g. clients rejecting self-signed certs)
    if ssl_context:
        hub = gevent.get_hub()
        hub.NOT_ERROR = hub.NOT_ERROR + (ssl.SSLError,)

    scheme = "https" if ssl_context else "http"
    import socket
    display_host = socket.getfqdn() if host in ("0.0.0.0", "::") else host
    logger.info(f"Listening on {host}:{port} - access at {scheme}://{display_host}")
    _sd_notify_ready()

    from gevent.pywsgi import WSGIServer, LoggingLogAdapter
    server_kwargs = {"log": LoggingLogAdapter(access_logger)}
    if ssl_context is not None:
        server_kwargs["ssl_context"] = ssl_context
    server = WSGIServer((host, port), app, **server_kwargs)
    server.serve_forever()


if __name__ == "__main__":
    main()
