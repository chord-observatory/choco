"""Flask routes for the choco web UI: the blueprint, what every page area
shares, the menu, sign-in, the job pages, the front page, the X-engine
pages and the JSON API.

The config library, the data files, the F-engine, the power pages and
the beam pages are in ``web_configs``, ``web_files``, ``web_fpga``,
``web_power`` and ``web_beams``: routes of this one blueprint, registered
when ``app.py`` imports them.
"""

import base64
import hashlib
import json
import logging
import re
import secrets
import time
from pathlib import Path
from urllib.parse import quote, urlsplit

import gevent
from flask import (abort, Blueprint, current_app, flash, redirect, render_template, request,
                   Response, send_file, session, url_for)

from . import auth, beam, dishlabels, library, trigger
from .auth import current_user, localhost_or_login_required, login_required, logout_user
from .datafiles import human_bytes
from .gnss import timeline as transit_timeline
from .devices import CRATE_OUTLET, SWITCH_OUTLET
from .flowchart import flow_diagram
from .instrument import (board_layout, host_health, outlet_watts, overview as instrument_overview,
                         PAGE_POLL_S, transfer_state)
from .jobclient import STATE_ROOT
from .jobdetail import JOB_DETAILS, job_manual_path, JOBS, MAPMAKER_IMAGES, same_path
from .jobstatus import job_logs, job_status, read_state_json, timer_status
from .manualflags import toggle_manual_flag
from .metrics import render as render_metrics
from .pipeline_svg import PIPELINE_LAYOUTS, render_dot_svg, sanitize_pipeline_svg
from .powerdb import bus_grids, channel_state
from .state import find_updatable_blocks, fits_block, Mode, NodeStatus, validate_nodes_payload
from .sync import ChangeItem, ChangeType
from .timefmt import ago, fmt_utc, utc_minute
from .tones import (data_tone, data_word, job_label, job_tone, mode_tone, mode_word,
                    monitor_label, monitor_tone, node_tone, worst_tone)
from .updatable import (endpoint_block, fleet_rows, FULL_MAX, node_states,
                        summarize as summarize_block, switch_values)

logger = logging.getLogger(__name__)

bp = Blueprint("web", __name__)

# Module import happens once at startup, so this doubles as the process
# start time (surfaced via /api/status and /metrics).
_STARTED_AT = time.time()


# --- Shared by every page area -------------------------------------------------


def _csrf_token() -> str:
    if "_csrf_token" not in session:
        session["_csrf_token"] = secrets.token_hex(32)
    return session["_csrf_token"]


def _check_csrf():
    auth.require_csrf_token(request.form.get("_csrf_token", ""))


def _check_csrf_header():
    """CSRF check for JSON POSTs: token comes in via an ``X-CSRF-Token`` header."""
    auth.require_csrf_token(request.headers.get("X-CSRF-Token", ""))


@bp.app_context_processor
def inject_csrf():
    return {"csrf_token": _csrf_token}


def _registry():
    return current_app.config["registry"]


def _orchestrator():
    return current_app.config["orchestrator"]


def _component(key: str):
    """The app's *key* -- a monitor, an archive, the scan, the store --
    when it is there and configured, else None: one test per route, not
    two."""
    obj = current_app.config.get(key)
    return obj if obj is not None and obj.configured else None


def _state_root() -> Path:
    """Where the jobs keep their files: ``state_dir`` (default
    ``/var/lib/choco``), the root systemd's ``StateDirectory=choco/<job>``
    lays out.  Everything choco reads back from a job sits under it."""
    return Path(current_app.config.get("state_dir") or STATE_ROOT)


def _audit_user() -> str:
    """Who to name in an audit line: the session user, else the caller's
    address (the localhost bypass has no session)."""
    return getattr(current_user, "username", None) or request.remote_addr


def _control_reply(partial: str, context: dict, notice: tuple[str, str] | None = None):
    """Reply to a dashboard control: *partial* for htmx, with *notice*
    (category, text) as its out-of-band flash when there is one; else
    the flash and the dashboard."""
    if request.headers.get("HX-Request"):
        return render_template(partial, **context, notice=notice)
    if notice:
        flash(notice[1], notice[0])
    return redirect(url_for("web.dashboard"))


def _send_png(path: Path | None):
    """A job's PNG as it stands, revalidated on every request."""
    if path is None or not path.is_file():
        abort(404)
    return send_file(path, mimetype="image/png", conditional=True, max_age=0)


# Kotekan buffer names are config keys; anything else is rejected before
# the name is placed in a kotekan URL path.
_BUFFER_NAME_RE = re.compile(r"[A-Za-z0-9_.\-]+")

# Bounds for the buffer-data proxy: the default keeps a 5 s poll cheap;
# the cap keeps one request from streaming a whole 400 MB voltage frame
# through choco.  These are byte counts of frame *prefix* — every pathfinder
# buffer is C-order with time leading, so a prefix is complete early
# timesamples with all inner structure intact.
_BUFFER_DATA_DEFAULT_LEN = 4 * 1024 * 1024

_BUFFER_DATA_MAX_LEN = 32 * 1024 * 1024


def _len_arg():
    """The ``len`` query parameter of a data request, clamped to the cap,
    with the error reply when it is not a non-negative integer."""
    try:
        length = int(request.args.get("len", _BUFFER_DATA_DEFAULT_LEN))
    except ValueError:
        length = -1
    if length < 0:
        return None, ({"error": "'len' must be a non-negative integer"}, 400)
    return min(length, _BUFFER_DATA_MAX_LEN), None


def _journal_lines_arg() -> int:
    """How many journal lines a page asked for (``?lines=``), 10 to 1000."""
    try:
        nlines = int(request.args.get("lines", 100))
    except (TypeError, ValueError):
        nlines = 100
    return max(10, min(nlines, 1000))


bp.add_app_template_filter(human_bytes, "filesize")
bp.add_app_template_filter(utc_minute, "utc_minute")
# A state's tone and word, by the one rule (choco.tones), in every template.
for _f in (monitor_tone, monitor_label, job_tone, job_label, node_tone, mode_tone, mode_word,
           data_tone, data_word):
    bp.add_app_template_global(_f)


# --- The menu, and the health behind its tags ----------------------------------


#: Stellarium: the public sky view (chord-observatory/chord-stellarium, on
#: GitHub Pages), which replaced choco's skymap job in 2026-11.  Linked at
#: its own address (the site proxy's /observatory/ only redirects there),
#: so the link works over an ssh tunnel too.
STELLARIUM_URL = "https://chord-observatory.github.io/chord-stellarium/"

#: The menu: groups of pages, each item ``(label, href, badge, also)``.
#: ``badge`` names the health snapshot the item's tag shows (``nodes``, a
#: monitor, ``data`` or a job; None for a plain link).  An item is
#: current for its href and everything under it, plus the paths in
#: ``also`` (a path, or a prefix ending in /); the longest match wins, so
#: a node page is X-engine and the registry editor Node registry.  The front
#: page is the CHOCO mark's, not an item's.  ``_menu.html`` renders it;
#: ``menu_group`` is the active group, for a page's crumb.  An https://
#: href is another site's page, linked as it stands and never current.
MENU = (
    ("Instrument", (
        ("X-engine", "/nodes", "nodes", ("/nodes/edit/", "/pipeline/", "/plot/")),
        ("Switch", "/switch", "instrument", ()),
        ("F-engine", "/fpga", "fpga", ("/service/fpga",)),
    )),
    ("Power", (
        ("Analog power", "/power/analog", "power", ("/service/power", "/service/pdb")),
        ("Rack power", "/power/rack", "rack", ()),
    )),
    ("Positioning", (
        ("Earth orientation", "/service/eop", "eop", ()),
        ("Dish pointing", "/service/pointing", "pointing", ()),
        ("GNSS transits", "/transits", "gnss", ()),
        ("Satellite orbits", "/service/orbits", "orbits", ()),
    )),
    ("Calibration", (
        ("Bad feeds", "/service/bffs", "bffs", ()),
        ("Gain calibration", "/service/calibration", "calibration", ()),
    )),
    ("Data", (
        ("Acquisitions", "/files", "data", ("/waterfall/",)),
        ("Tracking beams", "/beams", "tracking", ()),
        ("Incoherent beam", "/incoherent", "eventmap", ("/beam", "/triggering")),
        ("Triggered dumps", "/triggers", "dumpplot", ()),
        ("Sky maps", "/service/mapmaker", "mapmaker", ()),
        ("Stellarium", STELLARIUM_URL, None, ()),
    )),
    ("Config", (
        ("Config library", "/configs", None, ()),
        ("Node registry", "/nodes/edit", None, ()),
        ("choco", "/service/choco", "choco", ()),
    )),
)

#: Each item's label by its href: the page's title is its menu item's name.
_MENU_LABELS = {href: label for _group, items in MENU for label, href, _badge, _also in items}


def _menu_match(path: str, pattern: str) -> bool:
    if pattern == "/":
        return path == "/"
    return path == pattern or path.startswith(pattern.rstrip("/") + "/")


def menu_active(path: str) -> tuple[str | None, str | None]:
    """``(group, href)`` of the menu item *path* belongs to, or Nones."""
    best, best_len = (None, None), -1
    for group, items in MENU:
        for _label, href, _badge, also in items:
            for m in (href, *also):
                if len(m) > best_len and _menu_match(path, m):
                    best, best_len = (group, href), len(m)
    return best


@bp.app_context_processor
def _menu_context() -> dict:
    """``menu`` (the groups) and the page's ``menu_group`` and
    ``menu_active`` href, for the aside and the crumbs."""
    group, href = menu_active(request.path)
    return {"menu": MENU, "menu_group": group, "menu_active": href, "menu_label": _MENU_LABELS.get(href)}


def _node_counts(registry) -> dict:
    """Every roll-up's node numbers: the count per runtime status, the
    total, and how many are desired started / in maintenance."""
    counts = {s.value: 0 for s in NodeStatus}
    for node in registry.nodes.values():
        counts[node.status.value] += 1
    return {
        "total": len(registry.nodes),
        "started_desired": sum(1 for n in registry.nodes.values() if n.started),
        "maintenance": sum(1 for n in registry.nodes.values() if n.maintenance),
        "development": sum(1 for n in registry.nodes.values()
                           if n.mode is Mode.DEVELOPMENT),
        **counts,
    }


def _nodes_health() -> dict:
    """Cluster-level roll-up of per-node status for the NODES badge.

    Green when every node is STARTED, red when every node is DOWN, grey
    when there are no nodes or nothing has been polled yet (all
    UNKNOWN); anything in between — some up, all idle, a mix — is
    yellow.  ``node.status`` is a plain attribute the sync loop keeps
    fresh, so this is an in-memory sweep, not a probe.
    """
    counts = _node_counts(_registry())
    total, started, idle, down = counts["total"], counts["started"], counts["idle"], counts["down"]
    if total == 0:
        health, label = "unknown", "no nodes"
    elif started == total:
        health, label = "ok", "all up"
    elif down == total:
        health, label = "down", "all down"
    elif counts["unknown"] == total:
        health, label = "unknown", "unknown"
    elif started:
        health, label = "degraded", f"{started}/{total} up"
    elif idle == total:
        health, label = "degraded", "idle"
    else:
        # No node started, not all idle: some mix of idle, down,
        # syncing and unknown.  The tooltip carries the exact counts.
        health, label = "degraded", "mixed"
    return {
        "health": health,
        "label": label,
        "total": total,
        "started": started,
        "idle": idle,
        "down": down,
        "unknown": counts["unknown"],
        "syncing": counts["syncing"],
        "maintenance": counts["maintenance"],
        "development": counts["development"],
    }


def _power_badge(pdb: dict | None) -> dict | None:
    """The POWER badge: the PDB controller's snapshot, made worse when the
    dish supply reports a fault, its output off or no answer."""
    monitor = current_app.config.get("instrument_monitor")
    psu = monitor.psu if monitor is not None and monitor.supply is not None else None
    if pdb is None and not psu:
        return None
    badge = dict(pdb or {"health": "ok", "error": None, "host": None, "port": None, "last_seen": None})
    supply = None
    if psu:
        supply = ("not answering" if not psu.get("up") else "fault" if psu.get("fault")
                  else "output off" if not psu.get("output_on") else None)
        badge["supply"] = supply or "on"
    if supply and badge["health"] == "ok":
        badge["health"], badge["error"] = "degraded", f"dish supply {supply}"
    return badge


def _rack_badge() -> dict | None:
    """The rack PDU's badge, from the instrument monitor's last SNMP read:
    ok with outlets read, down when the PDU did not answer or gave no
    outlets, unknown before the first read; None without a PDU."""
    monitor = current_app.config.get("instrument_monitor")
    if monitor is None or monitor.pdu is None:
        return None
    devices = monitor.devices or {}
    outlets = devices.get("outlets") or []
    src = monitor.sources.get("pdu")
    badge = {"host": monitor.pdu.host, "port": 161, "pdus": [monitor.pdu.name], "n_outlets": len(outlets),
             "inlet_w": devices.get("inlet_w"), "last_seen": monitor.last_seen, "error": None}
    if src is None:
        badge["health"] = "unknown"
    elif not src.get("ok"):
        badge["health"], badge["error"] = "down", src.get("error")
    elif outlets:
        badge["health"] = "ok"
    else:
        badge["health"], badge["error"] = "down", "the PDU listed no outlet power"
    return badge


def _fmt_bps(bps: float) -> str:
    return f"{bps / 1e9:.1f} Gb/s" if bps >= 1e9 else f"{bps / 1e6:.0f} Mb/s"


def _transfer_status() -> dict | None:
    """The acquisitions' transfer to Fir, as the instrument monitor last
    read it from the transfer host's node_exporter (the job's textfile
    series; ``instrument.transfer_state``): ``tone``, ``word``, ``detail``
    (the host's send rate during a run, else what the last run sent) and
    ``title``; None when no transfer host is configured.  No series reads
    "no data", grey, rather than nothing."""
    inst = current_app.config.get("instrument_monitor")
    if inst is None or not inst.transfer_host:
        return None
    t = inst.transfer or {}
    now = time.time()
    tone, word = transfer_state(inst.transfer, now)
    host = t.get("host") or inst.transfer_host.split(".")[0]
    tx = ((inst.devices or {}).get("hosts", {}).get(host) or {}).get("tx_bps") if t.get("running") else None
    last = t.get("last_run_bytes")
    title = ("The acquisitions' transfer to Fir, the Alliance (Compute Canada) cluster "
             f"(kotekan-vis-transfer on {host})")
    if not t:
        title += f"\nno kotekan_vis_transfer series from {host}'s node_exporter"
    else:
        if t.get("running"):
            title += ("\nsending" + (f" since {ago(t['last_start'], now)}" if t.get("last_start") else "")
                      + (f", at {_fmt_bps(tx)}" if tx else ""))
        title += f"\nlast success: {ago(t.get('last_success'), now)}"
        if t.get("failures"):
            title += f"\n{t['failures']:.0f} failed run(s) in a row"
        if last is not None:
            title += f"\nthe last run sent {human_bytes(last)}"
    detail = _fmt_bps(tx) if tx else f"last run {human_bytes(last)}" if last else ""
    return {"tone": tone, "word": word, "detail": detail, "title": title}


@bp.route("/partials/menu")
@login_required
def partial_menu():
    """The menu's items with their badges (htmx, on load and every 30 s):
    NODES, the monitors (FPGA, POWER, SWITCH, DATA, TRANSITS) and the
    jobs; DATA covers the mounts and the jobs that read them.  The page
    the viewer is on comes from HX-Current-URL, so its item stays marked
    through the swap."""
    registry = _service_registry()
    services = _services_health(registry)
    current = urlsplit(request.headers.get("HX-Current-URL", "")).path
    root = request.script_root
    if root and current.startswith(root):
        current = current[len(root):] or "/"
    return render_template(
        "_menu.html",
        menu_active=menu_active(current)[1] if current else None,
        nodes=_nodes_health(),
        fpga=services["fpga"],
        power=_power_badge(services["pdb"]),
        instrument=services["instrument"],
        data=services["data"],
        gnss=services["gnss"],
        rack=_rack_badge(),
        services=services,
        svc=registry,
        now_ts=time.time(),
    )


# --- Sign-in, and who is here --------------------------------------------------


def _next_target() -> str:
    """The post-login destination: ?next= when it is a same-site path.

    Anything else — empty, scheme-relative (//host), an absolute URL, or
    a path carrying a backslash or control character — falls back to the
    landing page, so a crafted login link cannot bounce a fresh session
    to another site.  The backslash rule is what makes the ``//`` rule
    hold: browsers resolve ``/\\host`` in a Location header exactly as
    ``//host``.  The login form posts to its own URL (no action
    attribute), so ?next= survives failed attempts too.  ?next= is
    relative to the app root; behind the site proxy the prefix
    (``request.script_root``) goes back on here.
    """
    next_page = request.args.get("next", "")
    if (not next_page.startswith("/") or next_page.startswith("//")
            or "\\" in next_page
            or any(ord(c) < 0x20 or c == "\x7f" for c in next_page)):
        return url_for("web.landing")
    return request.script_root + next_page


@bp.route("/login")
def login():
    """Where an unauthenticated request is sent.  choco has no login of its
    own: the page points to the site proxy (``proxy_auth.public_url``),
    where Authelia signs people in; the trusted hosts are signed in by
    address and never land here."""
    if current_user.is_authenticated:
        return redirect(_next_target())
    proxy = current_app.config.get("PROXY_AUTH") or {}
    return render_template("login.html", proxy_url=proxy.get("public_url"))


@bp.route("/logout")
@login_required
def logout():
    logout_user()
    # Behind the site proxy the session comes from Authelia: sign out
    # there too, or the next request signs straight back in.
    if auth.is_proxied():
        return redirect(current_app.config["PROXY_AUTH"]["logout_url"])
    flash("You have been logged out.", "success")
    return redirect(url_for("web.login"))


# Per-user last-seen, in process (ephemeral like every other runtime fact):
# any authenticated request is presence, a page load or a POST is an
# action, and a request a page makes for itself (an htmx poll, a script's
# fetch, an image) is neither more nor less than "has a page open".  The
# nav shows the operator's own name and how many others were active in
# the last PRESENCE_WINDOW_S, with the list in a tooltip.

PRESENCE_WINDOW_S = 600

#: Under these a page's name carries the rest of the path (the node).
_PAGE_DETAIL = ("/nodes/edit/", "/pipeline/", "/plot/")


def _presence() -> dict:
    return current_app.config.setdefault("presence", {})


def _is_page_load() -> bool:
    """A browser's navigation asks for HTML; htmx says who it is, and a
    script or an image asks for something else.  No ``Accept`` at all is
    a person with curl."""
    accept = request.headers.get("Accept")
    return "HX-Request" not in request.headers and (accept is None or "text/html" in accept)


@bp.before_app_request
def _note_presence():
    if not getattr(current_user, "is_authenticated", False):
        return
    path = request.path
    if path.startswith("/static/"):
        return
    action = request.method != "GET" or _is_page_load()
    if request.method == "GET" and _is_page_load():
        page = path
    else:
        # the page the request belongs to, from htmx's own header
        page = re.sub(r"^https?://[^/]+", "", request.headers.get("HX-Current-URL", ""))
        page = page.removeprefix(request.script_root) or None
    now = time.time()
    entry = _presence().setdefault(current_user.username,
                                   {"last_seen": now, "last_action": None, "page": None})
    entry["last_seen"] = now
    if page:
        entry["page"] = page
    if action:
        entry["last_action"] = now


def _page_name(path: str | None) -> str:
    """Where someone is: the page's menu label, with the node on a node's pages."""
    if not path:
        return "?"
    path = path.split("?")[0]
    if path == "/":
        return "Instrument"
    label = _MENU_LABELS.get(menu_active(path)[1])
    if label is None:
        return path
    for prefix in _PAGE_DETAIL:
        if path.startswith(prefix):
            return f"{label} {path[len(prefix):].strip('/')}"
    return label


def _active_users(now: float | None = None) -> list[dict]:
    """Everyone seen within the window, most recent first; stale entries
    are dropped on the way so the table never grows past the roster."""
    now = time.time() if now is None else now
    table = _presence()
    for name in [n for n, e in table.items()
                 if now - e["last_seen"] > PRESENCE_WINDOW_S]:
        del table[name]
    out = []
    for name, e in table.items():
        out.append({"name": name, "page": _page_name(e.get("page")),
                    "seen_ago": int(now - e["last_seen"]),
                    "action_ago": (int(now - e["last_action"])
                                   if e.get("last_action") else None)})
    out.sort(key=lambda u: u["seen_ago"])
    return out


@bp.route("/partials/presence")
@login_required
def partial_presence():
    """The nav's who-is-here line (60 s htmx poll)."""
    return render_template("_presence.html", users=_active_users(),
                           me=current_user.username,
                           window_min=PRESENCE_WINDOW_S // 60)


# --- The jobs and their service pages ------------------------------------------


def _service_registry() -> dict[str, dict]:
    """Everything the menu and the /service/<name> pages know:
    choco itself, then ``JOBS`` with their files placed under the state
    directory and their units as configured.  Keyed by page slug;
    ``unit`` doubles as the allowlist for the journal viewer: only these
    units can be read through the web UI.

    ``page`` says where a job's status is shown.  None: its own
    /service/<name> page and a badge in the menu.  A path: the job is
    folded into that page's badge
    (the waterfall and the notes into DATA) and /service/<name>
    redirects there; it keeps its entry for the journal viewer, the
    status partial, /api/status and /metrics, which report it on its own.
    """
    root = _state_root()
    registry = {"choco": {"kind": "choco", "label": "choco", "unit": "choco.service",
                          "timer": None, "state_file": None, "stale_after_s": None,
                          "mtime_label": None, "run_file": None, "manual_file": None,
                          "page": None, "description": "The config orchestrator itself."}}
    for name, job in JOBS.items():
        cfg = current_app.config.get(f"{name}_cfg") or {}
        unit = cfg.get("service_unit") or job["unit"]
        files = {key: root / name / job[key] for key in ("state", "run", "manual") if key in job}
        registry[name] = {
            "kind": "job",
            "label": job["label"],
            "unit": unit,
            "timer": unit.replace(".service", ".timer"),
            "state_file": files.get("state"),
            "stale_after_s": job.get("stale_after_s"),
            "mtime_label": job["mtime_label"],
            "run_file": files.get("run"),
            "manual_file": files.get("manual") if cfg.get("control", True) else None,
            "page": job.get("page"),
            "description": job.get("description"),
        }
    return registry


def _services_health(registry: dict | None = None) -> dict:
    """Health snapshots for the hardware monitors and the oneshot jobs.

    Shared by the menu, the front page, /api/status and /metrics.
    *registry* is ``_service_registry()``, passed in when the
    caller already has one.
    """
    fpga = current_app.config.get("fpga_monitor")
    pdb = current_app.config.get("pdb_monitor")
    data = current_app.config.get("datafile_scan")
    inst = current_app.config.get("instrument_monitor")
    arc = current_app.config.get("archive_monitor")
    gnss = current_app.config.get("transit_monitor")
    health = {
        "fpga": fpga.to_dict() if fpga is not None else None,
        "pdb": pdb.to_dict() if pdb is not None else None,
        "instrument": inst.to_dict() if inst is not None and inst.configured else None,
        "data": data.to_dict() if data is not None else None,
        "archive": arc.to_dict() if arc is not None else None,
        "gnss": gnss.to_dict() if gnss is not None and gnss.configured else None,
    }
    for name, svc in (registry or _service_registry()).items():
        if svc["kind"] == "job":
            # a copy: the reasons below belong to this job alone
            health[name] = dict(job_status(svc["unit"], state_file=svc["state_file"],
                                           stale_after_s=svc["stale_after_s"],
                                           run_file=svc.get("run_file")))
            if svc.get("run_file") and health[name]["health"] in ("degraded", "failed"):
                health[name]["reasons"] = _run_reasons(svc["run_file"])
    return health


def _run_reasons(run_file) -> list[str]:
    """Why a job's last run was not plain ok, in the job's own words.

    Read from the job's per-run file (``degraded`` reasons, ``error``,
    and the one-line ``reason`` the calibration job gives), so a yellow badge can say
    *which* input was unavailable instead of just "degraded".  A missing
    or malformed file contributes nothing; the verdict itself stays
    systemd's.
    """
    run = read_state_json(run_file)
    if not isinstance(run, dict):
        return []
    reasons = run.get("degraded")
    out = [str(r) for r in reasons] if isinstance(reasons, list) else []
    out += [str(run[k]) for k in ("error", "reason") if run.get(k)]
    return out[:5]


def _choco_detail() -> dict:
    """choco's own page: the live registry, no state file."""
    registry = _registry()
    counts = _node_counts(registry)
    return {
        "started_at": fmt_utc(_STARTED_AT),
        "nodes_total": counts["total"],
        "maintenance": counts["maintenance"],
        "development": counts["development"],
        "started_desired": counts["started_desired"],
        "queued": sum(n.queue_depth for n in registry.nodes.values()),
        "configs_dir": str(current_app.config.get("configs_dir")),
    }


def _service_detail(name: str, svc: dict) -> dict | None:
    """Per-service extras for the /service/<name> page.

    Jobs are summarized from their JSON state file (missing or invalid
    state -> None, and the page shows only the common facts); choco is
    summarized from the live registry.  A state file with unexpected
    contents must degrade to "no summary", never break the page.
    """
    if name == "choco":
        return _choco_detail()
    summarize = JOB_DETAILS.get(name)
    if summarize is None:
        return None
    try:
        return summarize(read_state_json(svc["state_file"]), read_state_json(svc["run_file"]), svc)
    except (TypeError, ValueError, KeyError, AttributeError,
            IndexError) as e:
        logger.warning(f"service detail for {name}: "
                       f"unusable state file contents: {e}")
        return None


def _service_page_context(name: str, svc: dict) -> dict:
    """What a job's page renders: live facts, timer, state-file summary
    and the pretty-printed raw state file.  Shared by /service/<name>
    and the page a folded job is shown on (the waterfall on /files)."""
    job = job_status(svc["unit"], state_file=svc["state_file"],
                     stale_after_s=svc["stale_after_s"], run_file=svc.get("run_file"))
    timer = timer_status(svc["timer"]) if svc["timer"] else None
    # Pretty-printed raw state file, shown verbatim in a collapsed
    # <details> below the curated summary. Values already came from
    # json.load, so re-serializing them can't raise.
    state = read_state_json(svc["state_file"])
    state_json = json.dumps(state, indent=2) if state is not None else None
    return {
        "svc": svc, "job": job, "timer": timer,
        "detail": _service_detail(name, svc),
        "state_json": state_json,
        "now_ts": time.time(),
    }


@bp.route("/service/<name>")
@login_required
def service_page(name):
    """Detail page for one service badge: health, schedule, state, journal."""
    if name == "fpga":
        return redirect(url_for("web.fpga_page"))
    if name in ("pdb", "power"):
        # the PDB grid is /power/analog now; the controls keep their /service/pdb/ URLs
        query = request.query_string.decode()
        return redirect(url_for("web.power_analog_page") + ("?" + query if query else ""))
    registry = _service_registry()
    svc = registry.get(name)
    if svc is None:
        abort(404)
    if svc.get("page"):
        # Folded into another page's badge (the waterfall and the notes
        # into DATA): old links land there, ``?lines=`` and all.
        query = request.query_string.decode()
        return redirect(svc["page"] + ("?" + query if query else ""))
    return render_template(
        "service.html", name=name, nlines=_journal_lines_arg(),
        **_service_page_context(name, svc))


@bp.route("/partials/service-status/<name>")
@login_required
def partial_service_status(name):
    """Live facts + state-file summary for a job page (5s htmx poll)."""
    svc = _service_registry().get(name)
    if svc is None:
        abort(404)
    return render_template("_service_status.html", name=name,
                           **_service_page_context(name, svc))


@bp.route("/partials/service-logs/<name>")
@login_required
def partial_service_logs(name):
    """Recent journal lines for one of the known service units."""
    svc = _service_registry().get(name)
    if svc is None:
        abort(404)
    unit = svc["unit"]
    nlines = _journal_lines_arg()
    lines = job_logs(unit, lines=nlines)
    return render_template(
        "_service_logs.html",
        name=name, unit=unit, lines=lines, nlines=nlines, now_ts=time.time(),
    )


@bp.route("/service/mapmaker/<name>.png")
@login_required
def mapmaker_png(name):
    """One of the mapmaker job's PNGs (sky, daily, clean and their -strip
    forms), read from its state directory; 404 until rendered.
    The name is looked up in an allowlist, never joined into a path."""
    fname = MAPMAKER_IMAGES.get(name)
    if fname is None:
        abort(404)
    return _send_png(_state_root() / "mapmaker" / fname)


def _bffs_manual_result(ok: bool, message: str):
    """Reply to a manual-flag toggle, the same two ways as a PDB write:
    over htmx the status block is swapped in place with the outcome as an
    out-of-band notice; a plain form POST gets flash-and-redirect."""
    if request.headers.get("HX-Request"):
        svc = _service_registry()["bffs"]
        return render_template("_service_bffs_result.html", ok=ok, message=message,
                               name="bffs", **_service_page_context("bffs", svc))
    flash(f"BFFS: {message}", "success" if ok else "error")
    return redirect(url_for("web.service_page", name="bffs"))


@bp.route("/service/bffs/manual", methods=["POST"])
@login_required
def bffs_manual_toggle():
    """Add or remove one element's manual flag from the BFFS element grid.

    Writes ``manual_overrides.yaml`` in the job's state directory, the
    file its ``manual`` source reads by default; the job applies it on
    its next run.  The
    label is accepted only if it is on the element axis the state file
    records — the allowlist for this write — and the file is written
    only if the run file says the job's manual source reads that same
    file (or there is no run file to check against).  Login + CSRF, and
    one audit line naming the operator, like the PDB controls.
    """
    _check_csrf()
    svc = _service_registry()["bffs"]
    manual_file = svc.get("manual_file")
    if manual_file is None:
        abort(403)
    label = request.form.get("label", "")
    state = read_state_json(svc.get("state_file")) or {}
    axis = state.get("labels")
    if (not label or len(label) > 64 or not isinstance(axis, list)
            or label not in [str(x) for x in axis]):
        abort(400)
    run = read_state_json(svc.get("run_file"))
    job_path = job_manual_path(run)
    if job_path == "":
        return _bffs_manual_result(
            False, "the bffs job runs with no manual source; a flag written "
                   "here would never be read")
    if job_path is not None and not same_path(job_path, manual_file):
        return _bffs_manual_result(
            False, f"choco edits {manual_file} but the bffs job's manual source "
                   f"reads {job_path}; drop the source's path: (or point it at "
                   f"the state directory) so the two agree")
    try:
        flagged = toggle_manual_flag(manual_file, label)
    except ValueError as e:
        return _bffs_manual_result(False, f"manual file not rewritten: {e}")
    except OSError as e:
        return _bffs_manual_result(False, f"could not write {manual_file}: {e}")
    logger.warning(
        f"bffs manual flag: {label} -> {'bad' if flagged else 'good'} "
        f"requested by {_audit_user()} ({manual_file})")
    return _bffs_manual_result(
        True, f"{label} {'flagged' if flagged else 'unflagged'} manually; "
              f"the job applies it on its next run")


# --- The front page (the instrument), the switch, the GNSS transits ------------


@bp.route("/")
@login_required
def landing():
    """The front door: the instrument flowchart, the signal path with every
    service on it, and the hardware tables below.
    """
    # ?wall=1: a wall display -- no chrome, the diagram alone (base.html / css).
    monitor = current_app.config["instrument_monitor"]
    monitor.poll_if_stale(PAGE_POLL_S)
    return render_template("instrument.html", wall=request.args.get("wall") == "1",
                           **_instrument_context())


@bp.route("/instrument")
@login_required
def instrument_page():
    """Where the flowchart was before it became the front door."""
    return redirect(url_for("web.landing"))


def _instrument_boards() -> tuple[list[dict], str | None]:
    """The boards and their feeds from a kotekan group's rendered config
    (``instrument.kotekan_group``, else the first group)."""
    cfg = current_app.config.get("instrument_cfg") or {}
    registry = _registry()
    group = cfg.get("kotekan_group") or next((n.group for n in registry.nodes.values()), None)
    if not group:
        return [], "no node groups in nodes.yaml"
    sample = next((n for n in registry.nodes.values() if n.group == group), None)
    if sample is None:
        return [], f"group '{group}' is not in nodes.yaml"
    if sample.rendered_config is None:
        return [], sample.config_problem or f"the {group} config did not render"
    return board_layout(sample.rendered_config)


def _feed_power() -> dict:
    """Feed label -> its PDB channel's state (None: the controller has not
    reported that board), for every feed the PDB table names."""
    monitor = current_app.config.get("pdb_monitor")
    if monitor is None or not monitor.configured:
        return {}
    by_bus = {b["bus"]: b["by_board"] for b in bus_grids(monitor)}
    out = {}
    for e in current_app.config["pdb_map"].get().entries.values():
        out[e.dish_input] = channel_state(by_bus, e)
    return out


def _feed_flags() -> dict | None:
    """Feed label -> why bffs flags it (its sources and reasons), for the
    flagged feeds; None when bffs has no state to read."""
    registry = _service_registry()
    d = _service_detail("bffs", registry["bffs"]) if "bffs" in registry else None
    if not d or not d.get("has_state"):
        return None
    return {label: d["flagged_by"].get(label, "") for label in d["bad_inputs"]}


def _instrument_view() -> dict:
    """What the front page and the switch page share: the monitor's state,
    the overview rows and the wiring table."""
    monitor = current_app.config["instrument_monitor"]
    wiring = monitor.wiring.get()
    boards, board_problem = _instrument_boards()
    nodes = {n.name: {"status": n.status.value, "mode": n.mode.value,
                      "version": n.version, "group": n.group,
                      "branch": (n.version_info or {}).get("branch"),
                      "commit": (n.version_info or {}).get("git_commit_hash")}
             for n in _registry().nodes.values()}
    fpga = current_app.config.get("fpga_monitor")
    view = instrument_overview(boards, wiring, monitor.switch, monitor.nics, _feed_power(), nodes,
                               monitor.devices, _feed_flags(), fpga.to_dict() if fpga is not None else None)
    return {
        "inst": monitor.to_dict(),
        "view": view,
        "board_problem": board_problem,
        "problems": monitor.problems,
        "wiring": wiring,
        "now_ts": time.time(),
    }


def _instrument_context() -> dict:
    """The front page: the shared view and the flowchart drawn from it."""
    context = _instrument_view()
    monitor = current_app.config["instrument_monitor"]
    stages = _instrument_stages(context["view"], monitor, current_app.config.get("pdb_monitor"),
                                current_app.config.get("fpga_monitor"), current_app.config.get("datafile_scan"))
    return {**context, "flow": flow_diagram(context["view"], stages, request.script_root)}


def _instrument_stages(view, monitor, pdb, fpga, data) -> dict:
    """Each flowchart lane's label (title, tone, one word, notes, link) and
    the power cards."""
    root = request.script_root
    now = time.time()
    devices = monitor.devices or {}

    def links_word(rows, tone_key):
        live = [r for r in rows if r[tone_key] != "off"]
        up = sum(1 for r in live if r[tone_key] == "ok")
        tone = "off" if not live else "ok" if up == len(live) else \
            "bad" if any(r[tone_key] == "bad" for r in live) else "warn"
        return tone, f"{up}/{len(live)} ok"

    def watts(name):
        w = outlet_watts(devices, name)
        return f"{w:.0f} W" if w is not None else None

    stages: dict = {}
    psu = monitor.psu
    if psu and psu.get("up"):
        supply = {"tone": "bad" if psu.get("fault") else "ok" if psu.get("output_on") else "warn",
                  "line": f"{'on' if psu.get('output_on') else 'OUTPUT OFF'} · {psu.get('volts', 0):.1f} V · "
                          f"{psu.get('amps', 0):.1f} A" + (" · fault" if psu.get("fault") else "")}
    else:
        supply = {"tone": "bad" if psu else "off", "line": "not answering" if psu else "no data"}
    cards = [{"name": "Dish supply", "sub": "Keysight N8732A", "title": "DC supply for the dishes' analog chain",
              "href": root + "/power/analog#supply",
              **supply}]
    if pdb is not None and pdb.configured:
        pline = (f"answering · polled {ago(pdb.last_seen, now)}" if pdb.health == "ok"
                 else f"{pdb.health} · {pdb.error or ''}"[:60])
        cards.append({"name": "PDB controller", "sub": f"power_db {pdb.host}", "line": pline,
                      "tone": monitor_tone(pdb.health), "href": root + "/power/analog",
                      "title": f"power_db at {pdb.host}:{pdb.port}: {pdb.health}"
                               + (f" ({pdb.error})" if pdb.error else "")})
        stages["pdb"] = {"title": "Feeds", "tone": monitor_tone(pdb.health),
                         "word": f"{pdb.n_on}/{pdb.n_channels} on" if pdb.n_channels else pdb.health,
                         "href": root + "/power/analog", "notes": ["filled: powered", "red: bffs flagged"]}
    else:
        cards.append({"name": "PDB controller", "sub": "power_db", "line": "not configured", "tone": "off"})
        stages["pdb"] = {"title": "Feeds", "tone": "off", "word": "no PDB"}
    if devices.get("inlet_w") is not None:
        n = len(devices.get("outlets", []))
        cards.append({"name": "Rack PDU", "sub": ", ".join(sorted({o["pdu"] for o in devices["outlets"]})),
                      "line": f"{devices['inlet_w'] / 1e3:.1f} kW in · {n} outlets", "tone": "ok",
                      "href": root + "/power/rack#outlets",
                      "title": "AC power for the switch, the crate and the servers"})
    stages["power"] = {"title": "Power"}
    stages["power_cards"] = cards

    fstate = fpga.to_dict() if fpga is not None else {}
    # the word counts the boards fpga_master reports as ok; the links are a note
    btone, bword = links_word(view["boards"], "board_tone")
    if not any(b["board_tone"] != "off" for b in view["boards"]):
        bword = view["boards"][0]["board_word"] if view["boards"] else "no boards"
    notes = ["fpga_master " + (fstate.get("state") or fstate.get("health") or "—"),
             "links " + links_word(view["boards"] + view["board_ports"], "tone")[1]]
    if watts(CRATE_OUTLET):
        notes.append(watts(CRATE_OUTLET))
    stages["fpga"] = {"title": "CRS boards", "word": bword, "href": root + "/fpga", "notes": notes,
                      "tone": btone if fstate.get("health") in ("ok", None) else monitor_tone(fstate.get("health"))}
    mon = monitor.switch_monitor or {}
    eapi = (monitor.sources or {}).get("switch")
    snmp = (monitor.sources or {}).get("switch_snmp")
    arista = eapi["ok"] if eapi else bool(mon.get("up"))
    arista_notes = (["eAPI, live" if eapi else f"monitor {ago(mon.get('last_success'), now)}"]
                    + ([watts(SWITCH_OUTLET)] if watts(SWITCH_OUTLET) else []))
    live = snmp["ok"] if snmp else arista
    stone, sword = links_word(view["nics"], "sw_tone")
    # what the data path lost: from a board's port, or to an X-engine's
    discards = sum(b["stats"].get("in_discards") or 0 for b in view["boards"] + view["board_ports"]) \
        + sum(n["sw"].get("out_discards") or 0 for n in view["nics"])
    stages["switch"] = {"title": "Switch", "tone": stone if live else "bad",
                        "word": sword if live else "no SNMP answer" if snmp else
                        ("eAPI failed" if eapi else "monitor down"),
                        "href": root + "/switch",
                        "notes": ["Dell Z9664F", "SNMP, live"]
                        + ([f"{monitor.snmp.watts:.0f} W"] if monitor.snmp.watts else []) if snmp else
                        ["Arista 7060CX"] + arista_notes,
                        "label": f"{view['in_gbps']:.0f} Gb/s in  →  {view['out_gbps']:.0f} Gb/s out"
                                 + (f"  ·  {discards:.0f} discards/s" if discards else "  ·  no discards")}
    if view["links"]:
        ltone, lword = links_word(view["links"], "tone")
        stages["datanet"] = {"title": "Data network", "tone": ltone, "word": lword, "href": root + "/switch",
                             "notes": ["Arista " + " · ".join(arista_notes)]}
    stages["gnss_card"] = _gnss_card(view, root)
    names = {n["node"]: n["node_state"] for n in view["nics"]}
    started = sum(1 for st in names.values() if (st or {}).get("status") == "started")
    xw = [outlet_watts(devices, n) for n in names]
    stages["xengine"] = {"title": "X-engines", "word": f"{started}/{len(names)} started",
                         "tone": "off" if not names else "ok" if started == len(names) else
                         "bad" if not started else "warn", "href": root + "/nodes",
                         "notes": ([f"{sum(w for w in xw if w) / 1e3:.1f} kW"] if any(xw) else [])
                                  + [f"node_exporter {sum(1 for n in names if view['hosts'].get(n, {}).get('host_up'))}"
                                     f"/{len(names)}"]}
    rx = view["downstream"][0] if view["downstream"] else None
    stages["recv"] = {"title": "Receiver", "tone": node_tone((rx or {}).get("status")), "word": (rx or {}).get("status") or "—",
                      "href": root + "/nodes"}
    stages.update(_instrument_jobs(root))
    d = data.to_dict() if data is not None else None
    stages["files"] = {"title": "Files", "tone": monitor_tone(d["health"]) if d and d["configured"] else "off",
                       "word": (d["health"] if d and d["configured"] else "—"), "href": root + "/files",
                       "line": f"full · subset · {d['n_ok']}/{d['n_roots']} roots readable" if d and d["configured"]
                       else "full · subset"}
    return stages


def _gnss_card(view: dict, root: str) -> dict | None:
    """The GNSS node on the data network: the host the transit forecast is
    read from, when the wiring table has its switch port."""
    monitor = _component("transit_monitor")
    name = (monitor.host or "").split(".")[0] if monitor is not None else ""
    port = next((p for p in view["links"] if p["name"] == name), None)
    if not port:
        return None
    # the switch's out is the node's in
    rates = [f"{word} {port['stats'][key] / 1e9:.2f}" for word, key in (("in", "out_bps"), ("out", "in_bps"))
             if key in port["stats"]]
    tone = monitor_tone(monitor.health)
    return {"name": name, "sub": "GNSS services", "port": port, "href": root + "/transits",
            "tone": worst_tone([tone, port["tone"]]),
            "line": f"forecast {monitor.health}" + (f" · {', '.join(rates)} Gb/s" if rates else ""),
            "title": f"{name}, on {port['port']}: link {port['word']}; transit forecast {monitor.health}"
                     + (f" ({monitor.error})" if monitor.error else "")}


def _instrument_jobs(root: str) -> dict:
    """The flowchart's services: what choco pushes to the X-engines
    (``control_cards``) and the jobs that read the files (``job_cards``,
    lane ``processing``), each with its landing-page tone and one fact."""
    registry = _service_registry()
    health = _services_health(registry)

    def detail(name):
        return _service_detail(name, registry[name]) if name in registry else None

    def job(name, line=""):
        if name not in registry:
            return None
        h, label = health[name], registry[name]["label"]
        word = job_label(h["health"], h.get("running"))
        why = ([f"{label} result: {h['result']}" + (f" (exit {h['exit_status']})" if h.get("exit_status") else "")]
               if h.get("result") and h["result"] != "success" else [])
        why += h.get("reasons") or []
        return {"name": label, "sub": word, "line": line, "tone": job_tone(h["health"], h.get("running")),
                "href": root + (registry[name].get("page") or f"/service/{name}"),
                "title": f"{label}: {word}" + "".join(f"\n{w}" for w in why)}

    c = detail("choco") or {}
    control = [{"name": "choco", "sub": "up", "tone": "ok", "href": root + "/service/choco",
                "line": f"configs · {c.get('queued', 0)} queued change{'s' if c.get('queued') != 1 else ''}",
                "title": "choco pushes each node's config and starts it"}]
    e = detail("eop") or {}
    control.append(job("eop", f"table to {e['last'][:10]}" if e.get("last") else "EOP table"))
    b = detail("bffs") or {}
    control.append(job("bffs", f"{len(b['bad_inputs'])} feeds flagged" if b.get("bad_inputs") is not None
                       else "bad-feed flags"))
    w = detail("waterfall") or {}
    n = detail("acqnotes") or {}
    g = detail("calibration") or {}
    m = detail("mapmaker") or {}
    jobs = [
        job("waterfall", "waterfalls" + (f" · backlog {w['backlog']}" if w.get("backlog") else "")),
        job("acqnotes", f"{n['n_with_notes']}/{n['acquisitions']} acquisitions" if n.get("acquisitions") is not None
            else "acquisition notes"),
        job("calibration", f"last transit {g['transit_time'][:16]}" if g.get("transit_time") else "gains"),
        job("mapmaker", "sky map" + (f" · Dec {m['pointing_dec_deg']:g}" if m.get("pointing_dec_deg") is not None
                                    else "")),
    ]
    jobs = [j for j in jobs if j]
    t = _transfer_status()
    if t:
        jobs.append({"name": "Transfer", "sub": t["word"], "tone": t["tone"], "href": root + "/files",
                     "line": "to Fir" + (f" · {t['detail']}" if t["detail"] else ""), "title": t["title"]})
    tones = [j["tone"] for j in jobs]
    out = {"control_cards": [cc for cc in control if cc], "job_cards": jobs}
    if jobs:
        out["processing"] = {"title": "Processing", "tone": worst_tone(tones),
                             "word": f"{tones.count('ok')}/{len(jobs)} ok"}
    return out


@bp.route("/partials/instrument")
@login_required
def partial_instrument():
    """The diagram (htmx poll every PAGE_POLL_S)."""
    monitor = current_app.config["instrument_monitor"]
    monitor.poll_if_stale(PAGE_POLL_S)
    return render_template("_instrument.html", **_instrument_context())


@bp.route("/switch")
@login_required
def switch_page():
    """The switch's ports, each board link and each X-engine link end to
    end (switch port, then the NIC kotekan reports), and the wiring table."""
    monitor = current_app.config["instrument_monitor"]
    monitor.poll_if_stale(PAGE_POLL_S)
    return render_template("switch.html", **_instrument_view())


@bp.route("/partials/switch")
@login_required
def partial_switch():
    """The switch page's tables (htmx poll every PAGE_POLL_S)."""
    monitor = current_app.config["instrument_monitor"]
    monitor.poll_if_stale(PAGE_POLL_S)
    return render_template("_switch.html", **_instrument_view())


def _transit_context(with_timeline: bool = True) -> dict | None:
    """What a page shows of the transit forecast (``gnss.summarize``, once,
    and the timeline when the page draws it), or None when the monitor is
    not configured."""
    monitor = _component("transit_monitor")
    if monitor is None:
        return None
    now = time.time()
    summary = monitor.summary(now)
    return {
        "monitor": monitor.to_dict(summary),
        "summary": summary,
        "timeline": (transit_timeline(monitor.forecast, now, monitor.min_quiet_s, monitor.tz)
                     if summary and with_timeline else None),
        "now_ts": now,
    }


@bp.route("/transits")
@login_required
def transits_page():
    """The GNSS transit forecast: the sky's state now, the quiet windows
    for a gain measurement, the timeline and every pass."""
    monitor = _component("transit_monitor")
    if monitor is None:
        abort(404)
    monitor.poll_if_stale(30)
    return render_template("transits.html", **_transit_context())


@bp.route("/partials/transits")
@login_required
def partial_transits():
    """The page's body (htmx, every 60 s)."""
    monitor = _component("transit_monitor")
    if monitor is None:
        abort(404)
    monitor.poll_if_stale(30)
    return render_template("_transits.html", **_transit_context())


@bp.route("/api/transits", methods=["GET"])
@localhost_or_login_required
def api_transits():
    """The forecast as fetched and what choco reads from it now
    (``summary``: the sky's state, the next transit, the quiet windows
    for a gain measurement), for anything that times a measurement."""
    monitor = _component("transit_monitor")
    if monitor is None:
        return {"error": "the transit forecast is not configured"}, 404
    context = _transit_context()
    return {"health": context["monitor"], "summary": context["summary"], "forecast": monitor.forecast}


@bp.route("/api/bffs", methods=["GET"])
@localhost_or_login_required
def api_bffs():
    """The bffs job's ``state.json`` as it is now: the bad feeds, which
    source flags each and why, and the element axis.  Without
    ``history`` (every change of the list since the first, megabytes)
    unless ``?history=1`` asks for it."""
    svc = _service_registry().get("bffs") or {}
    state = read_state_json(svc.get("state_file"))
    if state is None:
        return {"error": "the bffs job has no state file"}, 404
    if request.args.get("history") != "1":
        state = {k: v for k, v in state.items() if k != "history"}
    return state


# --- The X-engine page and a node's pages --------------------------------------


# The words a URL or form may carry: the started routes' actions, the
# modes, and the updatable panel's switch actions.
_STARTED_ACTIONS = {"start": True, "idle": False}

_MODES = {mode.value: mode for mode in Mode}

_SWITCH_ACTIONS = {"on": True, "off": False}


def _dashboard_context() -> dict:
    """The nodes, each node's config and updatable states (``states``, by
    key), and each node's server as the instrument monitor last read it:
    node_exporter and the PDU outlets (``hosts``; None when the monitor
    is not configured)."""
    nodes = _registry().nodes
    monitor = current_app.config.get("instrument_monitor")
    hosts = None
    if monitor is not None and monitor.configured:
        hosts = {n.name: host_health(n.name, monitor.devices) for n in nodes.values()}
    now = time.time()
    states = {n.key: node_states(n, now) for n in nodes.values()}
    return {"nodes": nodes, "states": states, "hosts": hosts}


@bp.route("/nodes")
@login_required
def dashboard():
    return render_template("dashboard.html", **_dashboard_context(), **_updatable_context())


@bp.route("/partials/dashboard-table")
@login_required
def partial_dashboard_table():
    return render_template("_dashboard_table.html", **_dashboard_context())


def _updatable_context() -> dict:
    """The X-engine page's updatable panel: a row per endpoint
    (``updatable.fleet_rows``) and the jobs that push some of them."""
    owners = {endpoint: name for name, job in JOBS.items() for endpoint in job.get("pushes", ())}
    return {"rows": fleet_rows(list(_registry().nodes.values()), owners), "jobs": JOBS}


@bp.route("/partials/updatable")
@login_required
def partial_updatable():
    return render_template("_updatable_table.html", **_updatable_context())


@bp.route("/nodes/updatable/<path:endpoint>", methods=["POST"])
@login_required
def set_updatable(endpoint):
    """Bulk-edit one updatable endpoint from the X-engine panel: queue a
    value on every node that has it, as that node's override (one
    ``UPDATABLE_CONFIG`` item per node; the sync loop pushes it).  A node
    has the endpoint when its file renders it or, in development, when
    its running config does (``updatable.endpoint_block``); a node whose
    block cannot take the value's fields (``fits_block``) is skipped and
    named.  The form carries ``action``: ``on`` / ``off`` for a switch
    (``valid_at_time_ns: 0`` rides along where the block has it), or
    ``library``, which drops the stored override on every node that has
    one (the node keeps its value until it restarts or another is set);
    else ``values``, a JSON object.  htmx gets the panel back with the
    outcome as an out-of-band flash; a form post a flash."""
    _check_csrf()

    def reply(category, text):
        return _control_reply("_updatable_table.html", _updatable_context(), (category, text))

    action = request.form.get("action", "")
    values = None
    if action in _SWITCH_ACTIONS or action == "library":
        pass
    elif "values" in request.form:
        try:
            values = json.loads(request.form["values"])
        except json.JSONDecodeError as e:
            return reply("error", f"/{endpoint}: invalid JSON ({e})")
        if not isinstance(values, dict):
            return reply("error", f"/{endpoint}: the value must be a JSON object")
    else:
        abort(400)
    orchestrator = _orchestrator()
    nodes = list(_registry().nodes.values())
    queued, skipped = [], []
    if action == "library":
        for node in nodes:
            if endpoint in (node.updatable_config or {}):
                orchestrator.submit_node(node.key, ChangeItem(
                    ChangeType.UPDATABLE_CONFIG, endpoint=endpoint))
                queued.append(node.key)
    else:
        for node in nodes:
            block = endpoint_block(node, endpoint)
            if block is None:
                continue
            value = (switch_values(block, _SWITCH_ACTIONS[action])
                     if action in _SWITCH_ACTIONS else dict(values))
            if not fits_block(value, block):
                skipped.append(node.key)
                continue
            orchestrator.submit_node(node.key, ChangeItem(
                ChangeType.UPDATABLE_CONFIG, endpoint=endpoint, values=value))
            queued.append(node.key)
    what = ("override dropped" if action == "library"
            else action if action in _SWITCH_ACTIONS else "value")
    logger.warning(f"updatable /{endpoint} {what} by {_audit_user()}: "
                   f"queued {queued}; skipped {skipped}")
    text = f"/{endpoint}: {what} queued on " + (", ".join(queued) if queued else "no node")
    if skipped:
        text += f"; skipped {', '.join(skipped)} (the block it runs cannot take the value)"
    return reply("success" if queued else "error", text)


def _node_control(node_key: str, partial: str, apply):
    """One node's control: *apply(node)* changes it and returns the flash
    (text, category).  htmx gets *partial* back in place; a plain form
    post the flash and a redirect to where it came from."""
    _check_csrf()
    node = _registry().get_node(node_key)
    if node is None:
        abort(404)
    text, category = apply(node)
    if request.headers.get("HX-Request"):
        return render_template(partial, node=node, key=node_key)
    flash(text, category)
    return redirect(request.referrer or url_for("web.dashboard"))


def _bulk(words: dict, word: str, group: str | None, apply):
    """A bulk control: *apply(nodes, value)* with *word*'s value from
    *words* on every node, or on *group*'s; the dashboard table back."""
    _check_csrf()
    if word not in words:
        abort(400)
    registry = _registry()
    nodes = registry.in_group(group) if group is not None else list(registry.nodes.values())
    if group is not None and not nodes:
        abort(404)
    apply(nodes, words[word])
    return _control_reply("_dashboard_table.html", _dashboard_context())


def _enter_mode(nodes, mode: Mode):
    """The mode step for a scope: normal lifts maintenance (each node in
    it to its resting mode, the others untouched); any other mode is
    entered outright.  Returns what the orchestrator does."""
    orchestrator = _orchestrator()
    return orchestrator.lift(nodes) if mode is Mode.NORMAL else orchestrator.set_mode(nodes, mode)


@bp.route("/nodes/set-started/<action>/<path:node_key>", methods=["POST"])
@login_required
def set_node_started(action, node_key):
    """Set one node's desired run state, ``start`` or ``idle``.  htmx
    gets the control back in place."""
    if action not in _STARTED_ACTIONS:
        abort(400)

    def want(node):
        _orchestrator().set_started([node], _STARTED_ACTIONS[action])
        return f"{node_key} {'started' if node.started else 'idle'}", "success"
    return _node_control(node_key, "_start_control.html", want)


@bp.route("/nodes/set-started-all/<action>", methods=["POST"])
@bp.route("/nodes/set-started-group/<group>/<action>", methods=["POST"])
@login_required
def set_started(action, group=None):
    """Set every node, or every node in *group*, to started or idle."""
    return _bulk(_STARTED_ACTIONS, action, group,
                 lambda nodes, on: _orchestrator().set_started(nodes, on))


@bp.route("/nodes/set-mode/<mode>/<path:node_key>", methods=["POST"])
@login_required
def set_node_mode(mode, node_key):
    """Put one node in *mode*.  htmx gets the control back in place,
    refused or not: the control offers only the steps the node may take
    (``Node.open_modes``), so a refused step came from a stale page and
    the control as it now stands is the answer.  A plain form post gets
    a flash (the refusal's reason, ``Node.refusal``) and a redirect."""
    if mode not in _MODES:
        abort(400)

    def enter(node):
        if _orchestrator().set_mode([node], _MODES[mode]):
            return f"{node_key}: {node.refusal(_MODES[mode])}", "error"
        return f"{node_key} {mode}", "success"
    return _node_control(node_key, "_mode_control.html", enter)


@bp.route("/nodes/set-mode-all/<mode>", methods=["POST"])
@bp.route("/nodes/set-mode-group/<group>/<mode>", methods=["POST"])
@login_required
def set_bulk_mode(mode, group=None):
    """The group mode control: put every node, or every node in
    *group*, in maintenance or development, or (``normal``) lift
    maintenance (``_enter_mode``)."""
    return _bulk(_MODES, mode, group, _enter_mode)


@bp.route("/nodes/edit/<path:node_key>", methods=["GET", "POST"])
@login_required
def node_edit(node_key):
    """A node's page: desired state and maintenance, live status, which
    library file it renders (the selector; a nodes.yaml edit), re-push
    and one-off controls, and its updatable config values.  The config
    text itself is edited in the library (/configs/edit/<path>)."""
    registry = _registry()
    node = registry.get_node(node_key)
    if node is None:
        flash(f"Node {node_key} not found", "error")
        return redirect(url_for("web.dashboard"))

    if request.method == "POST":
        _check_csrf()
        orchestrator = _orchestrator()
        action = request.form.get("action", "push_config")

        if action == "push_config":
            orchestrator.submit_node(node_key, ChangeItem(ChangeType.RESYNC))
            flash(f"Config re-push queued for {node_key}", "success")

        elif action == "oneshot":
            # A library file's text, started but never recorded as this
            # node's config (see _run_oneshot).  The helper's JSON body
            # is folded into a flash message since this caller is a
            # form post.  The path is validated before it is read.
            rel = request.form.get("config", "")
            try:
                path = library.file_path(registry, rel)
            except ValueError as e:
                flash(f"One-off not started: {e}", "error")
                return redirect(url_for("web.node_edit", node_key=node_key))
            if not path.is_file():
                flash(f"One-off not started: no such config file {rel}", "error")
                return redirect(url_for("web.node_edit", node_key=node_key))
            body, status = _run_oneshot([node], path.read_text(), _audit_user())
            if status == 400:
                flash(body["error"], "error")
            elif node_key in body["started"]:
                flash(f"One-off {rel} started on {node_key} "
                      f"(sha256 {body['sha256']}); nothing saved.",
                      "success")
            else:
                flash(f"One-off not started on {node_key}: "
                      f"{body['skipped'][node_key]}", "error")

        elif action == "set_config":
            # Which library file this node renders: a nodes.yaml edit,
            # so a registry rebuild (see library.set_node_configs).
            body, status = library.set_node_configs(
                _registry(), _orchestrator(), [node], request.form.get("config") or None,
                _audit_user())
            if status == 200:
                fresh = registry.get_node(node_key)
                flash(f"{node_key} now renders {fresh.config_filename}; "
                      "the registry was rebuilt, so every node is in "
                      "maintenance mode.", "success")
            else:
                flash(body["error"], "error")

        elif action == "update_config":  # updatable_config change
            endpoint = request.form.get("endpoint", "")
            raw_json = request.form.get("updatable_content", "")
            try:
                values = json.loads(raw_json)
            except json.JSONDecodeError as e:
                flash(f"Invalid JSON: {e}", "error")
                return redirect(url_for("web.node_edit", node_key=node_key))
            orchestrator.submit_node(node_key, ChangeItem(
                ChangeType.UPDATABLE_CONFIG, endpoint=endpoint, values=values))
            flash(f"Update queued for /{endpoint}", "success")

        return redirect(url_for("web.node_edit", node_key=node_key))

    # Extract updatable config blocks from the desired config (rendered
    # base + stored overrides). Using desired_config instead of the live
    # kotekan config means the UI still shows fields when a node is down
    # or when a newly added updatable block hasn't been pushed yet.
    # Pre-serialize to compact JSON strings so Jinja2 auto-escaping
    # safely handles quotes inside HTML attributes.  A block too long for
    # a text field (the gains) shows as its summary, without the form.
    desired = node.desired_config
    updatable_blocks = find_updatable_blocks(desired) if desired else {}
    updatable_json, updatable_long = {}, {}
    for endpoint, values in updatable_blocks.items():
        text = json.dumps(values, separators=(",", ": "))
        if len(text) <= FULL_MAX:
            updatable_json[endpoint] = text
        else:
            updatable_long[endpoint] = summarize_block(values)

    # Other nodes rendering the same file: a save here is a save for
    # them too, which the page says beside the file name.
    direct, _ = registry.users_of(node.config_filename)
    shared_with = [n.key for n in direct if n is not node]

    return render_template(
        "edit.html",
        node=node,
        node_key=node_key,
        updatable_json=updatable_json,
        updatable_long=updatable_long,
        shared_with=shared_with,
        config_files=registry.config_files(),
        nlines=_journal_lines_arg(),
        states=node_states(node),
    )


@bp.route("/nodes/partials/node-status/<path:node_key>")
@login_required
def partial_node_status(node_key):
    """The edit page's status rows, rendered from the worker's last probe.

    Deliberately no probe of its own: the node's worker is the only
    writer of ``node.status``, and its cadence (``poll_interval`` while
    reachable) already bounds how fresh this can be.
    """
    registry = _registry()
    node = registry.get_node(node_key)
    if node is None:
        abort(404)
    return render_template("_node_status.html", node=node, states=node_states(node))


#: How a kotekan log level is painted on the node page: errors and
#: worse red, warnings amber, the rest plain.
_LOG_LEVEL_TONES = {"EMERGENCY": "bad", "ALERT": "bad", "CRITICAL": "bad",
                    "ERROR": "bad", "WARNING": "warn"}


def _log_line(entry) -> dict:
    """One entry of kotekan's ``/logs`` reply as the node page shows it:
    the time to the millisecond in UTC, the level and its tone, the
    text.  A field of the wrong type shows blank, never raises."""
    if not isinstance(entry, dict):
        entry = {}
    ts, level, msg = entry.get("time"), entry.get("level"), entry.get("msg")
    stamp = ""
    if isinstance(ts, (int, float)) and not isinstance(ts, bool):
        try:
            stamp = (time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts))
                     + f".{int(ts * 1000) % 1000:03d}")
        except (ValueError, OverflowError, OSError):
            pass
    level = level if isinstance(level, str) else ""
    return {"time": stamp, "level": level,
            "msg": msg if isinstance(msg, str) else "",
            "tone": _LOG_LEVEL_TONES.get(level)}


@bp.route("/nodes/partials/node-logs/<path:node_key>")
@login_required
def partial_node_logs(node_key):
    """The newest lines of kotekan's log buffer on one node.

    A read of the node (``GET /logs``) per request, like the pipeline
    partial, so it works in every mode; nothing the worker owns is
    written.  kotekan sends its whole buffer (1000 lines at most) and
    ``?lines=`` trims what is shown.
    """
    registry = _registry()
    node = registry.get_node(node_key)
    if node is None:
        abort(404)
    nlines = _journal_lines_arg()
    reply = node.get_logs()
    lines = error = total = None
    if isinstance(reply, dict):
        error = reply["error"]
    elif reply is not None:
        total = len(reply)
        lines = [_log_line(entry) for entry in reply[-nlines:]]
    return render_template(
        "_node_logs.html", node=node, node_key=node_key, lines=lines,
        error=error, total=total, nlines=nlines,
    )


@bp.route("/pipeline/<path:node_key>")
@login_required
def node_pipeline_page(node_key):
    """Full-page interactive pipeline view.

    The graph pane fills the viewport (drag to pan, scroll to zoom,
    Fit/1:1 buttons) and buffer nodes with ``peek_hold`` are clickable —
    a click opens the live plot in a popup overlay pinned to the
    bottom-right corner, so the graph keeps the whole viewport.  The SVG
    is inlined after ``sanitize_pipeline_svg`` whitelist reconstruction.

    ``?layout=`` preselects an edge-routing preset (allowlisted against
    PIPELINE_LAYOUTS) so a layout choice survives a refresh and can be
    bookmarked; pipeline.js keeps the URL in step with the selector.
    """
    registry = _registry()
    node = registry.get_node(node_key)
    if node is None:
        flash(f"Node {node_key} not found", "error")
        return redirect(url_for("web.dashboard"))
    layout = request.args.get("layout", "")
    if layout not in PIPELINE_LAYOUTS:
        layout = "curves"
    return render_template(
        "pipeline.html", node=node, node_key=node_key,
        layout=layout, layouts=list(PIPELINE_LAYOUTS),
    )


@bp.route("/partials/node-pipeline-svg/<path:node_key>")
@login_required
def partial_node_pipeline_svg(node_key):
    """Sanitized inline SVG for the full-page pipeline view.

    ``?layout=`` selects an edge-routing preset; the value is an
    allowlist key into PIPELINE_LAYOUTS, never a raw dot argument.
    """
    registry = _registry()
    node = registry.get_node(node_key)
    if node is None:
        abort(404)
    layout = request.args.get("layout", "curves")
    layout_args = PIPELINE_LAYOUTS.get(layout, PIPELINE_LAYOUTS["curves"])
    dot = node.get_pipeline_dot()
    svg_markup = None
    # Which buffers are clickable needs a second kotekan read, and it can
    # fail on its own: distinguish "asked, got nothing" (buffers_ok, an
    # idle kotekan or a pipeline with no peek_hold) from "couldn't ask"
    # so the template doesn't leave the page promising amber buffers
    # that were never marked.
    buffers_ok = True
    clickable = set()
    if dot is not None:
        svg = render_dot_svg(dot, layout_args=layout_args)
        if svg is not None:
            buffers = node.get_buffers()
            buffers_ok = buffers is not None
            clickable = {name for name, info in (buffers or {}).items()
                         if isinstance(info, dict) and info.get("peek_hold")}
            svg_markup = sanitize_pipeline_svg(svg, clickable, node_key)
    return render_template(
        "_node_pipeline_svg.html",
        node_key=node_key, dot=dot, svg_markup=svg_markup,
        buffers_ok=buffers_ok, clickable_count=len(clickable),
    )


@bp.route("/plot/<path:node_key>")
@login_required
def node_plot_page(node_key):
    """Full-viewport live plot of one buffer.

    The same panel the pipeline page opens in its corner overlay, given
    the whole window: ``bufferplot.js`` renders into ``#buffer-plot``
    either way, and the ``data-buffer`` attribute here is what tells it
    to open full screen instead of waiting for a click.

    The view — dimension dispositions, series selection, mode, zoom —
    rides in the URL *fragment*, which is why nothing here parses it:
    it never reaches the server, and the page is bookmarkable and
    shareable without a round trip.  The buffer name is validated
    against the same allowlist the data API uses before it is handed to
    a template that puts it in an attribute.
    """
    registry = _registry()
    node = registry.get_node(node_key)
    if node is None:
        flash(f"Node {node_key} not found", "error")
        return redirect(url_for("web.dashboard"))
    buffer_name = request.args.get("buffer", "")
    if not _BUFFER_NAME_RE.fullmatch(buffer_name):
        flash("Invalid buffer name", "error")
        return redirect(url_for("web.node_pipeline_page", node_key=node_key))
    return render_template(
        "plot.html", node_key=node_key, title=buffer_name,
        subtitle=node.key,
        source_url=request.script_root + "/api/node-buffer-data/" + node_key
                   + "?buffer=" + quote(buffer_name, safe=""),
        source_id=node_key + "|" + buffer_name,
        back_url=url_for("web.node_pipeline_page", node_key=node_key),
        back_label="pipeline",
    )


@bp.route("/api/node-buffer-data/<path:node_key>")
@localhost_or_login_required
def api_node_buffer_data(node_key):
    """Frame-data proxy for the live buffer plots (``bufferplot.js``).

    ``?len=0`` returns kotekan's JSON reply as-is (frame descriptor,
    metadata, frame id) — the plotter fetches it once to learn the
    value type and extents.  ``?len>0`` (clamped, default 4 MiB)
    returns the newest frame's leading bytes as raw
    ``application/octet-stream`` — kotekan base64-encodes frame data
    inside its JSON reply, so choco decodes here rather than making
    the browser do it — with the frame id in ``X-Frame-Id`` so the
    poller can spot a stalled pipeline serving the same held frame.

    Errors are JSON: 400 bad buffer name / ``len``, 404 unknown node
    or no full frame in the buffer, 502 kotekan unreachable or reply
    malformed.
    """
    registry = _registry()
    node = registry.get_node(node_key)
    if node is None:
        return {"error": f"Node '{node_key}' not found"}, 404
    buffer_name = request.args.get("buffer", "")
    if not _BUFFER_NAME_RE.fullmatch(buffer_name):
        return {"error": "bad buffer name"}, 400
    length, error = _len_arg()
    if error:
        return error

    frame = node.get_buffer_frame(buffer_name, length=length)
    if frame is None:
        return {"error": "kotekan unreachable"}, 502
    if frame.get("error"):
        return {"error": frame["error"]}, 404
    if length == 0:
        dishlabels.fill_implicit_input_list(node.desired_config, frame)
        beam.fill_search_image_hints(node.desired_config, frame, buffer_name)
        return frame

    encoded = frame.get("data")
    if not isinstance(encoded, str) or frame.get("encoding") != "base64":
        return {"error": "unexpected kotekan reply: no base64 frame data"}, 502
    try:
        raw = base64.b64decode(encoded)
    except ValueError:
        return {"error": "unexpected kotekan reply: bad base64 frame data"}, 502
    resp = Response(raw, mimetype="application/octet-stream")
    # int-check before echoing kotekan-supplied values into headers —
    # Werkzeug rejects control characters with a 500, so don't let a
    # malformed reply get that far.
    frame_id = frame.get("frame_id")
    frame_size = frame.get("frame_size")
    resp.headers["X-Frame-Id"] = str(frame_id) if isinstance(frame_id, int) else ""
    resp.headers["X-Frame-Size"] = str(frame_size) if isinstance(frame_size, int) else ""
    resp.headers["Cache-Control"] = "no-store"
    return resp


@bp.route("/nodes/edit", methods=["GET"])
@login_required
def nodes_edit():
    """Render the nodes.yaml editor with drag-and-drop groups."""
    registry = _registry()
    groups: dict[str, list] = {}
    for node in registry.nodes.values():
        groups.setdefault(node.group, []).append(node)
    return render_template("nodes.html", groups=groups,
                           config_files=registry.config_files())


@bp.route("/nodes/edit", methods=["POST"])
@login_required
def nodes_save():
    """Validate the posted JSON structure, save nodes.yaml, and reload."""
    _check_csrf_header()

    try:
        new_data = validate_nodes_payload(request.get_json(silent=True) or {},
                                          _registry().configs_dir)
    except ValueError as e:
        return {"error": str(e)}, 400
    try:
        _orchestrator().apply_nodes_update(new_data)
    except Exception as e:
        logger.exception("Failed to apply nodes update")
        return {"error": str(e)}, 500

    flash("Node registry saved; all nodes placed in maintenance mode.",
          "success")
    return {"status": "ok"}


# --- The JSON API the jobs and the CLI use -------------------------------------


def _apply_update(nodes: list, data: dict, scope: dict) -> tuple[dict, int]:
    """One ``/update`` body applied to *nodes* (a group or a single node).

    ``base_config`` and ``updatable_config`` queue one :class:`ChangeItem`
    on every node; ``set_started`` sets the flag, ``set_mode`` the mode
    and ``set_maintenance`` enters maintenance or lifts it (each node to
    its resting mode), waking the workers exactly as the dashboard
    controls do; ``set_config`` rewrites nodes.yaml and rebuilds the
    registry.  *scope* is echoed in the reply (``{"group": g}`` or
    ``{"node": key}``).
    """
    action = data.get("action", "")
    if action == "base_config":
        content = data.get("config_content", "")
        try:
            nodes[0].render(content)  # template vars are shared
        except Exception as e:
            return {"error": f"Invalid config: {e}"}, 400
        item = ChangeItem(ChangeType.BASE_CONFIG, config_content=content)
    elif action == "updatable_config":
        endpoint = data.get("endpoint", "")
        values = data.get("values")
        if not endpoint or values is None:
            return {"error": "endpoint and values are required"}, 400
        item = ChangeItem(ChangeType.UPDATABLE_CONFIG,
                          endpoint=endpoint, values=values)
    elif action in ("set_started", "set_maintenance"):
        attr = action.removeprefix("set_")
        value = data.get(attr)
        if not isinstance(value, bool):
            return {"error": f"{attr} must be a boolean"}, 400
        if attr == "started":
            _orchestrator().set_started(nodes, value)
        else:
            _enter_mode(nodes, Mode.MAINTENANCE if value else Mode.NORMAL)
        return {"status": "ok", **scope, attr: value}, 200
    elif action == "set_mode":
        mode = data.get("mode")
        if not isinstance(mode, str) or mode not in _MODES:
            return {"error": "mode must be one of " + ", ".join(_MODES)}, 400
        refused = _orchestrator().set_mode(nodes, _MODES[mode])
        if refused:
            return {"error": "; ".join(f"{n.key}: {n.refusal(_MODES[mode])}" for n in refused),
                    "refused": [n.key for n in refused]}, 409
        return {"status": "ok", **scope, "mode": mode}, 200
    elif action == "set_config":
        # Which library file the nodes render (null: their per-node
        # files).  Not a queue item: a nodes.yaml edit and registry
        # rebuild, which pauses the cluster (see library.set_node_configs).
        config = data.get("config")
        if config is not None and not isinstance(config, str):
            return {"error": "config must be a string or null"}, 400
        body, status = library.set_node_configs(_registry(), _orchestrator(), nodes,
                                                config or None, _audit_user())
        return (body | scope if status == 200 else body), status
    else:
        return {"error": f"Unknown action '{action}'"}, 400
    orchestrator = _orchestrator()
    for node in nodes:
        orchestrator.submit_node(node.key, item)
    return {"status": "queued", **scope, "action": action}, 200


def _targets(group: str, node: str | None):
    """The nodes a group or node route addresses and the scope its reply
    names, or the error reply."""
    registry = _registry()
    if node is None:
        nodes = registry.in_group(group)
        if not nodes:
            return None, None, ({"error": f"Group '{group}' not found"}, 404)
        return nodes, {"group": group}, None
    key = f"{group}/{node}"
    obj = registry.get_node(key)
    if obj is None:
        return None, None, ({"error": f"Node '{key}' not found"}, 404)
    return [obj], {"node": key}, None


@bp.route("/update/<group>", methods=["POST"])
@bp.route("/update/<group>/<node>", methods=["POST"])
@localhost_or_login_required
def update(group, node=None):
    """Queue a config change for every node in a group, or for one node."""
    nodes, scope, error = _targets(group, node)
    if error:
        return error
    return _apply_update(nodes, request.get_json(silent=True) or {}, scope)


_ONESHOT_SKIP_REASONS = {
    NodeStatus.DOWN: "unreachable",
    NodeStatus.STARTING: "starting",
    NodeStatus.STARTED: "running",
    NodeStatus.UNKNOWN: "unknown state",
}


def _run_oneshot(nodes: list, content: str, user: str) -> tuple[dict, int]:
    """Start *content* on every node in *nodes* that is paused and idle,
    recording nothing.

    This is a control, not a config change: the text is rendered, POSTed
    to ``/start`` on each eligible node, and forgotten -- no base file,
    no updatable store, no in-memory desired state.  The only trace is
    the audit line, which carries the config's sha256 because nothing
    else does.  Two preconditions, both checked per node:

    - **maintenance on** -- outside it the next poll would see base
      drift and restart the node onto its recorded config within one
      poll interval, so the one-off could not stick.  Lifting
      maintenance later reverts it the same way, which scopes a one-off
      to the maintenance window by construction.
    - **kotekan IDLE**, from a fresh probe rather than the cached status
      (up to a poll interval stale, or ``max_retry_interval`` for a node
      that was backing off) -- a one-off never kills, so the "no
      destructive writes while paused" rule holds.

    The fan-out is spawn-and-join like startup discovery, not bounded by
    the restart semaphore: that semaphore limits kill-and-start
    sequences because they are disruptive, and there is no kill here.
    Each started node gets a POLL item so its worker observes the new
    state now rather than a poll interval from now; the route never sets
    ``node.status`` itself -- if kotekan accepted the POST but the
    pipeline failed to come up, the poll is what tells the truth.

    Returns ``(body, status)``: 400 if the text does not render (nothing
    contacted), 409 if every node was skipped, 200 otherwise; the body
    carries ``started`` and per-node ``skipped`` reasons either way.
    """
    try:
        rendered = nodes[0].render(content)  # template vars are shared
    except Exception as e:
        return {"error": f"Invalid config: {e}"}, 400

    digest = hashlib.sha256(content.encode("utf-8")).hexdigest()[:12]
    started: list[str] = []
    skipped: dict[str, str] = {}

    def one(node):
        if not node.maintenance:
            skipped[node.key] = "not in maintenance"
            return
        probe = node.get_status()
        if probe != NodeStatus.IDLE:
            skipped[node.key] = _ONESHOT_SKIP_REASONS.get(probe, probe.value)
            return
        if node.start(rendered, override_maintenance=True):
            started.append(node.key)
        else:
            skipped[node.key] = "/start failed"

    gevent.joinall([gevent.spawn(one, n) for n in nodes])
    started.sort()

    logger.warning(
        f"oneshot by {user}: sha256 {digest}, {len(content)} bytes; "
        f"started {started}; skipped {skipped}"
    )
    orchestrator = _orchestrator()
    for key in started:
        orchestrator.submit_node(key, ChangeItem(ChangeType.POLL))

    body = {"started": started, "skipped": skipped, "sha256": digest}
    return body, (200 if started else 409)


@bp.route("/oneshot/<group>", methods=["POST"])
@bp.route("/oneshot/<group>/<node>", methods=["POST"])
@localhost_or_login_required
def oneshot(group, node=None):
    """Start a config on a group's paused, idle nodes, or on one such
    node, without recording it."""
    nodes, _scope, error = _targets(group, node)
    if error:
        return error
    data = request.get_json(silent=True) or {}
    return _run_oneshot(nodes, data.get("config_content", ""), _audit_user())


def _node_to_dict(node) -> dict:
    config, updatable = node_states(node)
    return {
        "key": node.key,
        "group": node.group,
        "name": node.name,
        "host": node.host,
        "port": node.port,
        "config": node.config_filename,
        "started": node.started,
        "mode": node.mode.value,
        "maintenance": node.maintenance,
        "hold": node.hold,
        "development": node.development,
        "status": node.status.value,
        "config_state": {"state": config.state, "note": config.note},
        "updatable_state": {"state": updatable.state, "note": updatable.note},
        "last_seen": node.last_seen,
        "last_seen_ago": node.last_seen_ago,
        "version": node.version,
        "version_info": node.version_info,
        "error": node.error,
        "queue_depth": node.queue_depth,
    }


@bp.route("/api/status", methods=["GET"])
@localhost_or_login_required
def api_status():
    """Simple overall health: choco itself, services, and node counts.

    The detailed per-node dump lives at /api/nodes/status; /metrics
    renders the same snapshots, and more, through ``choco.metrics``.
    """
    return {
        "up": True,
        "started_at": _STARTED_AT,
        "services": {name: (health or {}).get("health", "unknown")
                     for name, health in _services_health().items()},
        "nodes": _node_counts(_registry()),
    }


def _trigger_log() -> trigger.TriggerLog:
    """The trigger record, opened on first use (the state root is only
    final once the app is configured)."""
    log = current_app.config.get("trigger_log")
    if log is None:
        log = trigger.TriggerLog(_state_root() / "server" / "baseband_triggers.jsonl")
        current_app.config["trigger_log"] = log
    return log


@bp.route("/metrics", methods=["GET"])
def metrics():
    """Prometheus metrics (``choco.metrics``).

    Deliberately unauthenticated (Prometheus scrapes from another
    host and speaks neither login sessions nor our CSRF); it exposes
    only aggregate health and the jobs' own numbers — no node names,
    hosts, or configs.
    """
    registry = _registry()
    orchestrator = _orchestrator()
    root = _state_root()
    text = render_metrics(
        started_at=_STARTED_AT,
        services=_services_health(),
        nodes=registry.nodes.values(),
        workers=filter(None, (orchestrator.worker_status(key) for key in registry.nodes)),
        job_dirs={name: root / name for name in JOBS},
        triggers=(dict(_trigger_log().counts)
                  if current_app.config.get("trigger_cfg") else None),
        scheduled=(dict(_trigger_log().scheduled_counts)
                   if current_app.config.get("trigger_cfg") else None),
        state_unsaved=orchestrator.state_unsaved,
    )
    return Response(text, mimetype="text/plain; version=0.0.4")


@bp.route("/api/nodes/status", methods=["GET"])
@localhost_or_login_required
def api_nodes_status():
    """Per-node runtime status plus an aggregate summary."""
    registry = _registry()
    orchestrator = _orchestrator()
    nodes = [_node_to_dict(n) | {"worker": orchestrator.worker_status(n.key)}
             for n in registry.nodes.values()]
    return {"summary": _node_counts(registry), "nodes": nodes}


@bp.route("/api/nodes", methods=["GET"])
@localhost_or_login_required
def api_nodes():
    """Node registry (the nodes.yaml contents) as JSON."""
    registry = _registry()
    groups: dict[str, list] = {}
    for node in registry.nodes.values():
        groups.setdefault(node.group, []).append({
            "name": node.name,
            "host": node.host,
            "port": node.port,
            "config": node.config_filename,
            "started": node.started,
            # the sync loop's last probe, so a job can tell a node that
            # is down from one worth polling (bffs's rfi source)
            "status": node.status.value,
        })
    return {"groups": groups}


@bp.route("/api/config/<group>", methods=["GET"])
@bp.route("/api/config/<group>/<node>", methods=["GET"])
@localhost_or_login_required
def api_config(group, node=None):
    """A node's desired kotekan config, as JSON: what its worker would
    push.  For a group, its first member's: group configs are broadcast
    together, so any member represents the group, and jobs use this to
    learn the element layout (``dish_inputs``) that kotekan's bad-input
    mask is indexed against, without touching data files.  The check
    that moving a node onto a library file changed nothing is a diff of
    this before and after."""
    nodes, _scope, error = _targets(group, node)
    if error:
        return error
    sample = nodes[0]
    if sample.desired_config is None:
        return {"error": sample.config_problem}, 503
    return sample.desired_config
