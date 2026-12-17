"""Flask routes for the choco web UI."""

import base64
import hashlib
import json
import logging
import math
import re
import secrets
import time
from pathlib import Path
from urllib.parse import quote, urlsplit

import gevent
from markupsafe import Markup

from flask import (
    Blueprint, Response, render_template, request, redirect, url_for, flash,
    current_app, session, abort, send_file,
)

from . import auth, library
from .auth import current_user, localhost_or_login_required, login_required, logout_user
from .jobclient import MANUAL_OVERRIDES_NAME, RUN_NAME, STATE_NAME, STATE_ROOT
from .acqtree import MERGED_NAME_RE
from .archive import ACQ_NAME_RE as ARCHIVE_ACQ_RE, dumps_item, gains_item, join_root
from .datafiles import (TIMELINE_NAME, baseband_facts, human_bytes, notes_html,
                        read_baseband_dir, read_notes, run_blocking, timeline_rows, utc_minute)
from . import dishlabels
from .instrument import (CRATE_OUTLET, PAGE_POLL_S, SWITCH_OUTLET, worst_tone, ago, board_layout, flow_diagram,
                         health_tone, host_health, job_tone, job_word, node_tone, outlet_watts,
                         overview as instrument_overview, transfer_state)
from .pdbmap import (PdbMap, cross_check, dish_layout, kotekan_dish_labels, row_entries,
                     valid_channel_address)
from .waterfalls import (coarse_image as wf_coarse_image, coarse_view_context as wf_coarse_view_context,
                         mask_columns as wf_mask_columns, sheet_context as wf_sheet_context,
                         matrix_context as wf_matrix_context, matrix_image as wf_matrix_image,
                         open_stream, overview_of, parse_elements, rendered_index,
                         strips as wf_strips, triangle as wf_triangle,
                         view_context as wf_view_context)
from .jobdetail import (JOB_DETAILS, MAPMAKER_IMAGES, float_or_none, fmt_utc,
                        job_manual_path, same_path)
from .jobstatus import (EOP_STALE_AFTER_S, job_logs, job_status, read_state_json,
                        timer_status)
from .manualflags import toggle_manual_flag
from .metrics import render as render_metrics
from .fengine import gain_session_live, gain_steps
from .gnss import timeline as transit_timeline
from .pipeline_svg import PIPELINE_LAYOUTS, render_dot_svg, sanitize_pipeline_svg
from .state import Mode, NodeStatus, find_updatable_blocks, fits_block, validate_nodes_payload
from .sync import ChangeItem, ChangeType
from . import beam, tracking, trigger
from .updatable import FULL_MAX, endpoint_block, fleet_rows, node_states, summarize as summarize_block, switch_values

logger = logging.getLogger(__name__)

bp = Blueprint("web", __name__)

# Module import happens once at startup, so this doubles as the process
# start time (surfaced via /api/status and /metrics).
_STARTED_AT = time.time()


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


def _control_reply(partial: str, context: dict, notice: tuple[str, str] | None = None):
    """Reply to a dashboard control: *partial* for htmx, with *notice*
    (category, text) as its out-of-band flash when there is one; else
    the flash and the dashboard."""
    if request.headers.get("HX-Request"):
        return render_template(partial, **context, notice=notice)
    if notice:
        flash(notice[1], notice[0])
    return redirect(url_for("web.dashboard"))


def _dashboard_reply():
    return _control_reply("_dashboard_table.html", _dashboard_context())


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


# The words a URL or form may carry: the started routes' actions, the
# modes, and the updatable panel's switch actions.
_STARTED_ACTIONS = {"start": True, "idle": False}
_MODES = {mode.value: mode for mode in Mode}
_SWITCH_ACTIONS = {"on": True, "off": False}


# --- Authentication routes ---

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


# --- who is here -----------------------------------------------------------
#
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


# --- Main routes (all require login) ---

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


def _state_root() -> Path:
    """Where the jobs keep their files: ``state_dir`` (default
    ``/var/lib/choco``), the root systemd's ``StateDirectory=choco/<job>``
    lays out.  Everything choco reads back from a job sits under it."""
    return Path(current_app.config.get("state_dir") or STATE_ROOT)


def _send_png(path: Path | None):
    """A job's PNG as it stands, revalidated on every request."""
    if path is None or not path.is_file():
        abort(404)
    return send_file(path, mimetype="image/png", conditional=True, max_age=0)


def _component(key: str):
    """The app's *key* -- a monitor, an archive, the scan, the store --
    when it is there and configured, else None: one test per route, not
    two."""
    obj = current_app.config.get(key)
    return obj if obj is not None and obj.configured else None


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


@bp.route("/nodes")
@login_required
def dashboard():
    return render_template("dashboard.html", **_dashboard_context(), **_updatable_context())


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


# --- Nodes-registry editor (nodes.yaml) ---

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


@bp.route("/configs")
@login_required
def configs_page():
    """The config library: every config file under configs_dir, with
    the nodes that render or include each."""
    registry = _registry()
    files = [library.entry(registry, rel) for rel in registry.config_files()]
    return render_template("configs.html", files=files,
                           upstream=current_app.config.get("upstream"))


def _library_pull(dry_run: bool) -> tuple[dict, int]:
    """``library.pull`` with the app's upstream, by the request's user."""
    return library.pull(_registry(), _orchestrator(), current_app.config.get("upstream"),
                        dry_run, _audit_user())


@bp.route("/configs/pull", methods=["POST"])
@login_required
def configs_pull():
    """The library page's "Pull <dir> from GitHub" button: mirror the
    upstream config directory and say what changed (``library.pull``)."""
    _check_csrf()
    result, status = _library_pull(dry_run=False)
    if status != 200:
        flash(f"Not pulled: {result['error']}", "error")
    else:
        flash(result["summary"], "success")
    return redirect(url_for("web.configs_page"))


@bp.route("/configs/new", methods=["POST"])
@login_required
def config_new():
    """Create an empty library file and open it in the editor."""
    _check_csrf()
    registry = _registry()
    name = request.form.get("name", "").strip()
    try:
        path = library.file_path(registry, name)
    except ValueError as e:
        flash(f"Not created: {e}", "error")
        return redirect(url_for("web.configs_page"))
    if path.exists():
        flash(f"{name} already exists", "error")
    else:
        library.write_file(registry, _orchestrator(), name, "", _audit_user())
        flash(f"Created {name}", "success")
    return redirect(url_for("web.config_edit", name=name))


@bp.route("/configs/edit/<path:name>", methods=["GET", "POST"])
@login_required
def config_edit(name):
    """Edit one library file.

    A save is rendered through every node that uses the file before it
    is written; a change that would break any of them is refused with
    that node's error.  The path comes from the URL, so it is validated
    (``resolve_config_path``) before anything is opened: 404 otherwise.
    """
    registry = _registry()
    try:
        path = library.file_path(registry, name)
    except ValueError:
        abort(404)
    if not path.is_file():
        abort(404)
    entry = library.entry(registry, name)
    if request.method == "POST":
        _check_csrf()
        # Browsers submit textarea text with CRLF line endings.
        content = request.form.get("content", "").replace("\r\n", "\n")
        affected, error = library.check_save(registry, name, content)
        if error:
            flash(f"Not saved: {error}", "error")
            return render_template("config_edit.html", entry=entry,
                                   content=content)
        library.write_file(registry, _orchestrator(), name, content, _audit_user())
        flash(f"Saved {name}"
              + (f"; re-rendered {', '.join(affected)}" if affected else ""),
              "success")
        return redirect(url_for("web.config_edit", name=name))
    return render_template("config_edit.html", entry=entry,
                           content=path.read_text())


# --- htmx partial endpoints for live updates ---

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


def _scope_nodes(group: str | None) -> list:
    """The nodes a bulk route addresses: *group*'s, or every node."""
    registry = _registry()
    nodes = registry.in_group(group) if group is not None else list(registry.nodes.values())
    if group is not None and not nodes:
        abort(404)
    return nodes


def _bulk(words: dict, word: str, group: str | None, apply):
    """A bulk control: *apply(nodes, value)* with *word*'s value from
    *words* on every node, or on *group*'s; the dashboard table back."""
    _check_csrf()
    if word not in words:
        abort(400)
    apply(_scope_nodes(group), words[word])
    return _dashboard_reply()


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
        _orchestrator().set_flag([node], "started", _STARTED_ACTIONS[action])
        return f"{node_key} {'started' if node.started else 'idle'}", "success"
    return _node_control(node_key, "_start_control.html", want)


@bp.route("/nodes/set-started-all/<action>", methods=["POST"])
@bp.route("/nodes/set-started-group/<group>/<action>", methods=["POST"])
@login_required
def set_started(action, group=None):
    """Set every node, or every node in *group*, to started or idle."""
    return _bulk(_STARTED_ACTIONS, action, group,
                 lambda nodes, on: _orchestrator().set_flag(nodes, "started", on))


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
        _fill_implicit_input_list(node, frame)
        _fill_search_image_hints(node, frame, buffer_name)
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


def _fill_implicit_input_list(node, frame: dict) -> None:
    """Spell out the element identities a compact ``DishInputs`` descriptor implies.

    kotekan (develop since PR #1658, 2026-09-11) compacts a ``DishInputs``
    frame to the telescope's connected elements and sends only their
    count: which fiducial inputs they are is implied by the
    ``dish_inputs`` table it runs with — the one choco pushed.  Derive
    the list the same way (``dishlabels.connected_elements``) from the
    node's desired config and hand it to the plotter as ``input_list``,
    the wire form the kv-branch builds send explicitly (a descriptor that
    already carries one is left alone).  The result is used only when it
    is exactly ``num_elements`` long: a rule drift between kotekan and
    choco then shows as a frame without identities (the plotter renders
    it generically) rather than as mislabelled inputs.
    """
    desc = frame.get("frame_desc")
    if (not isinstance(desc, dict) or desc.get("frame_desc_type") != "N2"
            or desc.get("n2_layout") != "DishInputs" or "input_list" in desc):
        return
    num_elements = desc.get("num_elements")
    if isinstance(num_elements, bool) or not isinstance(num_elements, int):
        return
    try:
        inputs = dishlabels.connected_elements(node.desired_config)
    except ValueError:                    # a table kotekan would refuse too
        return
    if inputs is not None and len(inputs) == num_elements:
        desc["input_list"] = inputs


def _search_stage(config, buffer_name: str) -> dict | None:
    """The ``IncoherentBeamSearch`` block of *config* whose ``snr_buf`` is
    *buffer_name*, or None."""
    if not isinstance(config, dict):
        return None
    if (config.get("kotekan_stage") == "IncoherentBeamSearch"
            and config.get("snr_buf") == buffer_name):
        return config
    for value in config.values():
        found = _search_stage(value, buffer_name)
        if found is not None:
            return found
    return None


def _search_number(stage: dict, key: str, default: float) -> float | None:
    """A positive number from the stage block, *default* when the key is
    absent, None when it holds anything else."""
    value = stage.get(key, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not value > 0:
        return None
    return float(value)


def trial_dms(stage: dict, limit: int = 100000) -> list[float] | None:
    """The trial DMs an ``IncoherentBeamSearch`` block asks for.

    Mirrors the stage's grid (kotekan ``lib/stages/IncoherentBeamSearch.cpp``):
    from ``dm_min`` the step is ``dm_step_min`` up to ``dm_knee`` and grows
    from there as a power law that reaches ``dm_step_max`` at ``dm_max``.
    The defaults are the stage's.  None for a block the stage would
    refuse, or one that asks for more than *limit* trials.
    """
    dm_min = _search_number(stage, "dm_min", 100.0)
    dm_max = _search_number(stage, "dm_max", 1500.0)
    step_min = _search_number(stage, "dm_step_min", 0.12)
    step_max = _search_number(stage, "dm_step_max", 0.56)
    if None in (dm_min, dm_max, step_min, step_max):
        return None
    dm_knee = _search_number(stage, "dm_knee", dm_min)
    if dm_knee is None or not dm_min <= dm_knee < dm_max or step_max < step_min:
        return None
    growth = math.log(step_max / step_min) / math.log(dm_max / dm_knee)
    dms, dm = [], dm_min
    while dm <= dm_max:
        if len(dms) == limit:
            return None
        dms.append(dm)
        dm += step_min * max(dm / dm_knee, 1.0) ** growth
    return dms


def _fill_search_image_hints(node, frame: dict, buffer_name: str) -> None:
    """Tell the plotter what an ``IncoherentBeamSearch`` S/N image means.

    The image is S/N per (pass, trial DM); the descriptor says neither
    where the search flags a candidate nor which DM a trial is.  Both
    follow from the stage's block in the node's desired config, so they
    are added here: ``flag_threshold`` (the plotter colours from it up;
    the S/N from which a candidate counts, not the lower one from which
    the stage lists it),
    ``flag_near`` one sigma below it (the plotter's pale band: noise
    reaches it about twice a minute, so it shows what a faint event
    looks like) and ``axis_values`` for the ``DM`` axis.  The DM list is used only
    when it is exactly as long as the axis: a drift between this mirror
    and the stage then shows as an axis numbered by trial, not as wrong
    DMs.
    """
    desc = frame.get("frame_desc")
    if not isinstance(desc, dict):
        return
    stage = _search_stage(node.desired_config, buffer_name)
    if stage is None:
        return
    # The stage lists candidates from ``threshold`` and gives one below
    # ``trigger_min_snr`` the flag "low_snr": what counts is above both.
    listed = _search_number(stage, "threshold", 8.0)
    counted = _search_number(stage, "trigger_min_snr", 7.5)
    if listed is not None and counted is not None:
        desc["flag_threshold"] = max(listed, counted)
        desc["flag_near"] = desc["flag_threshold"] - 1.0
    dms = trial_dms(stage)
    extents, dimnames = desc.get("extents"), desc.get("dimnames")
    if (dms is not None and isinstance(extents, list) and isinstance(dimnames, list)
            and len(extents) == len(dimnames) and "DM" in dimnames
            and extents[dimnames.index("DM")] == len(dms)):
        desc["axis_values"] = {"DM": [round(dm, 3) for dm in dms]}


_GAIN_DATASET_RE = re.compile(r"[A-Za-z0-9_./\-]+")
# The archive changes when someone recalibrates, not every few seconds,
# and gain_coeff is 8.4 MB — so the panel polls slowly and asks for the
# whole dataset (a byte prefix would cut the frequency axis in half).
GAIN_POLL_MS = 30000
GAIN_CHECK_S = 30       # an open card asks whether it is still current
GAIN_FETCH_BYTES = 16 * 1024 * 1024


@bp.route("/api/fpga/gain-data")
@login_required
def api_fpga_gain_data():
    """The F-engine's digital gains, in the buffer-plot protocol.

    Deliberately the *same* wire format as ``/api/node-buffer-data``:
    ``?len=0`` returns a descriptor (``value_type`` / ``extents`` /
    ``dimnames``) plus metadata, ``?len>0`` returns leading bytes as
    ``application/octet-stream``.  An HDF5 dataset is already a C-order
    array with named axes, so speaking this protocol means the whole
    plotting stack — dimension table, folds, series, zoom, full-screen
    page — works on gains with no client-side special case.

    ``X-Frame-Id`` carries the archive's ``update_id``, so the plotter's
    staleness note reads as "the gains have not changed" rather than
    pretending to a liveness the file does not have.
    """
    archive = _component("gain_archive")
    if archive is None:
        return {"error": "fpga_master is not configured"}, 404
    dataset = request.args.get("dataset", "")
    if not _GAIN_DATASET_RE.fullmatch(dataset):
        return {"error": "bad dataset name"}, 400
    length, error = _len_arg()
    if error:
        return error

    info = archive.to_dict()
    update_id = _first_scalar(info["scalars"].get("update_id"))
    return _archive_data_response(archive, dataset, length, update_id)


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


def _archive_data_response(archive, dataset: str, length: int, frame_id):
    """One HDF5 dataset in the buffer-plot wire format (see
    api_fpga_gain_data); *frame_id* is what the plotter's staleness note
    compares, the archive's update id or its file identity."""
    desc = archive.describe(dataset)
    if desc is None:
        return {"error": archive.error or f"no dataset '{dataset}'"}, 404
    info = archive.to_dict()
    if length == 0:
        return {
            "frame_desc": {
                "value_type": desc["value_type"],
                "extents": desc["extents"],
                "dimnames": desc["dimnames"],
            },
            "frame_id": frame_id,
            "frame_size": desc["bytes"],
            "metadata": {
                "dataset": dataset,
                "attrs": info["attrs"],
                "scalars": info["scalars"],
                "index_map": info["index_map"],
                "fetched_at": info["fetched_at"],
            },
        }

    raw = archive.dataset(dataset)
    if raw is None:
        return {"error": archive.error or "archive unreadable"}, 502
    resp = Response(raw[:length], mimetype="application/octet-stream")
    resp.headers["X-Frame-Id"] = str(frame_id or "")
    resp.headers["X-Frame-Size"] = str(len(raw))
    resp.headers["Cache-Control"] = "no-store"
    return resp


# --- the calibration job's newest gains, the same way ------------------------

def _calibration_gain_context() -> dict:
    """What the CALIBRATION page's solution card shows: the newest archive's
    datasets and headline attributes, or why there is nothing to show."""
    archive = _component("calibration_archive")
    if archive is None:
        return {"available": False, "error": "no archive reader", "datasets": []}
    if not archive.refresh():
        return {"available": False, "error": archive.error, "datasets": []}
    info = archive.to_dict()
    attrs = info.get("attrs") or {}
    transit = _first_scalar(attrs.get("transit_time"))
    return {
        "available": True, "error": None,
        "datasets": info["datasets"],
        "filename": archive.path.name if archive.path else None,
        "source": _first_scalar(attrs.get("source")),
        "transit_fmt": fmt_utc(transit) if isinstance(transit, (int, float)) else None,
        "good_frac": float_or_none(_first_scalar(attrs.get("good_frac"))),
    }


@bp.route("/partials/calibration-gains")
@login_required
def partial_calibration_gains():
    """The solution card, loaded after the page paints: reading the
    archive is a subprocess and must not delay the facts above it."""
    return render_template("_calibration_gains.html", gains=_calibration_gain_context(),
                           poll_ms=GAIN_POLL_MS, fetch_bytes=GAIN_FETCH_BYTES)


@bp.route("/api/calibration/gain-data")
@localhost_or_login_required
def api_calibration_gain_data():
    """The newest night's gains, dataset by dataset, in the buffer-plot protocol
    (see api_fpga_gain_data).  The frame id is the file and its mtime, so
    the plotter's staleness note means "no new solution"."""
    archive = _component("calibration_archive")
    if archive is None:
        return {"error": "no archive reader"}, 404
    dataset = request.args.get("dataset", "")
    if not _GAIN_DATASET_RE.fullmatch(dataset):
        return {"error": "bad dataset name"}, 400
    length, error = _len_arg()
    if error:
        return error
    if not archive.refresh():
        return {"error": archive.error or "no gain solution archived yet"}, 404
    frame_id = f"{archive.path.name}@{archive.mtime:.0f}" if archive.path else None
    return _archive_data_response(archive, dataset, length, frame_id)


@bp.route("/service/calibration/gain.h5")
@login_required
def calibration_gain_file():
    """The newest archived solution itself."""
    archive = _component("calibration_archive")
    raw = archive.file_bytes() if archive is not None else None
    if raw is None:
        flash(f"Gain solution unavailable: {archive.error if archive else 'no archive reader'}",
              "error")
        return redirect(url_for("web.service_page", name="calibration"))
    resp = Response(raw, mimetype="application/x-hdf5")
    resp.headers["Content-Disposition"] = \
        f'attachment; filename="{archive.path.name}"'
    resp.headers["Cache-Control"] = "no-store"
    return resp


@bp.route("/service/calibration/plot")
@login_required
def calibration_gain_plot_page():
    """Full-viewport plot of one dataset of the newest solution."""
    dataset = request.args.get("dataset", "")
    if not _GAIN_DATASET_RE.fullmatch(dataset):
        flash("Invalid dataset name", "error")
        return redirect(url_for("web.service_page", name="calibration"))
    return render_template("plot.html", title=dataset, subtitle="calibration solution",
                           source_url=request.script_root + "/api/calibration/gain-data?dataset="
                                      + quote(dataset, safe=""),
                           source_id="calibration-gain|" + dataset,
                           back_url=url_for("web.service_page", name="calibration"),
                           back_label="calibration",
                           node_key=None, poll_ms=GAIN_POLL_MS,
                           fetch_bytes=GAIN_FETCH_BYTES)


@bp.route("/partials/fpga-gains")
@login_required
def partial_fpga_gains():
    """The gain card, loaded after the page paints.

    Rendering it pulls the archive from fpga_master — 8.4 MB and a
    subprocess on a cold cache.  That must not be in the way of a page
    whose first job is showing whether the F-engine is up, so the card
    arrives on its own (``hx-trigger="load"``) and a failure degrades to
    a note inside it.

    An open card then asks every ``GAIN_CHECK_S`` with the ``have`` it was
    rendered with, and gets a 204 (htmx leaves the card and its plot
    alone) unless there is something else to show.  The file is read
    again only while fpga_master is not well, after a failed read, or
    after a start, which is when gains are loaded.
    """
    have = request.args.get("have")
    archive = _component("gain_archive")
    monitor = current_app.config.get("fpga_monitor")
    if (have is not None and archive is not None and archive.error is None
            and monitor is not None and monitor.health == "ok"
            and have == _gain_card_id(archive)):
        return "", 204
    gains = _gain_context()
    card_id = _gain_card_id(archive) if archive is not None else ""
    if have is not None and have == card_id:
        return "", 204
    return render_template("_fpga_gains.html", gains=gains, transits=_transit_context(with_timeline=False),
                           poll_ms=GAIN_POLL_MS, fetch_bytes=GAIN_FETCH_BYTES,
                           card_id=card_id, check_s=GAIN_CHECK_S)


def _gain_card_id(archive) -> str:
    """What a gain card shows: the gains, whether they are current, and the
    fpga_master start they were read under."""
    monitor = current_app.config.get("fpga_monitor")
    update_id = _first_scalar(archive.to_dict()["scalars"].get("update_id"))
    return (f"{update_id}|{'old' if archive.error else 'current'}"
            f"|{monitor.frame0_ns if monitor is not None else None}")


@bp.route("/service/fpga/gain.h5")
@login_required
def fpga_gain_file():
    """The gain archive itself, proxied so the browser needs no route to fpga_master."""
    archive = _component("gain_archive")
    if archive is None:
        abort(404)
    raw = archive.file_bytes()
    if raw is None:
        flash(f"Gain file unavailable: {archive.error or 'unknown error'}",
              "error")
        return redirect(url_for("web.fpga_page"))
    resp = Response(raw, mimetype="application/x-hdf5")
    resp.headers["Content-Disposition"] = \
        'attachment; filename="current_gain.h5"'
    resp.headers["Cache-Control"] = "no-store"
    return resp


@bp.route("/service/fpga/plot")
@login_required
def fpga_gain_plot_page():
    """Full-viewport plot of one gain dataset.

    The same ``plot.html`` the node buffers use — only the source
    attributes on the container differ, which is the whole point of the
    plot panel taking a source rather than a node and a buffer.
    """
    archive = _component("gain_archive")
    if archive is None:
        abort(404)
    dataset = request.args.get("dataset", "")
    if not _GAIN_DATASET_RE.fullmatch(dataset):
        flash("Invalid dataset name", "error")
        return redirect(url_for("web.fpga_page"))
    return render_template("plot.html", title=dataset, subtitle="F-engine gains",
                           source_url=request.script_root + "/api/fpga/gain-data?dataset="
                                      + quote(dataset, safe=""),
                           source_id="fpga-gain|" + dataset,
                           back_url=url_for("web.fpga_page"),
                           back_label="fpga",
                           poll_ms=GAIN_POLL_MS, fetch_bytes=GAIN_FETCH_BYTES)


def _gain_context() -> dict:
    """What the FPGA page shows about the gain archive.

    Fetching is on demand and cached, so rendering the page is what
    pulls the file the first time.  A failure degrades to a note: the
    gains are an extra on this page, never the reason it loads.
    """
    archive = _component("gain_archive")
    if archive is None:
        return {"configured": False, "datasets": [], "attrs": {},
                "index_map": {}, "error": None}
    archive.refresh()          # to_dict reports the cache; this fills it
    info = archive.to_dict()
    update_time = _first_scalar(info["scalars"].get("index_map/update_time"))
    info["update_id"] = _first_scalar(info["scalars"].get("update_id"))
    info["update_fmt"] = (fmt_utc(update_time)
                          if isinstance(update_time, (int, float)) else None)
    info["fetched_fmt"] = fmt_utc(info["fetched_at"]) if info["fetched_at"] else None
    return info


def _first_scalar(value):
    """h5py hands back one-element lists for scalar datasets."""
    if isinstance(value, list):
        return value[0] if value else None
    return value


@bp.route("/partials/dashboard-table")
@login_required
def partial_dashboard_table():
    return render_template("_dashboard_table.html", **_dashboard_context())


def _updatable_context() -> dict:
    """The X-engine page's updatable panel: a row per endpoint
    (``updatable.fleet_rows``) and the jobs that push some of them."""
    owners = {endpoint: name for name, job in _JOBS.items()
              for endpoint in ([job["pushes"]] if isinstance(job.get("pushes"), str)
                               else job.get("pushes", ()))}
    return {"rows": fleet_rows(list(_registry().nodes.values()), owners), "jobs": _JOBS}


@bp.route("/partials/updatable")
@login_required
def partial_updatable():
    return render_template("_updatable_table.html", **_updatable_context())


bp.add_app_template_filter(human_bytes, "filesize")
bp.add_app_template_filter(utc_minute, "utc_minute")


@bp.route("/files")
@login_required
def files_page():
    """What kotekan has written to the data roots.

    The scan itself is a *lazily loaded partial*, for the same reason
    the FPGA gain card is: walking an NFS mount takes a few hundred ms,
    and the page has nothing to wait for it for.
    """
    scan = current_app.config.get("datafile_scan")
    # The waterfall renderer lives on this page (see _service_registry),
    # so the title carries the joint DATA tag and the page ends with the
    # renderer's status, state file and journal.
    # The acquisition notes job is folded in the same way, as a second
    # section with its own status block.
    registry = _service_registry()
    return render_template(
        "files.html",
        configured=bool(scan is not None and scan.configured),
        roots=[str(r) for r in (scan.roots if scan is not None else [])],
        data=scan.to_dict() if scan is not None else None,
        name="waterfall", nlines=_journal_lines_arg(),
        notes=_service_page_context("acqnotes", registry["acqnotes"]),
        **_service_page_context("waterfall", registry["waterfall"]),
    )


@bp.route("/partials/files")
@login_required
def partial_files():
    """The scan table.  ``?refresh=1`` bypasses the cache."""
    scan = _component("datafile_scan")
    if scan is None:
        result = {"configured": False, "roots": [], "baseband": None}
    else:
        result = scan.get(force=request.args.get("refresh") == "1")

    store = _component("waterfall_store")
    rendered = (rendered_index(store, force=request.args.get("refresh") == "1")
                if store is not None else {})
    # The root the archive mirrors, and the baseband dumps, are joined
    # with the archive's latest listing (polled, never asked from here):
    # a row per directory on either side.
    monitor = _component("archive_monitor")
    views = []
    for i, root in enumerate(result.get("roots") or []):
        archived = monitor is not None and monitor.covers(root["path"])
        rows, summary = (join_root(root, monitor.dirs, ARCHIVE_ACQ_RE) if archived
                         else (root.get("dirs") or [], None))
        views.append({"idx": i, "root": root, "rows": rows, "archived": archived,
                      "summary": summary})
    baseband = result.get("baseband")
    baseband_view = None
    if baseband is not None:
        rows, summary = (join_root(baseband, monitor.dirs, MERGED_NAME_RE) if monitor is not None
                         else (baseband.get("dirs") or [], None))
        baseband_view = {"root": baseband, "rows": rows, "archived": monitor is not None,
                         "summary": summary}
    # The triggered dumps are lines, not tables (/triggers has each event):
    # the assembled files, which the archive gets, and the raw dumps.
    dumps = result.get("baseband_dumps")
    dumps_view = ({"root": dumps,
                   **dumps_item(dumps, monitor.dirs if monitor is not None else None)}
                  if dumps is not None else None)
    raw_dumps = [(what, result[key]) for what, key in (("raw", "baseband_raw"),
                                                       ("beam", "baseband_beams"))
                 if result.get(key) is not None]
    # The calibrated nights are one line, not a table: the gains of every
    # night as one item.
    calibration = result.get("calibration")
    gains_view = None
    if calibration is not None:
        gains_view = {"root": calibration, "archived": monitor is not None,
                      **gains_item(calibration, monitor.dirs if monitor is not None else None)}
    return render_template("_files_table.html", scan=result, rendered=rendered, views=views,
                           baseband=baseband_view, dumps=dumps_view, raw_dumps=raw_dumps,
                           gains=gains_view,
                           archive=monitor.to_dict() if monitor is not None else None,
                           transfer=_transfer_status(), now_ts=time.time())


#: How long a notes read may block on NFS before the popover says so.
NOTES_TIMEOUT_S = 5.0


def _scan_root(root_idx: int) -> dict:
    """The cached scan's row for root *root_idx*, else a 404.  The index
    into the configured roots is the allowlist: the caller's string never
    becomes a path."""
    scan = _component("datafile_scan")
    if scan is None:
        abort(404)
    roots = scan.get().get("roots") or []
    if not 0 <= root_idx < len(roots):
        abort(404)
    return roots[root_idx]


@bp.route("/files/notes/<int:root_idx>/<acq>")
@login_required
def files_notes(root_idx, acq):
    """One acquisition's README.md, rendered for the table's info popover.

    The root is an index into the configured roots and the acquisition
    must be a directory the scan itself listed with notes: the caller's
    string never becomes a path.  The read runs in the threadpool with a
    timeout, like every other NFS access from the web process.
    """
    row = next((d for d in _scan_root(root_idx)["dirs"]
                if d["name"] == acq and d.get("notes")), None)
    if row is None:
        abort(404)
    try:
        text = run_blocking(read_notes, row["path"], timeout=NOTES_TIMEOUT_S)
    except OSError as exc:
        return render_template("_files_notes.html", error=str(exc))
    return render_template("_files_notes.html", html=notes_html(text))


@bp.route("/files/timeline/<int:root_idx>")
@login_required
def files_timeline(root_idx):
    """A root's ``timeline.yaml`` (the acquisition history that
    the acqnotes job renders the READMEs from), as a table for the root
    header's popover.  Same allowlist and threadpool read as the notes:
    an index into the configured roots whose cached scan saw the file."""
    root = _scan_root(root_idx)
    if not root.get("timeline"):
        abort(404)
    try:
        text = run_blocking(read_notes, root["path"], TIMELINE_NAME, timeout=NOTES_TIMEOUT_S)
        rows = timeline_rows(text)
    except (OSError, ValueError) as exc:
        return render_template("_files_timeline.html", error=str(exc))
    return render_template("_files_timeline.html", rows=rows, path=root["path"])


#: How long a dump's directory read may block on NFS before the popover says so.
BASEBAND_TIMEOUT_S = 10.0


@bp.route("/files/baseband/<name>")
@login_required
def files_baseband(name):
    """One merged baseband dump's facts, for the table's info popover:
    the stamped lines of its merge log and what its first part file
    says (through the h5read subprocess, read once per file).

    The name must be a directory the cached scan listed under the
    baseband root: the caller's string never becomes a path.  The
    directory read runs in the threadpool with a timeout; the subprocess
    is cooperative on its own.
    """
    scan = _component("datafile_scan")
    baseband = scan.get().get("baseband") if scan is not None else None
    row = next((d for d in (baseband or {}).get("dirs") or [] if d["name"] == name), None)
    if row is None:
        abort(404)
    try:
        info = run_blocking(read_baseband_dir, row["path"], timeout=BASEBAND_TIMEOUT_S)
        facts = baseband_facts(info["first"], row["files"])
    except (OSError, RuntimeError, ValueError, LookupError, TypeError) as exc:
        return render_template("_files_baseband.html", name=name, error=str(exc))
    return render_template("_files_baseband.html", name=name, row=row, log=info["log"], facts=facts)


@bp.route("/files/<root>/<acq>/triangle")
@login_required
def waterfall_triangle(root, acq):
    """The upper-triangle contact sheet for one acquisition."""
    store = _component("waterfall_store")
    if store is None:
        abort(404)
    index = store.index(root, acq)
    if index is None:
        abort(404)
    grid = wf_triangle(index, parse_elements(request.args.get("elements")))
    # a selected acquisition reads as strips; the whole triangle as a triangle
    layout = request.args.get("layout")
    strips = None if layout == "triangle" else wf_strips(index)
    if layout == "strips" and strips is None:
        strips = wf_strips({**index, "n_elements": 0}) or None
    sheet = wf_sheet_context(store, root, acq,
                             node_versions={n.name: n.version for n in _registry().nodes.values()},
                             tz=(current_app.config.get("waterfall_cfg") or {}).get("timezone"))
    if sheet is not None and layout != "strips":
        # the sheet's grids and triangle stand for the strips
        strips = None
    return render_template(
        "waterfall_triangle.html",
        root=root, acq=acq, index=index, grid=grid, strips=strips, sheet=sheet, layout=layout,
        overview=overview_of(index) is not None,
        n_files=len(index.get("files") or []),
        elements_arg=request.args.get("elements") or "",
    )


@bp.route("/files/<root>/<acq>/matrix")
@login_required
def waterfall_matrix(root, acq):
    """The element x element coherence matrix, one frame per source file
    (``waterfalls.matrix_context``)."""
    store = _component("waterfall_store")
    if store is None:
        abort(404)
    context = wf_matrix_context(store, root, acq, request.args.get("band"), request.args.get("row"),
                                tz=(current_app.config.get("waterfall_cfg") or {}).get("timezone"))
    if context is None:
        abort(404)
    return render_template("waterfall_matrix.html", **context)


def _png_response(png: bytes | None) -> Response:
    if png is None:
        abort(404)
    resp = Response(png, mimetype="image/png")
    resp.cache_control.max_age = 30
    return resp


@bp.route("/waterfall/<root>/<acq>/matrix/<band>/<row>.png")
@login_required
def waterfall_matrix_image(root, acq, band, row):
    """One frame of the matrix, rendered from ``matrix.dat`` on request.
    Band and row are parsed as integers after the login check and
    bounded by the index's record; the cube is read off the hub and
    encoded with the stdlib."""
    store = _component("waterfall_store")
    if store is None:
        abort(404)
    return _png_response(wf_matrix_image(store, root, acq, band, row))


@bp.route("/waterfall/<root>/<acq>/coarse/<name>")
@login_required
def waterfall_coarse_image(root, acq, name):
    """Any product of the file as a coarse waterfall, rendered from
    ``coarse.dat`` on request.  The name is matched like an image name
    and resolved to a product through the index's recorded order."""
    store = _component("waterfall_store")
    if store is None:
        abort(404)
    return _png_response(wf_coarse_image(store, root, acq, name))


@bp.route("/waterfall/<root>/<acq>/coarse-view/<name>")
@login_required
def waterfall_coarse_view(root, acq, name):
    """A coarse waterfall with its axes (``waterfalls.coarse_view_context``)."""
    store = _component("waterfall_store")
    if store is None:
        abort(404)
    context = wf_coarse_view_context(store, root, acq, name,
                                     tz=(current_app.config.get("waterfall_cfg") or {}).get("timezone"))
    if context is None:
        abort(404)
    context["mask_cols"] = wf_mask_columns(store, root, acq, "coarse", context["a"],
                                           context["b"], context["rows"])
    return render_template("waterfall_view.html", **context)


@bp.route("/waterfall/<root>/<acq>/<shard>/<name>")
@login_required
def waterfall_image(root, acq, shard, name):
    """One rendered image.

    Every path component is matched against the pattern the writer uses
    before it is joined — the caller's string never reaches the
    filesystem unchecked.  A short max-age keeps a 500-cell contact
    sheet from revalidating every thumbnail on each reload, while
    staying far below the ~3 min cadence at which an image can grow.

    The file is opened, stat-ed and streamed off the gevent hub: a
    contact sheet is one request per cell (528 today, 5050 at 100
    elements) and a full-resolution image can be a hundred megabytes, so
    neither the NFS open nor the reads may block the sync loop, and the
    response may not be buffered.
    """
    store = _component("waterfall_store")
    if store is None:
        abort(404)
    resolved = store.image_file(root, acq, shard, name)
    if resolved is None:
        abort(404)
    directory, filename = resolved
    opened = open_stream(directory / filename)
    if opened is None:
        abort(404)
    size, mtime, chunks = opened
    resp = Response(chunks, mimetype="image/png")
    resp.headers["Content-Length"] = str(size)
    resp.last_modified = mtime
    resp.cache_control.max_age = 30
    return resp


@bp.route("/waterfall/<root>/<acq>/view/<name>")
@login_required
def waterfall_view(root, acq, name):
    """One full-resolution image with its axes drawn around it
    (``waterfalls.view_context``)."""
    store = _component("waterfall_store")
    if store is None:
        abort(404)
    context = wf_view_context(store, root, acq, name,
                              tz=(current_app.config.get("waterfall_cfg") or {}).get("timezone"))
    if context is None:
        abort(404)
    context["mask_cols"] = wf_mask_columns(store, root, acq, context["kind"], context["a"],
                                           context["b"], context["rows"])
    return render_template("waterfall_view.html", **context)


#: The jobs the menu and the front page's cards show; ``label`` is the
#: badge text.  ``unit`` is the service unit
#: unless ``<name>_cfg.service_unit`` says otherwise; the timer is the
#: same name with ``.timer``.  ``state``, ``run`` and ``manual`` name the
#: files read back from ``<state_dir>/<name>/``, the layout systemd's
#: ``StateDirectory=choco/<name>`` gives the jobs: conventions, not
#: settings.  ``mtime_label`` says what the state file's mtime means on
#: the page; only a job that rewrites its state file on every successful
#: run gets a ``stale_after_s``.  ``page`` is where a folded job is
#: shown (see ``_service_registry``); ``description`` heads the job's
#: page.  ``pushes`` is the kotekan updatable
#: endpoint the job sets (a tuple when it sets several), as its own config
#: names it (``endpoint`` in eop.yaml, ``choco.endpoint`` in bffs.yaml and
#: calibration.yaml, the two ``*_endpoint`` keys of tracking.yaml); the
#: X-engine page credits the job with that row.
_JOBS: dict[str, dict] = {
    # EOP rewrites its state file on every successful (daily) run, so
    # the mtime doubles as "last successful run" and goes stale.
    "eop": {
        "label": "Earth orientation", "unit": "choco-eop-broadcast.service",
        "state": STATE_NAME, "stale_after_s": EOP_STALE_AFTER_S, "mtime_label": "last run",
        "pushes": "earth_rotation_data",
        "description": "Earth-orientation-parameter broadcast — merges IERS data and "
                       "pushes the EOP table to kotekan daily.",
    },
    # bffs rewrites its state file only when the bad-feed list changes,
    # so no staleness threshold: the mtime is "last change".  It also
    # rewrites a run file on *every* run -- what each source measured,
    # what it abstained from and why the exit status was what it was --
    # and its ``manual`` source reads the override file the element grid
    # toggles flags in (``bffs.control: false`` makes the grid
    # read-only, the switch the PDB page has).
    "bffs": {
        "label": "Bad feeds", "unit": "choco-bffs-flag.service",
        "state": STATE_NAME, "run": RUN_NAME, "manual": MANUAL_OVERRIDES_NAME,
        "mtime_label": "last change", "pushes": "updatable_config/bad_inputs",
        "description": "Feed flagging — combines per-feed health sources and pushes the "
                       "bad-input list to kotekan on change.",
    },
    # calibration rewrites its state file once per night of gains; a
    # night without them (a restart in the window, no data) is silent by
    # design, so an old mtime is informational, not a health downgrade.
    "calibration": {
        "label": "Gain calibration", "unit": "choco-calibration.service",
        "state": STATE_NAME, "run": RUN_NAME, "mtime_label": "last calibration",
        "pushes": "updatable_config/gains",
        "description": "Nightly gain calibration — relays to kotekan the gains the "
                       "pipeline on the calibration host solves from each calibrator transit.",
    },
    # waterfall rewrites its state file on every run, but a run with
    # nothing to render is the normal case between acquisitions, so the
    # mtime is "last run" and never a health downgrade.  The renderer
    # reads the mounts the DATA badge probes, so the two share one badge
    # and one page: /files shows the mounts' scan with the renderer's
    # status below it.
    "waterfall": {
        "label": "Waterfalls", "unit": "choco-waterfall.service",
        "state": STATE_NAME, "mtime_label": "last run", "page": "/files",
    },
    # pointing rewrites its state file (the latest table) only when the
    # table changes, so the mtime is "last change"; what it publishes is
    # vars.yaml in the config library.  run.json says what the last fetch
    # found and whether it changed anything.
    "pointing": {
        "label": "Dish pointing", "unit": "choco-pointing.service",
        "state": STATE_NAME, "run": RUN_NAME, "mtime_label": "last change",
        "description": "Dish pointing — reads the site's antenna angle table and "
                       "writes the array's co-elevation to the config library's "
                       "vars.yaml, pausing the nodes it re-renders.",
    },
    # mapmaker rewrites its state file on every run; a run with nothing
    # new to fold in is the normal case between files, so the mtime is
    # "last run" and never a health downgrade.
    "mapmaker": {
        "label": "Sky maps", "unit": "choco-mapmaker.service",
        "state": STATE_NAME, "mtime_label": "last run",
        "description": Markup(
            "Drift-scan sky maps — folds each new N&sup2; file into a map of every pass, "
            "shown deconvolved in context on the 408 MHz sky, and a map of the last "
            "sidereal day, frequency as hue from red to violet, calibrated on the "
            'brightest source transiting the beam. <a href="{root}/files">The data it reads</a>.'),
    },
    # acqnotes rewrites its index only when it measures an acquisition,
    # so the mtime is "last measurement"; between acquisitions an hourly
    # run that finds nothing new is normal.  It writes the notes /files
    # shows, so it is folded into DATA like the waterfall.
    "acqnotes": {
        "label": "Acquisition notes", "unit": "choco-acqnotes.service",
        "state": "index.json", "run": RUN_NAME, "mtime_label": "last measurement",
        "page": "/files",
    },
    # tracking rewrites its state file when a beam goes on or off, so the
    # mtime is "last change"; run.json says every minute which target
    # each beam follows.  Its page is /beams, where its targets are kept.
    "tracking": {
        "label": "Tracking beams", "unit": "choco-tracking.service",
        "state": STATE_NAME, "run": RUN_NAME, "mtime_label": "last change",
        "page": "/beams",
        "pushes": ("updatable_config/bb_tracking_beams", "updatable_config/bb_beam_outputs",
                   "updatable_config/bb_fixed_outputs"),
    },
    # eventmap redraws its map twice a day and rewrites its state file
    # with it, so the mtime is "last map"; a state older than a day
    # means the timer has stopped.  Its page is /incoherent, under the
    # search it draws.
    "eventmap": {
        "label": "Event map", "unit": "choco-eventmap.service",
        "state": STATE_NAME, "run": RUN_NAME, "stale_after_s": 86400,
        "mtime_label": "last map", "page": "/incoherent",
    },
    # dumpplot rewrites its state file on every run (every 5 min), so the
    # mtime is "last run"; a dump is plotted once, and a run with no dump
    # ready is the normal case.  Its page is /triggers, beside the triggers.
    "dumpplot": {
        "label": "Dump plots", "unit": "choco-dumpplot.service",
        "state": STATE_NAME, "run": RUN_NAME, "stale_after_s": 3600,
        "mtime_label": "last run", "page": "/triggers",
    },
    # dumpfile rewrites its state file on every run (every 5 min), like
    # dumpplot, and a run with no dump to assemble is the normal case.
    "dumpfile": {
        "label": "Dump files", "unit": "choco-dumpfile.service",
        "state": STATE_NAME, "run": RUN_NAME, "stale_after_s": 3600,
        "mtime_label": "last run", "page": "/triggers",
    },
    # orbits rewrites its state file on every run that asks a source,
    # failed or not, and its timer asks one every day: an older state
    # means the timer has stopped.  run.json names a source that failed.
    "orbits": {
        "label": "Satellite orbits", "unit": "choco-orbits.service",
        "state": STATE_NAME, "run": RUN_NAME, "stale_after_s": 25 * 3600,
        "mtime_label": "last fetch",
        "description": "Satellite orbits — fetches the current orbit elements of every "
                       "catalogued object once a day and keeps each fetch in "
                       "the orbit archive.",
    },
}


def _service_registry() -> dict[str, dict]:
    """Everything the menu and the /service/<name> pages know:
    choco itself, then ``_JOBS`` with their files placed under the state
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
    for name, job in _JOBS.items():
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


def _journal_lines_arg() -> int:
    """How many journal lines a page asked for (``?lines=``), 10 to 1000."""
    try:
        nlines = int(request.args.get("lines", 100))
    except (TypeError, ValueError):
        nlines = 100
    return max(10, min(nlines, 1000))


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


def _choco_detail(state, run, svc) -> dict:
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


#: Each service's summariser (``jobdetail.JOB_DETAILS`` plus choco's own).
_SERVICE_DETAILS = {"choco": _choco_detail, **JOB_DETAILS}


def _service_detail(name: str, svc: dict) -> dict | None:
    """Per-service extras for the /service/<name> page.

    Jobs are summarized from their JSON state file (missing or invalid
    state -> None, and the page shows only the common facts); choco is
    summarized from the live registry.  A state file with unexpected
    contents must degrade to "no summary", never break the page.
    """
    summarize = _SERVICE_DETAILS.get(name)
    if summarize is None:
        return None
    try:
        return summarize(read_state_json(svc["state_file"]), read_state_json(svc["run_file"]), svc)
    except (TypeError, ValueError, KeyError, AttributeError,
            IndexError) as e:
        logger.warning(f"service detail for {name}: "
                       f"unusable state file contents: {e}")
        return None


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


@bp.route("/fpga")
@login_required
def fpga_page():
    """The F-engine's controller: fpga_master's state and boards, the
    digital gains and the start/stop controls."""
    monitor = current_app.config.get("fpga_monitor")
    if monitor is None:
        abort(404)
    return render_template("fpga.html", **_fpga_context(monitor))


@bp.route("/power/analog")
@login_required
def power_analog_page():
    """The analog chain's power: the PDB channels as a grid with their
    controls, the dish supply, and the channel map with its cross-check
    against kotekan (rendered once per load: it renders a kotekan config,
    far too much for a poll, and wiring does not change while you watch)."""
    if current_app.config.get("pdb_monitor") is None:
        abort(404)
    context = _pdb_context()
    return render_template("power_analog.html", **context, **_power_devices(),
                           check=_pdb_cross_check(context["pdb_map"]))


@bp.route("/power/rack")
@login_required
def power_rack_page():
    """The rack PDU: its outlets and the inlet, from Prometheus."""
    return render_template("power_rack.html", rack=_rack_badge(), **_power_devices())


@bp.route("/partials/service-fpga")
@login_required
def partial_service_fpga():
    """Live status block for the FPGA page.

    The page polls this every 10s; poll_if_stale tightens the monitor's
    effective cadence only while someone is actually watching.
    """
    monitor = current_app.config.get("fpga_monitor")
    if monitor is None:
        abort(404)
    monitor.poll_if_stale(5)
    fengine = current_app.config.get("fengine_monitor")
    if fengine is not None:
        fengine.poll_if_stale(5)
    return render_template("_service_fpga_status.html", **_fpga_context(monitor))


@bp.route("/partials/fpga-boards")
@login_required
def partial_fpga_boards():
    """The FPGA page's board table (5 s htmx poll), at the foot of the
    page.  It reads the monitor as the status block's poll left it: two
    polls a viewer would double the load on fpga_master."""
    monitor = current_app.config.get("fpga_monitor")
    if monitor is None:
        abort(404)
    return render_template("_fpga_boards.html", **_fpga_context(monitor))


def _fpga_context(monitor) -> dict:
    """What the FPGA page and its status poll render from the monitor."""
    fpga = monitor.to_dict()
    fengine = current_app.config.get("fengine_monitor")
    fengine = fengine.to_dict() if fengine is not None and fengine.configured else None
    fpga_cfg = current_app.config.get("fpga_cfg") or {}
    fengine_cfg = current_app.config.get("fengine_cfg") or {}
    return {"fpga": fpga, "frame0_fmt": fmt_utc((fpga["frame0_ns"] or 0) / 1e9),
            "fengine": fengine, "start_blocked": _fpga_start_blocked(fengine),
            "busy_why": _fengine_busy(fengine),
            "board_rows": _fpga_board_rows(fpga, fengine),
            "gain": _gain_run_context(fengine),
            "control": bool(fpga_cfg.get("control", True)),
            "psu_control": bool(fengine_cfg.get("control", True)),
            "actions": monitor.actions, "now_ts": time.time()}


def _gain_run_context(fengine: dict | None) -> dict | None:
    """What the gain run's section draws: the session's steps, whether
    choco's chain is running, and which of the buttons apply now."""
    if fengine is None:
        return None
    session = fengine.get("session")
    run = fengine.get("gain_run") or {}
    live = gain_session_live(session)
    chain = bool(run.get("active"))
    busy = chain or bool(live and session.get("operation"))
    applied = live and session.get("state") == "applied"
    problems = (session or {}).get("problems") or []
    # The plots change with each step: the history's length names a version.
    version = len((session or {}).get("history") or [])
    busy = busy or bool(fengine.get("progress"))
    return {"session": session, "live": live, "busy": busy, "run": run,
            "steps": gain_steps(session) if session else [],
            "can_run": not busy and not applied, "can_decide": applied and not busy,
            "problems": problems, "version": version}


def _fengine_busy(fengine: dict | None, session: bool = True) -> str | None:
    """Why the supply's and fpga_master's controls may not be used now,
    or None: one action at a time, so that what the page follows is the
    only thing changing the crate, and none while a gain session holds
    the boards.  The gain run's own buttons pass ``session=False``."""
    if fengine is None:
        return None
    progress = fengine.get("progress")
    if progress:
        return f"{progress['label'].lower()} is in progress"
    if (fengine.get("gain_run") or {}).get("active"):
        return "a gain run is in progress"
    if session and gain_session_live(fengine.get("session")):
        return "a gain session is open"
    return None


def _fpga_board_rows(fpga: dict, fengine: dict | None) -> list[dict]:
    """The board table's rows by crate slot: what fpga_master reports for
    a slot (its index is the crate slot less one) beside what the F-engine
    service hears of the board on the network.  Either may be absent: the
    service hears a booted board whether or not fpga_master runs."""
    heard = ((fengine or {}).get("boards") or {}).get("by_slot") or {}
    hw_map = {int(slot) + 1: serials for slot, serials in (fpga.get("hw_map") or {}).items()}
    facts = {int(slot) + 1: b for slot, b in (fpga.get("boards") or {}).items()}
    return [{"slot": slot, "serials": hw_map.get(slot) or [], "in_map": slot in hw_map,
             "b": facts.get(slot) or {}, "heard": heard.get(slot)}
            for slot in sorted(set(hw_map) | set(heard))]


def _fpga_start_blocked(fengine: dict | None) -> str | None:
    """Why fpga_master may not be started now, or None.  Through the
    F-engine service a start needs the crate supply's output on: without
    it fpga_master finds no boards, and the service's watchdog would then
    restart it and power-cycle the crate."""
    if fengine is None:
        return None
    psu = fengine.get("psu")
    if psu is None:
        return "the crate supply's state is not known"
    if not psu["output_on"]:
        return "the crate supply's output is off"
    return None


def _pdb_layout(present: set[int]) -> list[dict]:
    """The physical frame, as rows of board slots for the grid.

    Sixteen boards sit in two rows of eight.  The top row holds boards
    15 down to 8 and is mounted the other way up, so it reads chip B
    then A left to right with channel 0 at the top; the bottom row holds
    boards 0 to 7, chip A then B, channel 7 at the top.  A row is drawn
    only if one of its boards reported in, and a slot whose board did
    not is drawn empty so the columns stay where the hardware is.
    Boards above 15 (no such frame today) go in extra rows of eight in
    the bottom row's orientation rather than being dropped.
    """
    rows = []
    top = list(range(15, 7, -1))
    bottom = list(range(0, 8))
    if any(b in present for b in top):
        rows.append({"boards": top, "chips": ["B", "A"],
                     "channels": list(range(8))})
    if any(b in present for b in bottom):
        rows.append({"boards": bottom, "chips": ["A", "B"],
                     "channels": list(range(7, -1, -1))})
    extra = sorted(b for b in present if b > 15)
    for i in range(0, len(extra), 8):
        rows.append({"boards": extra[i:i + 8], "chips": ["A", "B"],
                     "channels": list(range(7, -1, -1))})
    return rows


def _pdb_buses(monitor) -> list[dict]:
    """Per-bus grid data: boards, their chips, the frame layout and counts.

    The monitor stores one flat row per chip in daisy-chain order; the
    grid wants them by board and chip (``by_board[board][chip]``) laid
    out as the frame is mounted (``layout``, see ``_pdb_layout``), and
    the bus header wants the counts.  Shaped here rather than in Jinja
    so the template stays a table and not arithmetic.
    """
    buses = []
    for bus, rows in sorted(monitor.channels.items()):
        boards: list[dict] = []
        by_board: dict[int, dict[str, dict]] = {}
        for row in rows:
            if not boards or boards[-1]["board"] != row["board"]:
                boards.append({"board": row["board"], "chips": []})
            boards[-1]["chips"].append(row)
            by_board.setdefault(row["board"], {})[row["chip"]] = row
        buses.append({
            "bus": bus,
            "boards": boards,
            "by_board": by_board,
            "layout": _pdb_layout(set(by_board)),
            # /status knows the configured board count; fall back to
            # what actually came back on the wire.
            "n_boards": monitor.boards.get(bus, len(boards)),
            "n_channels": sum(len(r["channels"]) for r in rows),
            "n_on": sum(1 for r in rows for c in r["channels"] if c),
        })
    return buses


#: The PDB page's two grids: the channels as they come through the
#: bulkhead into the computing chamber (boards, chips, channels; see
#: _pdb_layout) and as the dishes stand in the field (rows A..H of eight
#: dishes, X and Y per dish, the RFI antennas a row of their own; see
#: pdbmap.dish_layout).  Chosen with ?layout=, carried on the poll and
#: on every control post by hx-vals on #pdb-status.
PDB_LAYOUTS = ("bulkhead", "dish")


def _pdb_layout_name() -> str:
    """The requested grid layout, defaulting to bulkhead for anything
    not in PDB_LAYOUTS -- the name only picks a template branch."""
    name = request.values.get("layout", "")
    return name if name in PDB_LAYOUTS else PDB_LAYOUTS[0]


def _pdb_dish_grid(pdb_map, buses: list[dict]) -> dict:
    """The field layout (pdbmap.dish_layout) joined with the live states.

    Each pol becomes ``{"pol", "label", "bus", "board", "chip",
    "channel", "on"}`` with ``on`` None when the controller did not
    report that board; each row gets per-pol counts for its power
    buttons.
    """
    by_bus = {b["bus"]: b["by_board"] for b in buses}

    def state(entry):
        chips = by_bus.get(entry.bus, {}).get(entry.board)
        row = chips.get(entry.chip) if chips else None
        return row["channels"][entry.channel] if row else None

    layout = dish_layout(pdb_map)
    rows = []
    n_total = n_on = 0
    for r in layout["rows"]:
        counts = {}
        cells = []
        for cell in r["cells"]:
            if cell is None:
                cells.append(None)
                continue
            pols = []
            for pol, entry in cell["pols"].items():
                if entry is None:
                    pols.append({"pol": pol, "label": None, "on": None})
                    continue
                on = state(entry)
                pols.append({"pol": pol, "label": entry.dish_input,
                             "bus": entry.bus, "board": entry.board,
                             "chip": entry.chip, "channel": entry.channel,
                             "on": on})
                c = counts.setdefault(pol, {"n": 0, "n_on": 0})
                c["n"] += 1
                n_total += 1
                if on:
                    c["n_on"] += 1
                    n_on += 1
            cells.append({"name": cell["name"], "pols": pols})
        rows.append({"name": r["name"], "cells": cells, "counts": counts})
    return {"cols": layout["cols"], "rows": rows,
            "n_channels": n_total, "n_on": n_on}


def _pdb_context() -> dict:
    """Template variables shared by the PDB page, poll, and control replies.

    The grid, its labels, and the bulk controls all render from the same
    dict, so a control reply can hand back exactly what the poll would.
    """
    monitor = current_app.config["pdb_monitor"]
    pdb_cfg = current_app.config.get("pdb_cfg") or {}
    # .get() re-reads the CSV if its mtime changed, so edits show up on
    # the next render without a restart.
    pdb_map = current_app.config["pdb_map"].get()
    buses = _pdb_buses(monitor)
    layout = _pdb_layout_name()
    return {
        "pdb": monitor.to_dict(),
        "buses": buses,
        "pdb_map": pdb_map,
        "layout": layout,
        "dish_grid": _pdb_dish_grid(pdb_map, buses) if layout == "dish" else None,
        "control": bool(pdb_cfg.get("control", True)),
        "now_ts": time.time(),
    }


def _power_devices() -> dict:
    """The power pages' supplies, as the instrument monitor last read them:
    the dish supply through its exporter (``psu``, the analog page;
    ``power_source`` False without one configured) and the PDU's outlets
    over SNMP (``devices``, the rack page; ``pdu_source`` False without a
    PDU)."""
    monitor = current_app.config.get("instrument_monitor")
    if monitor is None:
        return {"power_source": False, "pdu_source": False, "psu": None, "devices": {}}
    return {"power_source": monitor.supply is not None, "pdu_source": monitor.pdu is not None,
            "psu": monitor.psu if monitor.supply is not None else None, "devices": monitor.devices}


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


def _pdb_cross_check(pdb_map: PdbMap) -> dict:
    """Check the master map against a kotekan group's dish_inputs table.

    kotekan's table is the naming authority (it is what the bad-input
    mask is indexed against), so anything the map and it disagree on is
    a wiring-table bug worth showing.  Every way this can come up empty
    — no groups, an unreadable config, no dish_inputs — degrades to a
    printed reason, never a 500.
    """
    cfg = current_app.config.get("pdb_cfg") or {}
    registry = _registry()
    group = cfg.get("kotekan_group")
    if not group:
        # Single-group sites are the norm; take the first group rather
        # than making the check opt-in.
        group = next((n.group for n in registry.nodes.values()), None)
    result = {"available": False, "group": group, "reason": None}
    if not group:
        result["reason"] = "no node groups in nodes.yaml"
        return result
    sample = next((n for n in registry.nodes.values() if n.group == group),
                  None)
    if sample is None:
        result["reason"] = f"group '{group}' is not in nodes.yaml"
        return result
    try:
        desired = sample.desired_config
    except Exception as e:                      # noqa: BLE001 — never 500
        logger.exception("pdb cross-check: %s config failed to render", group)
        result["reason"] = f"{group} config failed to render: " \
                           f"{type(e).__name__}: {e}"
        return result
    if desired is None:
        result["reason"] = sample.config_problem
        return result
    try:
        labels = kotekan_dish_labels(desired)
    except ValueError as e:
        # A pre-2026-08 per-element table: its element ordering was
        # wrong, so checking against it would be checking against
        # untrustworthy data.  Reported as a migrate-this-config nudge.
        result["reason"] = str(e)
        return result
    if not labels:
        result["reason"] = f"the {group} kotekan config has no dish_inputs " \
                           f"table to check against"
        return result
    result.update(cross_check(pdb_map, labels), available=True)
    return result


# ---- the instrument page ---------------------------------------------------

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
    by_bus = {b["bus"]: b["by_board"] for b in _pdb_buses(monitor)}
    out = {}
    for e in current_app.config["pdb_map"].get().entries.values():
        chips = by_bus.get(e.bus, {}).get(e.board)
        row = chips.get(e.chip) if chips else None
        out[e.dish_input] = row["channels"][e.channel] if row else None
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
                      "tone": health_tone(pdb.health), "href": root + "/power/analog",
                      "title": f"power_db at {pdb.host}:{pdb.port}: {pdb.health}"
                               + (f" ({pdb.error})" if pdb.error else "")})
        stages["pdb"] = {"title": "Feeds", "tone": health_tone(pdb.health),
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
                      "tone": btone if fstate.get("health") in ("ok", None) else health_tone(fstate.get("health"))}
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
    stages["recv"] = {"title": "Receiver", "tone": node_tone(rx), "word": (rx or {}).get("status") or "—",
                      "href": root + "/nodes"}
    stages.update(_instrument_jobs(root))
    d = data.to_dict() if data is not None else None
    stages["files"] = {"title": "Files", "tone": health_tone(d["health"]) if d and d["configured"] else "off",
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
    tone = health_tone(monitor.health)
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
        word = job_word(h["health"], h.get("running"))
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


@bp.route("/instrument")
@login_required
def instrument_page():
    """Where the flowchart was before it became the front door."""
    return redirect(url_for("web.landing"))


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


@bp.route("/partials/power-supply")
@login_required
def partial_power_supply():
    """The analog power page's dish supply (30 s htmx poll; the instrument
    monitor reads Prometheus at most that often)."""
    return render_template("_power_supply.html", **_power_devices())


@bp.route("/partials/power-outlets")
@login_required
def partial_power_outlets():
    """The rack power page's PDU outlets (30 s htmx poll)."""
    return render_template("_power_outlets.html", **_power_devices())


@bp.route("/partials/service-pdb")
@login_required
def partial_service_pdb():
    """Live status + channel grid for the PDB page (5s htmx poll).

    poll_if_stale tightens the monitor's effective cadence only while
    someone is actually watching.  The channel map's cross-check is
    deliberately *not* here — it re-renders a kotekan config, which is
    far too much work for a 5s poll, and wiring doesn't change while
    you watch.
    """
    monitor = current_app.config.get("pdb_monitor")
    if monitor is None:
        abort(404)
    monitor.poll_if_stale(5)
    return render_template("_service_pdb_status.html", **_pdb_context())


@bp.route("/partials/service-status/<name>")
@login_required
def partial_service_status(name):
    """Live facts + state-file summary for a job page (5s htmx poll)."""
    svc = _service_registry().get(name)
    if svc is None:
        abort(404)
    return render_template("_service_status.html", name=name,
                           **_service_page_context(name, svc))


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


@bp.route("/service/fpga/<action>", methods=["POST"])
@login_required
def fpga_control(action):
    """Start or stop the FPGA master from the /fpga page.

    /start returns immediately (fpga_master initializes in the
    background, reusing its launch config); /stop blocks until the
    F-engine is down, so it runs in a greenlet and the page's status
    poll shows the transition.
    """
    if action not in ("start", "stop"):
        abort(404)
    _check_csrf()
    monitor = current_app.config.get("fpga_monitor")
    fpga_cfg = current_app.config.get("fpga_cfg") or {}
    if monitor is None or not fpga_cfg.get("control", True):
        abort(403)
    user = _audit_user()
    logger.warning(f"fpga_master {action} requested by {user}")
    # Through the F-engine service the action is followed to its end
    # state (FengineMonitor.begin), and that end is what gets recorded.
    fengine = current_app.config.get("fengine_monitor")
    via = fengine is not None and fengine.configured

    def record(ok, message):
        monitor.record_action(action, user, ok, message)

    blocked = None
    if via:
        fengine.poll_once()
        state = fengine.to_dict()
        blocked = _fengine_busy(state) or (_fpga_start_blocked(state) if action == "start" else None)
    if blocked:
        record(False, f"refused: {blocked}")
        flash(f"FPGA {action} refused: {blocked}.", "error")
        return redirect(url_for("web.fpga_page"))
    if action == "start":
        ok, message = monitor.start_master()
        record(None if via and ok else ok, message)
        if via and ok:
            fengine.begin("start", user, record)
        # fpga_master acknowledges a start before checking its state; a
        # no-op start ("already started") only surfaces afterwards in
        # the status block's "Last start result".
        flash(f"FPGA start: {message}", "success" if ok else "error")
    else:
        record(None, "requested — shutdown in progress")
        if via:
            fengine.begin("stop", user, record, returned=False)

        def _stop_and_record():
            ok, message = monitor.stop_master()
            if via:
                fengine.finish_request(ok, message)
                fengine.poll_once()
            else:
                record(ok, message)

        gevent.spawn(_stop_and_record)
        flash("FPGA stop requested — the state below follows the shutdown.",
              "success")
    return redirect(url_for("web.fpga_page"))


@bp.route("/service/fpga/psu/<action>", methods=["POST"])
@login_required
def fpga_psu_control(action):
    """Switch the crate supply through the F-engine service, from the
    /fpga page.  The service refuses off and power-cycle while
    fpga_master runs; its reason is shown.  A power cycle answers after
    the boards' boot delay, so it runs in a greenlet."""
    _check_csrf()
    fengine = current_app.config.get("fengine_monitor")
    fengine_cfg = current_app.config.get("fengine_cfg") or {}
    monitor = current_app.config.get("fpga_monitor")
    if (fengine is None or monitor is None or not fengine.configured
            or not fengine_cfg.get("control", True)):
        abort(403)
    if action not in fengine.PSU_ACTIONS:
        abort(404)
    user = _audit_user()
    name = f"supply {action}"
    logger.warning(f"crate supply {action} requested by {user}")

    def record(ok, message):
        (logger.error if ok is False else logger.info)(f"crate supply {action}: {message}")
        monitor.record_action(name, user, ok, message)

    busy = _fengine_busy(fengine.to_dict())
    if busy:
        record(False, f"refused: {busy}")
        flash(f"Crate supply {action} refused: {busy}.", "error")
    elif action == "power-cycle":
        record(None, "requested — in progress")
        fengine.begin(name, user, record, returned=False)

        def _cycle():
            ok, message = fengine.psu_action(action)
            fengine.finish_request(ok, message)
            fengine.poll_once()

        gevent.spawn(_cycle)
        flash("Crate supply power cycle requested — the progress below follows it.", "success")
    else:
        ok, message = fengine.psu_action(action)
        if ok and action in ("on", "off"):
            # Followed until the boards have booted, or the output is off.
            record(None, message)
            fengine.begin(name, user, record)
            fengine.poll_once()
        else:
            record(ok, message)
        flash(f"Crate supply {action}: {message}", "success" if ok else "error")
    return redirect(url_for("web.fpga_page"))


@bp.route("/service/fpga/gains/<action>", methods=["POST"])
@login_required
def fpga_gain_control(action):
    """The digital gain run on the /fpga page.  ``run`` takes a session
    to ``applied`` (the service stops fpga_master and programs the boards
    itself), in a greenlet the page's poll follows; ``approve``,
    ``approve-anyway`` and ``reject`` end it."""
    _check_csrf()
    if action not in ("run", "approve", "approve-anyway", "reject"):
        abort(404)
    fengine = current_app.config.get("fengine_monitor")
    monitor = current_app.config.get("fpga_monitor")
    fpga_cfg = current_app.config.get("fpga_cfg") or {}
    if (fengine is None or monitor is None or not fengine.configured
            or not fpga_cfg.get("control", True)):
        abort(403)
    user = _audit_user()
    name = f"gain {action}"
    logger.warning(f"digital gain {action} requested by {user}")
    if action == "run":
        fengine.poll_once()
        state = fengine.to_dict()
        blocked = _fengine_busy(state, session=False) or _fpga_start_blocked(state)
        if not blocked and not _gain_run_context(state)["can_run"]:
            blocked = "a gain session is busy or waits for its review"
        if blocked:
            monitor.record_action(name, user, False, f"refused: {blocked}")
            flash(f"Gain run refused: {blocked}.", "error")
            return redirect(url_for("web.fpga_page"))
        monitor.record_action(name, user, None, "requested — in progress")
        # Marked before the greenlet runs, so a second click is refused.
        fengine.gain_run = {"active": True, "ok": None, "message": "starting", "started": time.time()}

        def _run_and_record():
            ok, message = fengine.gain_chain()
            (logger.info if ok else logger.error)(f"digital gain run: {message}")
            monitor.record_action(name, user, ok, message)

        gevent.spawn(_run_and_record)
        flash("Gain run started — the steps below follow it.", "success")
    else:
        ok, message = fengine.gain_decide(action)
        (logger.info if ok else logger.error)(f"digital gain {action}: {message}")
        monitor.record_action(name, user, ok, message)
        flash(f"Gain {action}: {message}", "success" if ok else "error")
    return redirect(url_for("web.fpga_page"))


@bp.route("/service/fpga/gains/plot/<name>")
@login_required
def fpga_gain_session_plot(name):
    """One plot of the gain session under review, proxied from the
    F-engine service.  The page's link carries a version, so the browser
    may keep it."""
    fengine = current_app.config.get("fengine_monitor")
    png = fengine.gain_plot(name) if fengine is not None else None
    if png is None:
        abort(404)
    return Response(png, mimetype="image/png",
                    headers={"Cache-Control": "private, max-age=3600"})


def _pdb_control_monitor():
    """The PDB monitor, or abort 403 when control is off / absent."""
    monitor = current_app.config.get("pdb_monitor")
    pdb_cfg = current_app.config.get("pdb_cfg") or {}
    if monitor is None or not pdb_cfg.get("control", True):
        abort(403)
    return monitor


def _pdb_result(ok: bool, message: str):
    """Reply to a power write.

    From htmx (the normal path) the grid is swapped in place and the
    outcome rides along as an out-of-band notice, so the page does not
    reload and does not jump back to the top — the point of doing this
    over htmx at all.  A plain form POST (no JS) still gets the old
    flash-and-redirect, so the controls degrade rather than break.
    """
    if request.headers.get("HX-Request"):
        return render_template("_service_pdb_result.html",
                               ok=ok, message=message, **_pdb_context())
    flash(f"PDB: {message}", "success" if ok else "error")
    return redirect(url_for("web.power_analog_page"))


@bp.route("/service/pdb/set", methods=["POST"])
@login_required
def pdb_control():
    """Toggle one PDB channel from the /power/analog page."""
    _check_csrf()
    monitor = _pdb_control_monitor()
    try:
        bus = int(request.form["bus"])
        board = int(request.form["board"])
        chip = request.form["chip"]
        channel = int(request.form["channel"])
        on = request.form["state"] == "on"
    except (KeyError, ValueError):
        abort(400)
    if not valid_channel_address(board, chip, channel):
        abort(400)
    logger.warning(
        f"pdb: bus {bus} board {board} chip {chip} ch{channel} -> "
        f"{'on' if on else 'off'} requested by "
        f"{_audit_user()}")
    ok, message = monitor.set_channel(bus, board, chip, channel, on)
    return _pdb_result(ok, message)


@bp.route("/service/pdb/set-group", methods=["POST"])
@login_required
def pdb_control_group():
    """Power a whole chip, board, or SPI bus on or off.

    Same audit trail as a single channel — one warning line naming the
    scope and the operator — because this is the same write, just wider.
    """
    _check_csrf()
    monitor = _pdb_control_monitor()
    form = request.form
    try:
        bus = int(form["bus"])
        board = int(form["board"]) if form.get("board", "") != "" else None
        on = form["state"] == "on"
    except (KeyError, ValueError):
        abort(400)
    chip = form.get("chip") or None
    if chip is not None and chip not in ("A", "B"):
        abort(400)
    if board is not None and board < 0:
        abort(400)
    if chip is not None and board is None:
        abort(400)
    scope = (f"bus {bus}" + (f" board {board}" if board is not None else "")
             + (f" chip {chip}" if chip else ""))
    logger.warning(
        f"pdb: {scope} -> all {'on' if on else 'off'} requested by "
        f"{_audit_user()}")
    ok, message = monitor.set_group(bus, on, board=board, chip=chip)
    return _pdb_result(ok, message)


@bp.route("/service/pdb/set-row", methods=["POST"])
@login_required
def pdb_control_row():
    """Power one polarization of a whole row of dishes on or off.

    The form names a row of the field layout ("A".."H", "RFI") and a
    pol; both become channel addresses only through the channel map
    (``pdbmap.row_entries``), so nothing the browser sent reaches the
    controller.  Same audit line as the other bulk writes.
    """
    _check_csrf()
    monitor = _pdb_control_monitor()
    form = request.form
    row = form.get("row", "")
    pol = form.get("pol", "")
    try:
        on = form["state"] == "on"
    except KeyError:
        abort(400)
    if pol not in ("X", "Y"):
        abort(400)
    pdb_map = current_app.config["pdb_map"].get()
    entries = row_entries(dish_layout(pdb_map), row, pol)
    if entries is None:
        abort(400)
    scope = f"row {row} pol {pol}"
    if not entries:
        return _pdb_result(False, f"{scope}: no channels in the map")
    logger.warning(
        f"pdb: {scope} -> all {'on' if on else 'off'} "
        f"({len(entries)} channels) requested by "
        f"{_audit_user()}")
    ok, message = monitor.set_channels([e.address for e in entries], on, scope)
    return _pdb_result(ok, message)


# --- JSON API endpoints for queue-based updates ---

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
            _orchestrator().set_flag(nodes, "started", value)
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


# --- One-off configs: start without recording ---

_ONESHOT_SKIP_REASONS = {
    NodeStatus.DOWN: "unreachable",
    NodeStatus.STARTING: "starting",
    NodeStatus.STARTED: "running",
    NodeStatus.UNKNOWN: "unknown state",
}


def _audit_user() -> str:
    """Who to name in an audit line: the session user, else the caller's
    address (the localhost bypass has no session)."""
    return getattr(current_user, "username", None) or request.remote_addr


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


# --- JSON API endpoints for read-only status (localhost bypass) ---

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


def _status_summary() -> dict:
    """Aggregate choco health: services plus node counts.

    What /api/status answers; /metrics renders the same snapshots, and
    more, through ``choco.metrics``.
    """
    services = _services_health()
    return {
        "up": True,
        "started_at": _STARTED_AT,
        "services": {
            name: (health or {}).get("health", "unknown")
            for name, health in services.items()
        },
        "nodes": _node_counts(_registry()),
    }


@bp.route("/api/status", methods=["GET"])
@localhost_or_login_required
def api_status():
    """Simple overall health: choco itself, services, and node counts.

    The detailed per-node dump lives at /api/nodes/status.
    """
    return _status_summary()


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
        job_dirs={name: root / name for name in _JOBS},
        triggers=(dict(_trigger_log().counts)
                  if current_app.config.get("trigger_cfg") else None),
        state_unsaved=orchestrator.state_unsaved,
    )
    return Response(text, mimetype="text/plain; version=0.0.4")


def _trigger_log() -> trigger.TriggerLog:
    """The trigger record, opened on first use (the state root is only
    final once the app is configured)."""
    log = current_app.config.get("trigger_log")
    if log is None:
        log = trigger.TriggerLog(_state_root() / "server" / "baseband_triggers.jsonl")
        current_app.config["trigger_log"] = log
    return log


#: Candidates listed on the incoherent beam page.
BEAM_EVENTS = 20
#: The beam page asks for new waterfall rows this often (ms): about one
#: search pass, which is how often kotekan writes them.
BEAM_POLL_MS = 300


def _beam_cache(key: str, factory):
    """A cache of the beam page's, made on first use."""
    cache = current_app.config.get(key)
    if cache is None:
        cache = current_app.config[key] = factory()
    return cache


def _beam_candidates(stage: dict | None) -> dict:
    """The search's newest events (``beam.read_candidates``), from the
    file its block names; a note in ``error`` when there is none to read."""
    path = stage.get("candidate_file") if stage else None
    if not isinstance(path, str) or not path.startswith("/"):
        return {"events": [], "clock": None,
                "error": "no search with a candidate_file in any node's config"}
    return _beam_cache("beam_events", beam.EventsCache).get(
        path, lambda p: run_blocking(beam.read_candidates, p, BEAM_EVENTS, timeout=5))


def _beam_events_context() -> dict:
    _node, stage = beam.find_search(_registry().nodes.values())
    return {"candidates": _beam_candidates(stage),
            "hms": lambda ts: time.strftime("%H:%M:%S", time.gmtime(ts)) if ts else "?",
            "now_ts": time.time()}


@bp.route("/beam")
@bp.route("/triggering")
@login_required
def beam_redirect():
    """The page's addresses until 2026-12: Beam, then Triggering, which
    held the relayed triggers too until they got a page of their own."""
    return redirect(url_for("web.beam_page"))


@bp.route("/incoherent")
@login_required
def beam_page():
    """The incoherent beam: the newest events of its search, the live
    waterfall of the samples the search sees (``choco.beam``), and the
    eventmap job's map of every day's events."""
    node, stage = beam.find_search(_registry().nodes.values())
    buffer_name = stage.get("waterfall_buf") if stage else None
    context = _service_page_context("eventmap", _service_registry()["eventmap"])
    context.update(_beam_events_context())
    return render_template(
        "beam.html", node=node, has_waterfall=isinstance(buffer_name, str),
        axis=beam.freq_axis(stage) if stage else None, poll_ms=BEAM_POLL_MS,
        name="eventmap", nlines=_journal_lines_arg(),
        has_map=(_state_root() / "eventmap" / EVENTMAP_IMAGES["eventmap"]).is_file(),
        has_small_map=(_state_root() / "eventmap" / EVENTMAP_IMAGES["eventmap-small"]).is_file(),
        **context)


#: The eventmap job's maps in its state directory: the full one, which a
#: click on the page's small one opens.
EVENTMAP_IMAGES = {"eventmap": "eventmap.png", "eventmap-small": "eventmap-small.png"}


@bp.route("/incoherent/<name>.png")
@login_required
def eventmap_png(name):
    """One of the eventmap job's maps; 404 until it has drawn it.  The
    name is looked up in an allowlist, never joined into a path."""
    fname = EVENTMAP_IMAGES.get(name)
    if fname is None:
        abort(404)
    return _send_png(_state_root() / "eventmap" / fname)


@bp.route("/partials/incoherent/events")
@login_required
def partial_beam_events():
    """The search's event list (htmx, every 5 s)."""
    return render_template("_beam_events.html", **_beam_events_context())


@bp.route("/incoherent/waterfall")
@login_required
def beam_waterfall():
    """The waterfall's rows after row number ``after``, as raw int8,
    oldest first (``beam.rows_after``); every held row without ``after``.

    The headers give the number of the first row sent (``X-Beam-First``)
    and of the newest row held (``X-Beam-Newest``), the column count, the
    seconds per row and, when a candidate has dated the stream, the UTC
    at which the newest row ends.  A browser
    that asks again within the image's length misses no row; one that
    was away longer sees the jump in ``X-Beam-First``.

    Errors are JSON: 400 bad ``after``, 404 no search with a waterfall or
    no frame yet, 502 kotekan unreachable or its reply malformed.
    """
    after = request.args.get("after")
    if after is not None:
        if not re.fullmatch(r"\d{1,18}", after):
            return {"error": "bad after"}, 400
        after = int(after)
    node, stage = beam.find_search(_registry().nodes.values())
    buffer_name = stage.get("waterfall_buf") if stage else None
    if not isinstance(buffer_name, str) or not _BUFFER_NAME_RE.fullmatch(buffer_name):
        return {"error": "no IncoherentBeamSearch with a waterfall_buf in any node's config"}, 404
    got = _beam_cache("beam_frames", beam.FrameCache).get(node, buffer_name)
    if "error" in got:
        return {"error": got["error"]}, got["status"]
    image = got["image"]
    first, data = beam.rows_after(image, after)
    resp = Response(data, mimetype="application/octet-stream")
    resp.headers["X-Beam-First"] = str(first)
    resp.headers["X-Beam-Newest"] = str(image["first"] + image["rows"] - 1)
    resp.headers["X-Beam-Columns"] = str(image["columns"])
    resp.headers["X-Beam-Row-Seconds"] = repr(image["step"] * beam.FPGA_SEQ_S)
    path = stage.get("candidate_file")
    end = beam.row_unix(_beam_cache("beam_events", beam.EventsCache).clock(path), image,
                        image["first"] + image["rows"])
    if end is not None:
        resp.headers["X-Beam-End-Unix"] = f"{end:.3f}"
    resp.headers["Cache-Control"] = "no-store"
    return resp


# --- Triggered dumps: the baseband triggers choco relayed --------------------

def _triggers_context() -> dict:
    """The trigger list, and the dumpplot and dumpfile jobs' outcomes for
    each event (their ``state.json``, keyed by event id as a string).  The newest
    plot is ``(event_id, beam)``, the beam None for a dump of the inputs
    and the lowest for one of the beams."""
    state = read_state_json(_state_root() / "dumpplot" / STATE_NAME) or {}
    plots = state.get("events") if isinstance(state.get("events"), dict) else {}
    plotted = []
    for k, e in plots.items():
        if not (isinstance(e, dict) and e.get("status") == "plotted" and k.isdigit()):
            continue
        beams = e.get("beams")
        if isinstance(beams, dict):
            numbers = sorted(int(b) for b in beams if isinstance(b, str) and b.isdigit())
            if not numbers:
                continue
            plotted.append((e.get("plotted") or 0, int(k), numbers[0]))
        else:
            plotted.append((e.get("plotted") or 0, int(k), None))
    newest = max(plotted, key=lambda p: p[:2]) if plotted else None
    state = read_state_json(_state_root() / "dumpfile" / STATE_NAME) or {}
    files = state.get("events") if isinstance(state.get("events"), dict) else {}
    return {"triggers": list(reversed(_trigger_log().recent)), "plots": plots,
            "dump_files": {k: e for k, e in files.items() if isinstance(e, dict)},
            "newest_plot": newest[1:] if newest else None,
            "utc": lambda ts: time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts)),
            "now_ts": time.time()}


@bp.route("/triggers")
@login_required
def triggers_page():
    """The baseband dump triggers choco relayed (``choco.trigger``),
    newest first, refused ones too, with the dumpplot job's plots."""
    context = _service_page_context("dumpplot", _service_registry()["dumpplot"])
    context.update(_triggers_context())
    return render_template("triggers.html", name="dumpplot", nlines=_journal_lines_arg(),
                           **context)


@bp.route("/triggers/<int:event_id>.png")
@login_required
def trigger_png(event_id):
    """The dumpplot job's plot of one event's dump; 404 until drawn.  The
    id is an integer by the route, so the path is the job's own."""
    return _send_png(_state_root() / "dumpplot" / f"{event_id}.png")


@bp.route("/triggers/<int:event_id>/<int:beam>.png")
@login_required
def trigger_beam_png(event_id, beam):
    """The dumpplot job's plot of one beam of a beam dump; 404 until
    drawn.  Both parts are integers by the route."""
    return _send_png(_state_root() / "dumpplot" / f"{event_id}_{beam}.png")


@bp.route("/partials/triggers")
@login_required
def partial_triggers():
    """The trigger list (htmx, every 10 s)."""
    return render_template("_triggers.html", **_triggers_context())


@bp.route("/api/triggers", methods=["GET"])
@localhost_or_login_required
def api_triggers():
    """Every forwarded trigger in brief (``trigger.summarize``), oldest
    first: what the dumpplot job plots."""
    return {"forwards": list(_trigger_log().forwards.values())}


# --- Beams: the tracking beams' targets --------------------------------------

def _targets_file() -> Path:
    return _state_root() / "tracking" / tracking.TARGETS_NAME


def _beams_context() -> dict:
    """The Beams page: the targets (``choco.tracking``), the beam the
    job's state gives each open one, the next day's timeline and the
    job's status."""
    registry = _service_registry()
    svc = registry["tracking"]
    error = None
    try:
        targets = tracking.read_targets(_targets_file())
    except ValueError as e:
        targets, error = [], str(e)
    now = time.time()
    tz = current_app.config.get("site_tz")
    state = read_state_json(svc["state_file"]) or {}
    beams = state.get("beams") if isinstance(state.get("beams"), dict) else {}
    slots = {name: b.get("slot") for name, b in beams.items() if isinstance(b, dict)}
    count, _names = tracking.occupancy(targets, now)
    return {
        "name": "tracking", "targets": tracking.rows(targets, now, slots, tz),
        "targets_error": error, "timeline": tracking.timeline(targets, now, tz),
        "most_open": count, "num_beams": tracking.NUM_BEAMS,
        "default_half_window": tracking.DEFAULT_HALF_WINDOW_MIN,
        "max_half_window": tracking.MAX_HALF_WINDOW_MIN,
        "min_fixed_el": tracking.MIN_FIXED_EL_DEG,
        "written": state.get("written") if isinstance(state.get("written"), list) else [],
        "fmt_per_min": tracking.fmt_per_min,
        "default_sum_bins": tracking.DEFAULT_SUM_BINS,
        "default_fixed_sum_bins": tracking.DEFAULT_FIXED_SUM_BINS,
        "default_truncation": tracking.DEFAULT_TRUNCATION,
        "sum_bins_choices": [(k, tracking.fmt_cadence(k * tracking.INPUT_BIN_S))
                             for k in (1, 2, 4, 8, 16, 32, 64, 128, 256, 1024, 4096)],
        **_service_page_context("tracking", svc),
    }


@bp.route("/beams")
@login_required
def beams_page():
    """The tracking beams: the targets, when each is followed, and the
    job that points the beams (``choco.tracking``)."""
    return render_template("beams.html", nlines=_journal_lines_arg(), **_beams_context())


@bp.route("/partials/beams")
@login_required
def partial_beams():
    """The page's live part (htmx, every 30 s)."""
    return render_template("_beams.html", **_beams_context())


@bp.route("/beams/<action>", methods=["POST"])
@login_required
def beams_edit(action):
    """Add or replace a target (``set``) or a fixed pointing (``fix``),
    switch one on or off (``enable``, ``disable``) or take one out
    (``delete``).

    The whole list is rewritten in the job's state directory, where the
    job reads it on its next run.  A name is accepted for the last three
    only if the list has it, and no edit is written that would hold more
    windows open together than there are beams.  Login + CSRF, and one
    audit line naming the operator, like the bffs flags.
    """
    _check_csrf()
    if action not in ("set", "fix", "enable", "disable", "delete"):
        abort(404)
    path = _targets_file()

    def done(ok: bool, message: str):
        flash(f"Tracking beams: {message}", "success" if ok else "error")
        return redirect(url_for("web.beams_page"))

    try:
        targets = tracking.read_targets(path)
    except ValueError as e:
        return done(False, f"the list was not rewritten: {e}")
    name = request.form.get("name", "").strip()
    names = [t["name"] for t in targets]
    try:
        if action in ("set", "fix"):
            output = {"write": request.form.get("write", "on") == "on",
                      "sum_bins": request.form.get("sum_bins", ""),
                      "truncation": request.form.get("truncation", "")}
            output = {k: v for k, v in output.items() if v != ""}
            if action == "fix":
                target = tracking.check_target({
                    "name": name, "kind": "fixed",
                    "ha_deg": request.form.get("ha") or 0,
                    "dec_deg": request.form.get("dec", ""), "enabled": True, **output})
                what = f"{target['name']} fixed at hour angle {target['ha_deg']:+g}, " \
                       f"declination {target['dec_deg']:+g}"
            else:
                target = tracking.check_target({
                    "name": name, "ra_deg": request.form.get("ra", ""),
                    "dec_deg": request.form.get("dec", ""),
                    "half_window_min": request.form.get("half_window_min")
                    or tracking.DEFAULT_HALF_WINDOW_MIN,
                    "enabled": True, **output})
                what = f"{target['name']} set to {target['ra_deg']:g} {target['dec_deg']:+g}, " \
                       f"±{target['half_window_min']:g} min"
            what += (f", written every {tracking.fmt_cadence(tracking.cadence_s(target))} "
                     f"with truncation {target['truncation']:g}" if target["write"]
                     else ", not written")
            if name in names:
                target["enabled"] = targets[names.index(name)]["enabled"]
                targets[names.index(name)] = target
            else:
                targets.append(target)
        elif name not in names:
            abort(400)
        elif action == "delete":
            del targets[names.index(name)]
            what = f"{name} deleted"
        else:
            targets[names.index(name)]["enabled"] = action == "enable"
            what = f"{name} {action}d"
        refused = tracking.refusal(targets, time.time())
        if refused:
            return done(False, f"not saved: {refused}")
        tracking.write_targets(path, targets)
    except ValueError as e:
        return done(False, f"not saved: {e}")
    except OSError as e:
        return done(False, f"could not write {path}: {e}")
    logger.warning(f"tracking targets: {what}, requested by {_audit_user()} ({path})")
    return done(True, f"{what}; the job applies it within a minute")


def _trigger_targets(cfg: dict, req: dict) -> list[str]:
    """The targets whose dumps *req* counts as (``trigger.beam_targets``),
    from the beams the tracking job holds now."""
    if not req.get("beamformed"):
        return []
    svc = _service_registry().get("tracking") or {}
    state = read_state_json(svc.get("state_file")) if svc.get("state_file") else None
    return trigger.beam_targets(cfg, req, (state or {}).get("beams"))


@bp.route("/trigger/baseband", methods=["POST"])
def trigger_baseband():
    """A baseband dump trigger from an outside telescope, relayed by the
    site proxy (``choco.trigger``).

    No login: the caller is a machine.  It is admitted by the proxy's
    address and the trigger secret, which opens nothing else, and the
    route does not exist (404) until ``baseband_trigger`` is configured.
    The request is checked, rebuilt and sent at once to every node of
    the configured groups that is running and not in maintenance -- not
    through the nodes' queues, where it could wait behind a restart.
    The reply tells the sender counts only, never node names.
    """
    cfg = current_app.config.get("trigger_cfg")
    if cfg is None:
        abort(404)
    if not trigger.authorized(cfg, request.remote_addr, request.headers.get(trigger.SECRET_HEADER)):
        abort(403)
    log = _trigger_log()
    sender = request.headers.get(trigger.SENDER_HEADER, "")
    if (request.content_length or 0) > trigger.MAX_BODY_BYTES:
        log.record("malformed", sender=sender, error="body too large")
        return {"error": "body too large"}, 413
    try:
        req = trigger.parse_request(request.get_data(cache=False), cfg, sender, time.time())
    except trigger.Refused as e:
        logger.warning(f"baseband trigger from {sender!r} refused ({e.reason}): {e}")
        log.record(e.reason, sender=sender, error=str(e))
        return {"error": str(e)}, 400
    now = time.time()
    size = trigger.dump_bytes(cfg, req)
    refusal, fields = log.claim(req["event_id"], now, cfg, size,
                                raw=not req.get("beamformed"), dm=req["dm"],
                                targets=_trigger_targets(cfg, req))
    if refusal:
        log.record(refusal, sender=sender, event_id=req["event_id"], bytes=size)
        if refusal == "duplicate":
            return {"error": "this event_id was already forwarded"}, 409
        retry = math.ceil(fields["retry_after_s"])
        error = {"too_soon": "the nodes are busy with the dumps of earlier triggers",
                 "daily_limit": "the daily data limit is reached",
                 "beam_limit": f"a beam asked for has had its {cfg['max_beam_dumps']} "
                               "dumps of the night"}[refusal]
        return {"error": error, "retry_after_s": retry}, 429, {"Retry-After": str(retry)}

    nodes = [n for n in _registry().nodes.values() if n.group in cfg["groups"]]
    replies: dict[str, dict | None] = {}

    def one(node):
        replies[node.key] = node.trigger_baseband(req, cfg["node_timeout_s"])

    gevent.joinall([gevent.spawn(one, n) for n in nodes])
    accepted = sorted(key for key, reply in replies.items() if reply is not None)
    logger.info(f"baseband trigger from {sender}: event {req['event_id']}, "
                f"dm {req['dm']:g}, accepted by {len(accepted)} of {len(nodes)} nodes")
    log.record("forwarded", sender=sender, event_id=req["event_id"], request=req,
               nodes=replies, **fields)
    return {"event_id": req["event_id"], "file_path": req["file_path"],
            "nodes": len(nodes), "accepted": len(accepted)}, 202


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


@bp.route("/api/configs", methods=["GET"])
@localhost_or_login_required
def api_configs():
    """The config library: every file under configs_dir with the nodes
    that render or include it (what /configs shows)."""
    registry = _registry()
    return {"files": [library.entry(registry, rel)
                      for rel in registry.config_files()]}


@bp.route("/api/configs/<path:name>", methods=["GET"])
@localhost_or_login_required
def api_config_get(name):
    """One library file's text, with its users."""
    registry = _registry()
    try:
        path = library.file_path(registry, name)
    except ValueError as e:
        return {"error": str(e)}, 400
    if not path.is_file():
        return {"error": f"No such config file: {name}"}, 404
    return library.entry(registry, name) | {"content": path.read_text()}


@bp.route("/api/configs/<path:name>", methods=["PUT"])
@localhost_or_login_required
def api_config_put(name):
    """Write a library file (``{"content": ...}``), creating it if
    needed, after the check the editor makes: every node that uses the
    file must still render.  This is how a config reaches the configs
    directory without a root shell (``choco config put``).  With
    ``"pause": true`` the nodes the file re-renders are put in
    maintenance first, as a pull does (those in normal mode: a node in
    development does not run the library), so the write restarts
    nothing until the operator lifts it; ``paused`` in the reply names
    them."""
    registry = _registry()
    try:
        library.file_path(registry, name)
    except ValueError as e:
        return {"error": str(e)}, 400
    data = request.get_json(silent=True) or {}
    content = data.get("content")
    if not isinstance(content, str):
        return {"error": "'content' must be a string"}, 400
    pause = data.get("pause", False)
    if not isinstance(pause, bool):
        return {"error": "'pause' must be a boolean"}, 400
    affected, error = library.check_save(registry, name, content)
    if error:
        return {"error": error}, 400
    created = not (registry.configs_dir / name).exists()
    paused, held = ([], {})
    if pause:
        paused, held = library.pause_normal(registry, _orchestrator(), affected)
    library.write_file(registry, _orchestrator(), name, content, _audit_user())
    return {"status": "saved", "path": name, "created": created,
            "reloaded": affected, "paused": paused, "held": held}


@bp.route("/api/configs/pull", methods=["POST"])
@localhost_or_login_required
def api_configs_pull():
    """``choco config pull [-n]``: mirror the upstream config directory
    into the library and report what changed as JSON; ``{"dry_run":
    true}`` reports the plan and writes nothing."""
    data = request.get_json(silent=True) or {}
    return _library_pull(dry_run=bool(data.get("dry_run")))


@bp.route("/api/pdb/map", methods=["GET"])
@localhost_or_login_required
def api_pdb_map():
    """The master dish-input <-> power-channel table, plus its cross-check.

    One table, served rather than copied: bffs's power source reads it
    from here so choco's file stays the single authority for which
    breaker feeds which feed.  ``check`` is the same comparison against
    kotekan's ``dish_inputs`` that the /power/analog page shows, so a
    consumer can refuse to act on a map kotekan disagrees with.
    """
    pdb_map = current_app.config["pdb_map"].get()
    return {
        "path": pdb_map.path,
        "mtime": pdb_map.mtime,
        "n_entries": pdb_map.n_entries,
        "errors": pdb_map.errors,
        "channels": pdb_map.to_list(),
        "check": _pdb_cross_check(pdb_map),
    }


@bp.route("/api/files", methods=["GET"])
@localhost_or_login_required
def api_files():
    """The same scan as /files, as JSON.  ``?refresh=1`` bypasses the cache.

    Sizes are bytes and times are unix timestamps — the page's own
    formatting is display, not data.
    """
    scan = _component("datafile_scan")
    if scan is None:
        return {"configured": False, "roots": []}
    return scan.get(force=request.args.get("refresh") == "1")
