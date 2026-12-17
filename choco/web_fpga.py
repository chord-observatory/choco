"""The F-engine page and its controls (fpga_master, the crate supply, the
gain run), and the two gain archives' cards, plots and downloads.

Routes of ``web.bp``: ``app.py`` imports this module to register them.
"""

import re
import time
from urllib.parse import quote

import gevent
from flask import abort, current_app, flash, redirect, render_template, request, Response, url_for

from .auth import localhost_or_login_required, login_required
from .fengine import fengine_busy, fpga_board_rows, fpga_start_blocked, gain_run_context
from .jobdetail import float_or_none
from .timefmt import fmt_utc
from .web import _audit_user, bp, _check_csrf, _component, _len_arg, logger, _transit_context

@bp.route("/fpga")
@login_required
def fpga_page():
    """The F-engine's controller: fpga_master's state and boards, the
    digital gains and the start/stop controls."""
    monitor = current_app.config.get("fpga_monitor")
    if monitor is None:
        abort(404)
    return render_template("fpga.html", **_fpga_context(monitor))


def _fpga_context(monitor) -> dict:
    """What the FPGA page and its status poll render from the monitor."""
    fpga = monitor.to_dict()
    fengine = current_app.config.get("fengine_monitor")
    fengine = fengine.to_dict() if fengine is not None and fengine.configured else None
    fpga_cfg = current_app.config.get("fpga_cfg") or {}
    fengine_cfg = current_app.config.get("fengine_cfg") or {}
    return {"fpga": fpga, "frame0_fmt": fmt_utc((fpga["frame0_ns"] or 0) / 1e9),
            "fengine": fengine, "start_blocked": fpga_start_blocked(fengine),
            "busy_why": fengine_busy(fengine),
            "board_rows": fpga_board_rows(fpga, fengine),
            "gain": gain_run_context(fengine),
            "control": bool(fpga_cfg.get("control", True)),
            "psu_control": bool(fengine_cfg.get("control", True)),
            "actions": monitor.actions, "now_ts": time.time()}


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
        blocked = fengine_busy(state) or (fpga_start_blocked(state) if action == "start" else None)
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

    busy = fengine_busy(fengine.to_dict())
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
        blocked = fengine_busy(state, session=False) or fpga_start_blocked(state)
        if not blocked and not gain_run_context(state)["can_run"]:
            blocked = "a gain session is busy or waits for its review"
        if blocked:
            monitor.record_action(name, user, False, f"refused: {blocked}")
            flash(f"Gain run refused: {blocked}.", "error")
            return redirect(url_for("web.fpga_page"))
        monitor.record_action(name, user, None, "requested — in progress")
        # Marked before the greenlet runs, so a second click is refused.
        fengine.mark_gain_run()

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


# --- The gain archives: the F-engine's and the calibration's -------------------


_GAIN_DATASET_RE = re.compile(r"[A-Za-z0-9_./\-]+")

# The archive changes when someone recalibrates, not every few seconds,
# and gain_coeff is 8.4 MB — so the panel polls slowly and asks for the
# whole dataset (a byte prefix would cut the frequency axis in half).
GAIN_POLL_MS = 30000

GAIN_CHECK_S = 30       # an open card asks whether it is still current

GAIN_FETCH_BYTES = 16 * 1024 * 1024


def _first_scalar(value):
    """h5py hands back one-element lists for scalar datasets."""
    if isinstance(value, list):
        return value[0] if value else None
    return value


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


def _gain_card_id(archive) -> str:
    """What a gain card shows: the gains, whether they are current, and the
    fpga_master start they were read under."""
    monitor = current_app.config.get("fpga_monitor")
    update_id = _first_scalar(archive.to_dict()["scalars"].get("update_id"))
    return (f"{update_id}|{'old' if archive.error else 'current'}"
            f"|{monitor.frame0_ns if monitor is not None else None}")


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
