"""The beam pages: the incoherent search (``/incoherent``), the triggered
dumps (``/triggers``, and the relayed ``POST /trigger/baseband``) and the
tracking beams (``/beams``).

Routes of ``web.bp``: ``app.py`` imports this module to register them.
"""

import math
import re
import time
from pathlib import Path

import gevent
from flask import abort, current_app, flash, redirect, render_template, request, Response, url_for

from . import beam, tracking, trigger
from .auth import localhost_or_login_required, login_required
from .datafiles import run_blocking
from .jobclient import STATE_NAME
from .jobstatus import read_state_json
from .observatory import SAMPLE_S
from .web import (_audit_user, bp, _BUFFER_NAME_RE, _check_csrf, _journal_lines_arg, logger,
                  _registry, _send_png, _service_page_context, _service_registry, _state_root,
                  _trigger_log)

# --- The incoherent search -----------------------------------------------------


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
    resp.headers["X-Beam-Row-Seconds"] = repr(image["step"] * SAMPLE_S)
    path = stage.get("candidate_file")
    end = beam.row_unix(_beam_cache("beam_events", beam.EventsCache).clock(path), image,
                        image["first"] + image["rows"])
    if end is not None:
        resp.headers["X-Beam-End-Unix"] = f"{end:.3f}"
    resp.headers["Cache-Control"] = "no-store"
    return resp


# --- Triggered dumps -----------------------------------------------------------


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


def _held_beams():
    """The beams the tracking job holds now: its state's ``beams``."""
    svc = _service_registry().get("tracking") or {}
    state = read_state_json(svc.get("state_file")) if svc.get("state_file") else None
    return (state or {}).get("beams")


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
        held = _held_beams()
        req = trigger.parse_request(request.get_data(cache=False), cfg, sender, time.time(),
                                    held=held)
    except trigger.Refused as e:
        logger.warning(f"baseband trigger from {sender!r} refused ({e.reason}): {e}")
        log.record(e.reason, sender=sender, error=str(e))
        return {"error": str(e)}, 400
    return _forward_trigger(cfg, log, sender, req, trigger.beam_targets(cfg, req, held))


@bp.route("/api/trigger/scheduled", methods=["POST"])
@localhost_or_login_required
def trigger_scheduled():
    """A dump of one tracking beam that choco's own pulsardumps job asks
    for: kotekan's ``POST /baseband`` body, with ``beamformed`` and one
    beam, which must be on a target now.  Checked, limited and sent as an
    outside telescope's (``trigger_baseband``), but as
    ``trigger.SCHEDULED_SENDER`` and against the target's
    ``max_scheduled_dumps``, so it never uses up a telescope's dumps.  404
    until ``baseband_trigger`` is configured: its limits are this
    route's too."""
    cfg = current_app.config.get("trigger_cfg")
    if cfg is None:
        abort(404)
    log = _trigger_log()
    sender = trigger.SCHEDULED_SENDER
    try:
        held = _held_beams()
        req = trigger.parse_request(request.get_data(cache=False), cfg, sender, time.time(),
                                    scheduled=True, held=held)
        targets = trigger.beam_targets(cfg, req, held)
        if targets[0] == f"beam {req['beams'][0]}":
            raise trigger.Refused("out_of_range", f"beam {req['beams'][0]} is on no target")
    except trigger.Refused as e:
        log.record(e.reason, sender=sender, error=str(e))
        return {"error": str(e)}, 400
    return _forward_trigger(cfg, log, sender, req, targets)


def _forward_trigger(cfg: dict, log, sender: str, req: dict, targets: list[str]):
    """Claim the budget of the parsed *req* and send it to the nodes; the
    reply of either trigger route."""
    scheduled = sender == trigger.SCHEDULED_SENDER
    now = time.time()
    size = trigger.dump_bytes(cfg, req)
    refusal, fields = log.claim(req["event_id"], now, cfg, size,
                                raw=not req.get("beamformed"), dm=req["dm"],
                                targets=targets, scheduled=scheduled)
    if refusal:
        log.record(refusal, sender=sender, event_id=req["event_id"], bytes=size)
        if refusal == "duplicate":
            return {"error": "this event_id was already forwarded"}, 409
        retry = math.ceil(fields["retry_after_s"])
        limit = cfg["max_scheduled_dumps" if scheduled else "max_beam_dumps"]
        error = {"too_soon": "the nodes are busy with the dumps of earlier triggers",
                 "daily_limit": "the daily data limit is reached",
                 "beam_limit": f"a beam asked for has had its {limit} "
                               "dumps of the night"}[refusal]
        return {"error": error, "reason": refusal, "retry_after_s": retry}, 429, \
            {"Retry-After": str(retry)}

    nodes = [n for n in _registry().nodes.values() if n.group in cfg["groups"]]
    replies: dict[str, dict | None] = {}

    def one(node):
        replies[node.key] = node.trigger_baseband(body, cfg["node_timeout_s"])

    body = trigger.kotekan_request(req)
    gevent.joinall([gevent.spawn(one, n) for n in nodes])
    accepted = sorted(key for key, reply in replies.items() if reply is not None)
    if scheduled:
        # A reply names every frequency (0.7 MB a line for all the nodes);
        # of choco's own dumps, hundreds a night, the record keeps counts
        logger.debug(f"scheduled dump {req['event_id']} of {targets[0]}: "
                     f"accepted by {len(accepted)} of {len(nodes)} nodes")
        log.record("forwarded", sender=sender, event_id=req["event_id"], request=req,
                   asked=len(nodes), accepted=len(accepted),
                   frequencies=sum(len(r) for r in replies.values() if r), **fields)
    else:
        logger.info(f"baseband trigger from {sender}: event {req['event_id']}, "
                    f"dm {req['dm']:g}, accepted by {len(accepted)} of {len(nodes)} nodes")
        log.record("forwarded", sender=sender, event_id=req["event_id"], request=req,
                   nodes=replies, **fields)
    return {"event_id": req["event_id"], "file_path": req["file_path"],
            "nodes": len(nodes), "accepted": len(accepted)}, 202


# --- Tracking beams ------------------------------------------------------------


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
