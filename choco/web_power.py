"""The power pages: the PDB boards' grid and controls (``/power/analog``,
``/service/pdb/*``), the rack supply and outlets, and ``/api/pdb/map``.

Routes of ``web.bp``: ``app.py`` imports this module to register them.
"""

import time

from flask import abort, current_app, flash, redirect, render_template, request, url_for

from .auth import localhost_or_login_required, login_required
from .pdbmap import (cross_check, dish_layout, kotekan_dish_labels, PdbMap, row_entries,
                     valid_channel_address)
from .powerdb import bus_grids, dish_grid
from .web import _audit_user, bp, _check_csrf, logger, _rack_badge, _registry

#: The PDB page's two grids: the channels as they come through the
#: bulkhead into the computing chamber (boards, chips, channels; see
#: powerdb.frame_layout) and as the dishes stand in the field (rows A..H
#: of eight dishes, X and Y per dish, the RFI antennas a row of their own;
#: see pdbmap.dish_layout).  Chosen with ?layout=, carried on the poll and
#: on every control post by hx-vals on #pdb-status.
PDB_LAYOUTS = ("bulkhead", "dish")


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
    buses = bus_grids(monitor)
    # the name only picks a template branch: anything unknown is the first
    layout = request.values.get("layout", "")
    layout = layout if layout in PDB_LAYOUTS else PDB_LAYOUTS[0]
    return {
        "pdb": monitor.to_dict(),
        "buses": buses,
        "pdb_map": pdb_map,
        "layout": layout,
        "dish_grid": dish_grid(pdb_map, buses) if layout == "dish" else None,
        "control": bool(pdb_cfg.get("control", True)),
        "now_ts": time.time(),
    }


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
