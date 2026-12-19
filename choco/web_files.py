"""The data-file pages: ``/files``, an acquisition's notes and timeline, the
baseband dumps, and the waterfall images and views.

Routes of ``web.bp``: ``app.py`` imports this module to register them.
"""

import time

from flask import abort, current_app, render_template, request, Response

from .acqtree import MERGED_NAME_RE
from .archive import (ACQ_NAME_RE as ARCHIVE_ACQ_RE, dumps_item, gains_item, join_root,
                      raw_dumps_held)
from .auth import localhost_or_login_required, login_required
from .datafiles import (baseband_facts, notes_html, read_baseband_dir, read_notes, run_blocking,
                        TIMELINE_NAME, timeline_rows)
from .waterfalls import (coarse_image as wf_coarse_image,
                         coarse_view_context as wf_coarse_view_context,
                         mask_columns as wf_mask_columns, matrix_context as wf_matrix_context,
                         matrix_image as wf_matrix_image, open_stream, overview_of, parse_elements,
                         rendered_index, sheet_context as wf_sheet_context, strips as wf_strips,
                         triangle as wf_triangle, view_context as wf_view_context)
from .web import (bp, _component, _journal_lines_arg, _registry, _service_page_context,
                  _service_registry, _transfer_status)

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
        listing = monitor.listing_of(root["path"]) if monitor is not None else None
        archived = listing is not None
        rows, summary = (join_root(root, listing, ARCHIVE_ACQ_RE) if archived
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
    # Of the raw ones the archive gets the assembled file; of the beam
    # dumps the transfer sends nothing, so their line says nothing of Fir.
    raw_dumps = [(what, result[key],
                  raw_dumps_held(result[key], monitor.dirs)
                  if what == "raw" and monitor is not None else None)
                 for what, key in (("raw", "baseband_raw"), ("beam", "baseband_beams"))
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


# --- The waterfalls ------------------------------------------------------------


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
