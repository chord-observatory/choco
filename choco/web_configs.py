"""The config library's pages and its JSON API (``/configs``, ``/api/configs``).

Routes of ``web.bp``: ``app.py`` imports this module to register them.
"""

from flask import abort, current_app, flash, redirect, render_template, request, url_for

from . import library
from .auth import localhost_or_login_required, login_required
from .web import _audit_user, bp, _check_csrf, _orchestrator, _registry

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
