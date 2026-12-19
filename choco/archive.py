"""What the remote archive holds, polled through the transfer host.

The transfer host (alpenhorn) pushes finished acquisitions and merged
baseband dumps to Fir with rsync and holds the only key that can ask
Fir anything.  Its ``kotekan-vis-verify`` socket (chord-sysops,
``roles/kotekan_vis_transfer``) answers one request per connection; the
one asked here is ``list -l``: one ``ls`` on Fir, one line per file it
holds, ``<dir>/<file> <bytes> <mtime>``, over every acquisition, merged
dump and assembled triggered dump there (or ``error <text>``).

:class:`ArchiveMonitor` asks on a timer, like the header strip's
monitors, and keeps the latest listing; the ``/files`` page reads that
and never asks on its own.  Fir is read on its own, not through what is
here, so the listing also names what was deleted on site; joined to the
local scan by file name, size and mtime (rsync's quick check) it says of
each directory how much of it the archive holds.  A failed poll keeps
the previous listing and says when it was taken.
"""

from __future__ import annotations

import logging
import re
import socket
import time

from .acqtree import DUMP_FILES_NAME, MERGED_NAME_RE, NIGHT_NAME_RE, RAW_DUMP_NAME_RE
from .datafiles import H5_SUFFIX
from .monitor import PolledMonitor

logger = logging.getLogger(__name__)

#: The names the transfer host lists: an acquisition directory (its own
#: strict spelling), a merged baseband dump (``acqtree.MERGED_NAME_RE``),
#: a calibrated night (``acqtree.NIGHT_NAME_RE``) and the directory of the
#: triggered dumps' files (``acqtree.DUMP_FILES_NAME``).
#: Any other first path component fails the answer, which a listing from
#: anything but that script would.
ACQ_NAME_RE = re.compile(r"^acq_[0-9]{8}_[0-9]{6}_[0-9]+$")
#: A second root the transfer sends acquisitions from (``upchan``): the
#: transfer host lists its acquisitions under the root's own name,
#: ``<root name>/<acquisition>/<file>``, because the two roots'
#: acquisitions are named alike.
ROOT_NAME_RE = re.compile(r"^[A-Za-z0-9_-]+$")
#: Longest answer read: ~100 bytes a file, tens of thousands of files.
REPLY_MAX_BYTES = 64 << 20
#: The request: the per-file listing of everything the remote holds.
LIST_REQUEST = "list -l\n"


class ArchiveMonitor(PolledMonitor):
    """The remote archive's listing, polled through the verify socket.

    ``host``/``port`` is the socket; ``root`` the configured data root the
    archive mirrors (the transfer's source directory).  Any part missing
    leaves the monitor unconfigured and the page without an Archive
    column.  ``dirs`` is the last listing that arrived, ``checked_at``
    when; ``health``/``error`` say how the latest poll went.
    """

    INTERVAL_S = 600
    DEFAULT_TIMEOUT_S = 300.0

    def __init__(self, host=None, port=None, root=None,
                 timeout_s: float = DEFAULT_TIMEOUT_S, interval_s: float | None = None):
        self.host = str(host) if host else None
        self.port = int(port) if port else None
        self.root = str(root).rstrip("/") if root else None
        self.timeout_s = float(timeout_s)
        if interval_s:
            self.INTERVAL_S = float(interval_s)
        super().__init__()
        self.dirs: dict[str, dict[str, tuple[int, int]]] = {}
        self.checked_at: float | None = None

    @property
    def configured(self) -> bool:
        return bool(self.host and self.port and self.root)

    def covers(self, root_path) -> bool:
        """Is *root_path* the root this archive mirrors?"""
        return self.root is not None and str(root_path).rstrip("/") == self.root

    def listing_of(self, root_path) -> dict | None:
        """The listing's directories of the data root *root_path*, by
        acquisition name, or None when the archive says nothing of that
        root: ``dirs`` for the root it mirrors; for a root beside it,
        the directories listed under that root's name (``upchan/...``),
        and None while the listing has none, so a transfer host that
        does not list the root gives no column, not a column of
        "none"."""
        if self.root is None:
            return None
        path = str(root_path).rstrip("/")
        if path == self.root:
            return self.dirs
        parent, _, name = path.rpartition("/")
        if parent != self.root.rpartition("/")[0] or not ROOT_NAME_RE.match(name):
            return None
        prefix = name + "/"
        return {k[len(prefix):]: v for k, v in self.dirs.items() if k.startswith(prefix)} or None

    def poll_once(self) -> None:
        """One request; a failure keeps the previous listing."""
        self.last_polled = time.time()
        try:
            raw = self._exchange(LIST_REQUEST)
            dirs = parse_listing(raw)
        except OSError as exc:
            self.health, self.error = "down", f"{self.host}:{self.port}: {exc}"
            logger.warning(f"archive: {self.error}")
            return
        except ValueError as exc:
            self.health, self.error = "down", str(exc)
            logger.warning(f"archive: {self.error}")
            return
        self.dirs, self.checked_at = dirs, self.last_polled
        self.health, self.error = "ok", None
        logger.info(f"archive: {len(dirs)} directories listed on {self.host}")

    def _exchange(self, request: str) -> str:
        """Send *request*, close our side, read the answer to EOF."""
        with socket.create_connection((self.host, self.port),
                                      timeout=self.timeout_s) as conn:
            conn.sendall(request.encode())
            conn.shutdown(socket.SHUT_WR)
            chunks = []
            size = 0
            while True:
                chunk = conn.recv(65536)
                if not chunk:
                    break
                size += len(chunk)
                if size > REPLY_MAX_BYTES:
                    raise OSError("answer too long")
                chunks.append(chunk)
        return b"".join(chunks).decode("utf-8", "replace")

    def to_dict(self) -> dict:
        return {
            "configured": self.configured,
            "health": self.health,
            "host": self.host,
            "port": self.port,
            "root": self.root,
            "interval_s": self.INTERVAL_S,
            "checked_at": self.checked_at,
            "last_polled": self.last_polled,
            "error": self.error,
            "dirs": len(self.dirs),
        }


def parse_listing(text: str) -> dict[str, dict[str, tuple[int, int]]]:
    """``{dir: {file path: (bytes, mtime)}}`` from a ``list -l`` answer.

    An ``error`` line, a line of another shape or an empty answer is a
    ``ValueError`` naming the problem.  Empty is refused rather than
    read as an empty archive: a socket whose service instance did not
    run (its data mount missing, say) closes the connection with no
    output, and the archive is never empty.
    """
    if not text.strip():
        raise ValueError("empty answer from the transfer host")
    dirs: dict[str, dict[str, tuple[int, int]]] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("error "):
            raise ValueError(f"the transfer host says: {line[6:]}")
        parts = line.rsplit(None, 2)
        name, _, path = parts[0].partition("/") if len(parts) == 3 else ("", "", "")
        acq, _, rest = path.partition("/")
        if rest and ROOT_NAME_RE.match(name) and ACQ_NAME_RE.match(acq) \
                and not ACQ_NAME_RE.match(name):
            name, path = f"{name}/{acq}", rest       # an acquisition of a second root
        elif not path or not (ACQ_NAME_RE.match(name) or MERGED_NAME_RE.match(name)
                            or NIGHT_NAME_RE.match(name) or name == DUMP_FILES_NAME):
            raise ValueError(f"unexpected answer line: {line[:80]!r}")
        try:
            size, mtime = int(parts[1]), int(parts[2])
        except ValueError:
            raise ValueError(f"unexpected answer line: {line[:80]!r}") from None
        dirs.setdefault(name, {})[path] = (size, mtime)
    return dirs


def compare_dir(listing: dict | None, local: dict | None) -> dict:
    """What the archive holds of one directory.

    *listing* is the directory's files on the archive (``parse_listing``),
    *local* the scan's ``h5`` map of the files here (``{name: (bytes,
    mtime)}``); either may be None.  Returns ``files``/``bytes``/
    ``oldest``/``newest`` for the ``.h5`` files sitting directly in the
    archive's copy (the scan's own rule, so the two counts compare) and
    ``held``, how many of the local files the archive has at the same
    size and mtime: what rsync's quick check would not send again.
    """
    listing = listing or {}
    files = total = 0
    oldest = newest = None
    for path, (size, mtime) in listing.items():
        if "/" in path or not path.endswith(H5_SUFFIX):
            continue
        files += 1
        total += size
        oldest = mtime if oldest is None or mtime < oldest else oldest
        newest = mtime if newest is None or mtime > newest else newest
    held = 0
    for name, (size, mtime) in (local or {}).items():
        there = listing.get(name)
        if there is not None and there[0] == size and there[1] == int(mtime):
            held += 1
    return {"files": files, "bytes": total, "oldest": oldest, "newest": newest,
            "held": held}


def join_root(root: dict, dirs: dict, name_re: re.Pattern) -> tuple[list[dict], dict]:
    """The scan's rows for one root joined with the archive's listing.

    Returns ``(rows, summary)``: a row per directory on either side, in
    the scan's order (newest first), each a copy of the scan's row (or,
    for a directory only the archive has, a row shaped like one with
    ``on_site`` False and the archive's count, size and span in its
    place) plus ``archive`` (``compare_dir``); and the summary's counts
    of what the archive holds in ``full``, in ``part``, ``none`` of, and
    ``archive_only``.  A directory here with no data file left whose
    files the archive has (cleaned up on site, its notes kept) is
    archive-only too: the scan's row, so its notes still open, with the
    archive's count, size and span.  *name_re* picks the listing's names
    that belong to this root.
    """
    rows = []
    summary = {"full": 0, "part": 0, "none": 0, "archive_only": 0}
    seen = set()
    for d in root.get("dirs") or []:
        seen.add(d["name"])
        a = compare_dir(dirs.get(d["name"]), d.get("h5"))
        if not d["files"] and a["files"]:
            rows.append({**d, "files": a["files"], "bytes": a["bytes"],
                         "oldest": a["oldest"], "newest": a["newest"],
                         "on_site": False, "archive": a})
            summary["archive_only"] += 1
            continue
        rows.append({**d, "on_site": True, "archive": a})
        if not d["files"]:
            continue
        summary["full" if a["held"] == d["files"] else "part" if a["held"] else "none"] += 1
    for name in dirs:
        if name in seen or not name_re.match(name):
            continue
        a = compare_dir(dirs[name], None)
        rows.append({"name": name, "path": None, "files": a["files"], "bytes": a["bytes"],
                     "oldest": a["oldest"], "newest": a["newest"], "notes": False,
                     "error": None, "h5": {}, "on_site": False, "archive": a})
        summary["archive_only"] += 1
    rows.sort(key=lambda d: (d["newest"] is not None, d["newest"] or 0, d["name"]),
              reverse=True)
    return rows, summary


def gains_item(root: dict, dirs: dict | None) -> dict:
    """The calibrated nights as one item: the page's line for every gain.

    *root* is the scan of the calibration product directory (a night's
    row counts its gain files and ``night.json``, what the transfer
    sends); *dirs* the archive's listing, or None without an archive.
    Returns the nights that have files here, their files, bytes and
    newest mtime, and ``summary`` (``join_root``'s, counted in nights;
    None without an archive).
    """
    rows, summary = (join_root(root, dirs, NIGHT_NAME_RE) if dirs is not None
                     else (root.get("dirs") or [], None))
    here = [d for d in rows if d.get("on_site", True) and d["files"]]
    return {
        "nights": len(here),
        "files": sum(d["files"] for d in here),
        "bytes": sum(d["bytes"] for d in here),
        "newest": max((d["newest"] for d in here), default=None),
        "summary": summary,
    }


def dumps_item(scan: dict, dirs: dict | None) -> dict:
    """The triggered dumps' files as one item: the page's line for them.

    *scan* is their directory's ``scan_dir``; *dirs* the archive's
    listing, or None without an archive.  ``held`` is how many of the
    files here the archive has, ``archive_only`` how many it has of which
    nothing is here (both None without an archive).
    """
    item = {k: scan[k] for k in ("files", "bytes", "newest")}
    if dirs is None:
        return {**item, "held": None, "archive_only": None}
    there, here = dirs.get(DUMP_FILES_NAME) or {}, scan.get("h5") or {}
    return {**item, "held": compare_dir(there, here)["held"],
            "archive_only": len(set(there) - set(here))}


def raw_dumps_held(root: dict, dirs: dict | None) -> int | None:
    """How many of the raw triggered dumps here the archive holds as
    their assembled file: the transfer sends ``baseband_<event>.h5``
    (jobs/dumpfile), never the raw files.  *root* is the scan of the raw
    dumps' root, *dirs* the archive's listing; None without an archive."""
    if dirs is None:
        return None
    there = dirs.get(DUMP_FILES_NAME) or {}
    events = (RAW_DUMP_NAME_RE.match(d["name"]) for d in root.get("dirs") or [])
    return sum(1 for m in events if m and f"baseband_{m.group(1)}.h5" in there)
