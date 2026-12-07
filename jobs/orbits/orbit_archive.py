"""The orbit archive on disk: where a fetch goes and how to read it back.

One gzipped CSV per fetch, the CCSDS OMM columns as the source sent them::

    <root>/<source>/<YYYY>/<source>_<YYYYMMDDTHHMMSSZ>.csv.gz

The time in the name is when the file was fetched (UTC).  A source's file
holds its newest element set for each object at that time, so the set
nearest in epoch to a time *t* is in a file fetched shortly after *t*, or
in the one before it.  ``elements_at`` reads those and picks per object;
there is no index to keep in step with the files.

Stdlib only, so anything may import it.
"""
import csv
import gzip
import io
import re
from bisect import bisect_left
from datetime import datetime, timezone
from pathlib import Path

#: A source's name: its directory and the head of its file names.
SOURCE_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,39}$")
#: The columns every source carries, and all a reader needs to choose a set.
KEY_COLUMNS = ("NORAD_CAT_ID", "EPOCH")
_STAMP = "%Y%m%dT%H%M%SZ"
_NAME_RE = re.compile(r"^(?P<source>[a-z0-9-]+)_(?P<stamp>\d{8}T\d{6}Z)\.csv\.gz$")


def fetch_path(root, source: str, t: float) -> Path:
    """Where the file a source sent at unix time *t* is kept."""
    when = datetime.fromtimestamp(t, timezone.utc)
    return Path(root) / source / f"{when:%Y}" / f"{source}_{when.strftime(_STAMP)}.csv.gz"


def fetches(root, source: str) -> list[tuple[float, Path]]:
    """``(fetch unix time, path)`` for every file of a source, oldest first."""
    found = []
    for path in (Path(root) / source).glob("[0-9][0-9][0-9][0-9]/*.csv.gz"):
        m = _NAME_RE.match(path.name)
        if m and m["source"] == source:
            when = datetime.strptime(m["stamp"], _STAMP).replace(tzinfo=timezone.utc)
            found.append((when.timestamp(), path))
    return sorted(found)


def parse_csv(data: bytes) -> list[dict]:
    """The rows of one file's CSV text.  ``ValueError`` if it is not a table
    of element sets (no ``NORAD_CAT_ID`` or ``EPOCH`` column, or not UTF-8)."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as e:
        raise ValueError(f"not UTF-8: {e}") from None
    reader = csv.DictReader(io.StringIO(text, newline=""))
    missing = [c for c in KEY_COLUMNS if c not in (reader.fieldnames or ())]
    if missing:
        raise ValueError(f"no {' or '.join(missing)} column")
    return list(reader)


def read(path) -> list[dict]:
    """The rows of one archived file."""
    with gzip.open(path, "rb") as fh:
        return parse_csv(fh.read())


def epoch_unix(text: str) -> float:
    """An ``EPOCH`` field (ISO 8601, UTC, with or without a zone) as unix time."""
    when = datetime.fromisoformat(text.strip().removesuffix("Z"))
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return when.timestamp()


def elements_at(root, source: str, t: float, files_each_side: int = 1) -> dict[int, dict]:
    """``{NORAD_CAT_ID: row}``: for each object, the element set of *source*
    whose epoch is nearest unix time *t*.

    Reads the *files_each_side* files fetched before *t* and as many after
    it.  A row gets ``epoch_unix`` (float) beside the source's columns.
    Empty when the source has no file.
    """
    listing = fetches(root, source)
    at = bisect_left([when for when, _ in listing], t)
    best: dict[int, dict] = {}
    for _, path in listing[max(0, at - files_each_side):at + files_each_side]:
        for row in read(path):
            try:
                key, epoch = int(row["NORAD_CAT_ID"]), epoch_unix(row["EPOCH"])
            except (TypeError, ValueError):
                continue
            held = best.get(key)
            if held is None or abs(epoch - t) < abs(held["epoch_unix"] - t):
                row["epoch_unix"] = epoch
                best[key] = row
    return best
