"""The master PDB channel map — dish input <-> power board/chip/channel.

The wiring between the analog power distribution boards (PDB, driven by
power_db) and the correlator's dish inputs lives in one CSV next to
``nodes.yaml``.  It is the *master* table: choco labels the
``/service/power`` grid from it, serves it at ``/api/pdb/map`` so jobs
share one copy instead of vendoring their own, and cross-checks it
against the labels kotekan actually reports in its ``dish_inputs``
table — the same table kotekan indexes its bad-input mask with, so a
disagreement means a flag (or a power cut) would land on the wrong feed.

The file is read on demand and reloaded whenever its mtime changes (the
same "edit the file, no restart" rule as the kotekan configs).  Rows are
validated individually: a malformed row is collected as an error and
skipped, never raised — a typo in the wiring table must not take the
page down, and the rows that *are* readable stay useful.
"""

from __future__ import annotations

import csv
import logging
import re
from dataclasses import dataclass
from pathlib import Path

from .dishlabels import DISH_ARRAY, PLACEHOLDER_LABEL, dish_table, expand_dish_labels

logger = logging.getLogger(__name__)

DEFAULT_MAP_FILENAME = "pdb_map.csv"

# The dish-input column has gone by a few names (bffs's vendored
# power_map.csv calls it correlator_input); accept them all, write the
# first.
_LABEL_COLUMNS = ("dish_input", "correlator_input", "label")
_ADDRESS_COLUMNS = ("spi_bus", "board", "chip", "channel")


@dataclass(frozen=True)
class PdbMapEntry:
    """One row: a power channel and the dish input it feeds."""

    bus: int
    board: int
    chip: str
    channel: int
    dish_input: str
    amplifier: str = ""
    notes: str = ""

    @property
    def address(self) -> tuple[int, int, str, int]:
        return (self.bus, self.board, self.chip, self.channel)

    @property
    def address_label(self) -> str:
        return (f"bus {self.bus} board {self.board} chip {self.chip} "
                f"ch{self.channel}")

    def to_dict(self) -> dict:
        return {
            "spi_bus": self.bus,
            "board": self.board,
            "chip": self.chip,
            "channel": self.channel,
            "dish_input": self.dish_input,
            # bffs's CSV loader keys on correlator_input; emit both so
            # either name works for a consumer of /api/pdb/map.
            "correlator_input": self.dish_input,
            "amplifier": self.amplifier,
            "notes": self.notes,
        }


class PdbMap:
    """A parsed master map: entries by address, plus any parse errors."""

    def __init__(self, path=None, entries=(), errors=(), mtime=None):
        self.path = str(path) if path else None
        self.entries: dict[tuple, PdbMapEntry] = {
            e.address: e for e in entries}
        self.errors: list[str] = list(errors)
        self.mtime = mtime

    @property
    def n_entries(self) -> int:
        return len(self.entries)

    def entry(self, bus, board, chip, channel) -> PdbMapEntry | None:
        """The row for one channel address, or None if unmapped.

        Called once per grid cell, so it stays a plain dict lookup, and
        it tolerates junk arguments rather than raising mid-render.
        """
        try:
            key = (int(bus), int(board), str(chip), int(channel))
        except (TypeError, ValueError):
            return None
        return self.entries.get(key)

    def label(self, bus, board, chip, channel) -> str | None:
        """The dish input fed by one channel, or None if unmapped."""
        entry = self.entry(bus, board, chip, channel)
        return entry.dish_input if entry is not None else None

    def to_list(self) -> list[dict]:
        return [e.to_dict() for e in sorted(self.entries.values(),
                                            key=lambda e: e.address)]


#: A pathfinder dish input: row letter, two-digit column, polarization
#: (``A01X``).  The field is rows A..H of eight dishes.
DISH_INPUT_RE = re.compile(r"^(?P<row>[A-Z])(?P<col>\d{2})(?P<pol>[XY])$")
#: An RFI antenna input: ``RFI``, the antenna's name, polarization
#: (``RFIA1Y``).  The antennas form a row of their own in the field.
RFI_INPUT_RE = re.compile(r"^RFI(?P<ant>[A-Z]\d+)(?P<pol>[XY])$")

RFI_ROW = "RFI"
OTHER_ROW = "other"
FIELD_ROWS = "ABCDEFGH"
FIELD_COLS = 8


def parse_dish_input(label: str) -> tuple[str, str, str] | None:
    """``(row, dish, pol)`` for a dish-input label, else None.

    ``A01X`` is row ``A``, dish ``A01``, pol ``X``; ``RFIA1Y`` is row
    ``RFI``, dish ``RFIA1``, pol ``Y``.  Anything else (a placeholder
    label, a typo) is None and lands in the layout's "other" row rather
    than being guessed at.
    """
    m = DISH_INPUT_RE.match(label)
    if m:
        return m["row"], m["row"] + m["col"], m["pol"]
    m = RFI_INPUT_RE.match(label)
    if m:
        return RFI_ROW, "RFI" + m["ant"], m["pol"]
    return None


def _natural_key(name: str) -> tuple:
    return tuple(int(t) if t.isdigit() else t
                 for t in re.findall(r"\d+|\D+", name))


def dish_layout(pdb_map: PdbMap, rows: str = FIELD_ROWS,
                n_cols: int = FIELD_COLS) -> dict:
    """The channel map laid out as the dishes stand in the field.

    Rows ``A``..``H`` of ``n_cols`` dishes (columns ``01``..), each cell
    the dish's ``X`` and ``Y`` entries; a slot the map does not name is
    None, a dish with one pol missing has None for it.  Dishes the map
    names outside the frame (``A09``, a row letter past H) are appended
    to their row, or get a row of their own, rather than being dropped.
    Then one ``RFI`` row of the antennas in natural order, then an
    ``other`` row for labels that parse as neither.  Pure: the live
    on/off state is joined in by the web layer.

    Returns ``{"cols": ["01", ...], "rows": [{"name", "cells": [cell|None]}]}``
    with ``cell = {"name", "pols": {"X": entry|None, "Y": entry|None}}``
    (an "other" cell has the one key ``""``).
    """
    by_dish: dict[str, dict] = {}
    row_of: dict[str, str] = {}
    for e in pdb_map.entries.values():
        parsed = parse_dish_input(e.dish_input)
        if parsed is None:
            row, dish, pol = OTHER_ROW, e.dish_input, ""
            cell = by_dish.setdefault(dish, {"name": dish, "pols": {}})
        else:
            row, dish, pol = parsed
            cell = by_dish.setdefault(
                dish, {"name": dish, "pols": {"X": None, "Y": None}})
        row_of[dish] = row
        cell["pols"][pol] = e

    def named(row: str) -> list[str]:
        return sorted((d for d, r in row_of.items() if r == row),
                      key=_natural_key)

    out = []
    for r in rows:
        frame = [f"{r}{c:02d}" for c in range(1, n_cols + 1)]
        cells = [by_dish.get(d) for d in frame]
        cells += [by_dish[d] for d in named(r) if d not in frame]
        out.append({"name": r, "cells": cells})
    for r in sorted(set(row_of.values()) - set(rows) - {RFI_ROW, OTHER_ROW}):
        out.append({"name": r, "cells": [by_dish[d] for d in named(r)]})
    for r in (RFI_ROW, OTHER_ROW):
        if any(v == r for v in row_of.values()):
            out.append({"name": r, "cells": [by_dish[d] for d in named(r)]})
    return {"cols": [f"{c:02d}" for c in range(1, n_cols + 1)], "rows": out}


def row_entries(layout: dict, row: str, pol: str) -> list[PdbMapEntry] | None:
    """Every map entry of one layout row in one polarization, or None
    when the layout has no such row.  The web layer's allowlist for the
    row power controls: a row and pol name the form sent become channel
    addresses only through here."""
    for r in layout["rows"]:
        if r["name"] == row:
            return [c["pols"][pol] for c in r["cells"]
                    if c and c["pols"].get(pol) is not None]
    return None


def load_pdb_map(path) -> PdbMap:
    """Parse the master map CSV at *path*.  Never raises.

    An unreadable file yields an empty map carrying the reason in
    ``errors`` — the PDB page then renders an unlabelled grid rather
    than a 500.
    """
    p = Path(path)
    try:
        mtime = p.stat().st_mtime
        text = p.read_text()
    except OSError as e:
        return PdbMap(path=p, errors=[f"{type(e).__name__}: {e}"])
    entries, errors = _parse(text)
    return PdbMap(path=p, entries=entries, errors=errors, mtime=mtime)


def numbered_csv(text: str) -> tuple[list[int], csv.DictReader]:
    """A hand-kept table's rows, with the file line each came from.

    Blank lines and ``#`` comments are left out before the CSV is read,
    so the first number is the header's line and the rest pair with the
    reader's rows.
    """
    numbered = [(i, ln) for i, ln in enumerate(text.splitlines(), start=1)
                if ln.strip() and not ln.lstrip().startswith("#")]
    return [i for i, _ in numbered], csv.DictReader([ln for _, ln in numbered])


def _parse(text: str) -> tuple[list[PdbMapEntry], list[str]]:
    """Rows and errors from the CSV body.

    Blank lines and ``#`` comments are stripped first: the table is
    maintained by hand and wants section headings.  Line numbers in
    errors refer to the original file so they can be jumped to.
    """
    linenos, reader = numbered_csv(text)
    if not linenos:
        return [], ["file is empty"]
    fields = [(f or "").strip() for f in (reader.fieldnames or [])]
    missing = [c for c in _ADDRESS_COLUMNS if c not in fields]
    label_col = next((c for c in _LABEL_COLUMNS if c in fields), None)
    if missing or label_col is None:
        want = ", ".join(_ADDRESS_COLUMNS + (_LABEL_COLUMNS[0],))
        return [], [f"header must have columns: {want} "
                    f"(found: {', '.join(fields) or 'nothing'})"]

    entries: list[PdbMapEntry] = []
    errors: list[str] = []
    seen: dict[tuple, int] = {}
    # linenos[0] is the header row; the data rows pair with the rest.
    for lineno, row in zip(linenos[1:], reader):
        clean = {(k or "").strip(): (v or "").strip()
                 for k, v in row.items() if isinstance(k, str)}
        try:
            bus = int(clean["spi_bus"])
            board = int(clean["board"])
            chip = clean["chip"].upper()
            channel = int(clean["channel"])
        except (KeyError, ValueError, AttributeError):
            errors.append(f"line {lineno}: unparseable channel address")
            continue
        if bus < 0 or board < 0 or chip not in ("A", "B") \
                or not 0 <= channel < 8:
            errors.append(
                f"line {lineno}: address out of range (bus {bus} board "
                f"{board} chip {chip} ch{channel}); chip must be A/B and "
                f"channel 0-7")
            continue
        dish_input = clean.get(label_col, "")
        if not dish_input:
            errors.append(f"line {lineno}: no {label_col} value")
            continue
        address = (bus, board, chip, channel)
        if address in seen:
            errors.append(
                f"line {lineno}: duplicate address bus {bus} board {board} "
                f"chip {chip} ch{channel} (first on line {seen[address]}); "
                f"keeping the first")
            continue
        seen[address] = lineno
        entries.append(PdbMapEntry(
            bus=bus, board=board, chip=chip, channel=channel,
            dish_input=dish_input,
            amplifier=clean.get("amplifier", ""),
            notes=clean.get("notes", ""),
        ))
    return entries, errors


class PdbMapFile:
    """Lazily loaded, mtime-refreshed view of the master map file.

    Held on ``app.config`` and asked for the current map on each render,
    so editing the CSV takes effect without restarting choco.
    """

    def __init__(self, path):
        self.path = Path(path)
        self._map: PdbMap | None = None
        self._stamp = None

    def get(self) -> PdbMap:
        try:
            st = self.path.stat()
            stamp = (st.st_mtime, st.st_size)
        except OSError:
            stamp = None
        if self._map is None or stamp != self._stamp:
            self._map = load_pdb_map(self.path)
            self._stamp = stamp
            if self._map.errors:
                logger.warning("pdb map %s: %s", self.path,
                               "; ".join(self._map.errors[:5]))
            else:
                logger.info("pdb map %s: %d channels mapped",
                            self.path, self._map.n_entries)
        return self._map


# --- cross-check against kotekan's own dish_inputs table -----------------

def kotekan_dish_labels(config) -> dict | None:
    """Per-element label sets from a per-dish ``dish_inputs`` table.

    Returns ``{"live", "known"}``, each a set of per-element labels
    (dish label + X/Y): ``live`` covers the connected dishes (``type:
    ArrayDish``) — feeds that must have a known breaker — while
    ``known`` covers every real-labeled entry, connected or not, so a
    map row for a dish that exists but is not on the correlator yet
    (the pathfinder's C/D rows) is not flagged as stale.  Placeholder
    entries (label ``Missing``) are dropped from both.  Only the names
    matter here: the cross-check compares *which* feeds exist, not
    where they sit on the element axis (that indexing is bffs's
    problem, and bffs reads the table itself).

    Returns ``None`` when the config has no usable table.  Raises
    ``ValueError`` (:func:`choco.dishlabels.dish_table`) for a table
    kotekan would refuse, and for a pre-2026-08 per-element table (labels
    like ``A1X``): its element ordering was wrong, so the check reports
    it as unavailable with the reason instead of checking against
    untrustworthy data.
    """
    table = dish_table(config)
    if table is None:
        return None
    labels, kinds, npol = table
    entries = [(label, kind) for label, kind in zip(labels, kinds)
               if label and label != PLACEHOLDER_LABEL]
    if not entries:
        return None
    return {
        "live": set(expand_dish_labels((l for l, kind in entries if kind == DISH_ARRAY), npol)),
        "known": set(expand_dish_labels((l for l, _ in entries), npol)),
    }


def cross_check(pdb_map: PdbMap, label_sets: dict) -> dict:
    """Compare the master map against a config's dish-input label sets.

    *label_sets* is :func:`kotekan_dish_labels` output.  The two sides
    deliberately use different sets:
      * ``missing_in_map``     — a **live** (ArrayDish) feed the map
        doesn't place, so nobody can find its breaker.  Dishes that are
        not on the correlator don't count: an unbuilt row is not a
        missing breaker.
      * ``unknown_to_kotekan`` — the map names a position kotekan has
        never heard of under any type; a stale row, or a typo that
        hides a real channel.  Wiring recorded for a dish that exists
        but is not connected yet is legitimate, not stale.
      * ``duplicate_labels``   — one dish input claimed by two channels;
        at most one can be right.
    """
    by_label: dict[str, list[PdbMapEntry]] = {}
    for entry in pdb_map.entries.values():
        by_label.setdefault(entry.dish_input, []).append(entry)
    duplicates = {
        label: sorted(e.address_label for e in entries)
        for label, entries in by_label.items() if len(entries) > 1
    }
    live = {str(label) for label in (label_sets or {}).get("live", ())}
    known = {str(label) for label in (label_sets or {}).get("known", ())} | live
    mapped = set(by_label)
    missing = sorted(live - mapped)
    unknown = sorted(mapped - known)
    return {
        "n_kotekan": len(live),
        "n_mapped": len(mapped),
        "n_matched": len(live & mapped),
        "missing_in_map": missing,
        "unknown_to_kotekan": unknown,
        "duplicate_labels": duplicates,
        "ok": bool(known) and not missing and not unknown
        and not duplicates,
    }


# --- power_db's wire conventions -----------------------------------------
#
# Shared by choco's PDB monitor and bffs's power source: a channel is
# addressed by (spi_bus, board, chip, channel), the chips of a bus form a
# daisy chain, and /channel_states reports the chain as one flat byte list.

def decode_out_bytes(raw) -> list[int]:
    """Per-chip OUT bytes from one bus's raw ``/channel_states`` buffer.

    Mirrors power_db's own daisy-chain decode (``spi_ops``): reverse the
    flat byte list, then every even index is a chip's OUT byte -- chip
    ``k`` of the chain, i.e. board ``k // 2``, chip ``'A'`` if ``k`` is
    even else ``'B'`` (:func:`board_chip`).  Each OUT bit ``c`` (0..7) is
    channel ``c``; 1 = powered.

    Verified against the live controller (2026-07-17): writing
    ``00000001`` to board 0 chip A moves exactly the last raw byte from
    0 to 1, i.e. chip ``k``'s OUT byte is ``raw[2N-1-2k]``.
    """
    resp = list(raw)
    resp.reverse()
    return [resp[i] for i in range(0, len(resp), 2)]


def chip_index(board: int, chip: str) -> int:
    """Position of (board, chip) in the daisy chain."""
    return board * 2 + (0 if chip == "A" else 1)


def board_chip(chip_num: int) -> tuple[int, str]:
    """The (board, chip) at daisy-chain position *chip_num*."""
    return chip_num // 2, ("A" if chip_num % 2 == 0 else "B")


def valid_channel_address(board, chip, channel) -> bool:
    """Whether (board, chip, channel) can name a channel at all."""
    return chip in ("A", "B") and 0 <= channel < 8 and board >= 0
