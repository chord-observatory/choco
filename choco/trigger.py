"""Baseband dump triggers from outside telescopes (no Flask).

An outside telescope that sees a burst asks for a baseband dump with
kotekan's own ``POST /baseband`` body.  The request reaches choco through
the site proxy, which has already checked the sender's address and token
and names the sender in a header.  This module is choco's part: who may
call (:func:`authorized`), what a request must look like
(:func:`parse_request`), and the record of what was asked
(:class:`TriggerLog`).  The route (``web.trigger_baseband``) forwards an
accepted request to the running nodes.

The body is parsed strictly and rebuilt from the parsed values; the
sender's bytes are never forwarded.  ``file_path`` is always choco's: a
sender's value is checked and then replaced, since kotekan joins it into
the path it writes.
"""

from __future__ import annotations

import hmac
import ipaddress
import json
import logging
import math
import re
import threading
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

from .observatory import KDM_S, REF_FREQ_MHZ
from .tracking import NAME_RE

logger = logging.getLogger(__name__)

#: Sent by the proxy with every trigger; the value is
#: ``baseband_trigger.secret``.  Not the proxy sign-in secret: this one
#: opens the trigger route and nothing else.
SECRET_HEADER = "X-Choco-Trigger-Secret"
#: Set by the proxy to the sender it authenticated (one of ``senders``).
SENDER_HEADER = "X-Choco-Trigger-Sender"

#: Larger bodies are refused unread.  kotekan's example is ~250 bytes.
MAX_BODY_BYTES = 2048

FIELDS = ("event_id", "start_unix_seconds", "start_unix_nano", "duration_nano",
          "dm", "dm_error", "file_path")
#: kotekan's optional fields: ``beamformed`` asks for the formed beams in
#: place of the inputs, ``beams`` for some of them (default all).
OPTIONAL_FIELDS = ("beamformed", "beams", "target", "ra_deg", "dec_deg")
#: choco's own fields: ``target`` names a tracking target and stands for
#: ``beamformed`` with the beam that is on it now; ``ra_deg`` and
#: ``dec_deg`` are the event's ICRS position in degrees, for the record
#: and the plot.  kotekan does not get them (:func:`kotekan_request`).
CHOCO_FIELDS = ("target", "ra_deg", "dec_deg")
#: The most beams one request may list.
MAX_BEAMS = 64

#: The sender of choco's own dumps (the pulsardumps job, through the
#: loopback route): never a name of ``senders``.  Their records are kept
#: apart: counted in ``scheduled_counts``, not on the pages nor in
#: ``/api/triggers``, and against ``max_scheduled_dumps`` of a target.
SCHEDULED_SENDER = "scheduled"

#: What becomes of a trigger: ``forwarded``, or why it was refused.
#: ``/metrics`` counts each from zero, so the first one after a start is
#: an increase and not a new series (a rule on ``increase()`` sees it).
RESULTS = ("forwarded", "malformed", "out_of_range", "unknown_sender",
           "outside_window", "duplicate", "too_soon", "daily_limit", "beam_limit", "no_beam")

DEFAULTS = {
    "peer": None,
    "secret": None,
    "senders": [],
    "groups": ["cx"],           # node groups a trigger is forwarded to
    "max_duration_s": 10.0,
    "max_dm": 10000.0,
    "max_dm_error": 5.0,        # widens the 150 MHz channel by up to 1.6 s
    "max_age_s": 120.0,         # how far in the past the start may be
    "max_ahead_s": 10.0,        # ... and in the future (clock error)
    "write_mb_s": 300.0,        # dumps of the beams: the backlog drains at this rate
    "max_backlog_gb": 145.0,    # ... and may not pass this
    "raw_write_mb_s": 300.0,    # a dump of the inputs is written at this rate
    "max_gb_per_day": 3000.0,   # both kinds, forwarded in the last 24 h
    "max_beam_dumps": 100,      # of one tracking beam's target, in the last 12 h
    "max_scheduled_dumps": 100, # ... and of choco's own dumps of it, counted apart
    "sweep_s_per_dm": 0.158,    # a dump of the inputs is read out for this per pc cm^-3
    "node_timeout_s": 2.0,
    # kotekan's dump geometry (config/chord/telescope.j2 and pathfinder.j2)
    "min_freq_mhz": 150.0,      # the lowest channel; the others follow at 0.1953125 MHz
    "channels": 7424,
    "beams": 16,
    "beam_frame_samples": 1024,
    "raw_frame_samples": 4096,
    "raw_bytes_per_sample": 128,
    "max_dump_samples": 292969,
}

#: Samples a second of one frequency channel (5.12 us each).
SAMPLE_RATE_HZ = 195312.5
#: Bytes of a sample of one beam: two polarizations, int8 real and imaginary.
BEAM_BYTES_PER_SAMPLE = 4
#: kotekan's BasebandMetadata, sent and written with every frame.
METADATA_BYTES = 96
DAY_S = 86400.0
#: ``max_beam_dumps`` counts over this: a target transits once a sidereal
#: day, so 12 h hold one transit and never a part of the one before.
NIGHT_S = 43200.0

_MIN_SECRET_LEN = 32
_NAME_RE = re.compile(r"[a-z0-9][a-z0-9_-]{0,31}")
_PATH_RE = re.compile(r"[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*")
_MAX_PATH_LEN = 128
_UINT64_MAX = 2 ** 64 - 1


class Refused(ValueError):
    """A request choco does not forward.  ``reason`` is a short fixed
    word for the record and the counter; the message is for the sender."""

    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


def parse_config(raw, proxy_secret: str | None = None) -> dict | None:
    """Validate the ``baseband_trigger`` block, or None when it is absent
    or names no peer (the default: the route answers 404).  Raises
    ``ValueError`` naming the problem, so a typo is a startup error."""
    if not raw or not raw.get("peer"):
        return None
    unknown = set(raw) - set(DEFAULTS)
    if unknown:
        raise ValueError(f"baseband_trigger: unknown key(s) {', '.join(sorted(map(str, unknown)))}")
    cfg = {**DEFAULTS, **raw}
    try:
        peer = ipaddress.ip_address(str(cfg["peer"]).strip())
    except ValueError:
        raise ValueError("baseband_trigger.peer must be the proxy's IP address "
                         f"as choco sees it, got {cfg['peer']!r}") from None
    if peer.is_loopback:
        raise ValueError("baseband_trigger.peer may not be loopback")
    secret = str(cfg["secret"] or "")
    if len(secret) < _MIN_SECRET_LEN:
        raise ValueError(f"baseband_trigger.secret must be at least {_MIN_SECRET_LEN} characters")
    if proxy_secret and hmac.compare_digest(secret, proxy_secret):
        raise ValueError("baseband_trigger.secret must differ from server.proxy_auth.secret: "
                         "that one signs people in")
    for key in ("senders", "groups"):
        names = cfg[key]
        if (not isinstance(names, list) or not names
                or not all(isinstance(n, str) and _NAME_RE.fullmatch(n) for n in names)):
            raise ValueError(f"baseband_trigger.{key} must be a list of names "
                             f"(lower case, digits, - and _), got {names!r}")
    if SCHEDULED_SENDER in cfg["senders"]:
        raise ValueError(f"baseband_trigger.senders may not name {SCHEDULED_SENDER!r}: "
                         "it is choco's own")
    out = {"peer": peer, "secret": secret,
           "senders": frozenset(cfg["senders"]), "groups": frozenset(cfg["groups"])}
    for key in ("max_duration_s", "max_dm", "max_dm_error", "max_age_s", "max_ahead_s",
                "node_timeout_s", "write_mb_s", "max_backlog_gb", "raw_write_mb_s",
                "max_gb_per_day", "min_freq_mhz"):
        value = cfg[key]
        if isinstance(value, bool) or not isinstance(value, (int, float)) \
                or not math.isfinite(value) or value <= 0:
            raise ValueError(f"baseband_trigger.{key} must be a positive number, got {value!r}")
        out[key] = float(value)
    value = cfg["sweep_s_per_dm"]
    if isinstance(value, bool) or not isinstance(value, (int, float)) \
            or not math.isfinite(value) or value < 0:
        raise ValueError(f"baseband_trigger.sweep_s_per_dm must be 0 or a positive number, "
                         f"got {value!r}")
    out["sweep_s_per_dm"] = float(value)
    for key in ("channels", "beams", "beam_frame_samples", "raw_frame_samples",
                "raw_bytes_per_sample", "max_dump_samples", "max_beam_dumps",
                "max_scheduled_dumps"):
        value = cfg[key]
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise ValueError(f"baseband_trigger.{key} must be a positive integer, got {value!r}")
        out[key] = value
    return out


def dump_bytes(cfg: dict, req: dict) -> int:
    """The bytes the nodes send for *req*, every node together.

    Each frequency's span is the duration widened by the delay between
    DM - ``dm_error`` and DM + ``dm_error`` at that frequency, as kotekan
    widens it, cut to ``max_dump_samples``, and sent in whole frames,
    padded, each with its metadata: a span of n samples touches at most
    n / frame + 1 of them.
    """
    duration = req["duration_nano"] * 1e-9
    widening = 2 * KDM_S * req["dm_error"]
    if req.get("beamformed"):
        frame = cfg["beam_frame_samples"]
        beams = min(len(req["beams"]), cfg["beams"]) if "beams" in req else cfg["beams"]
        frame_bytes = beams * (frame * BEAM_BYTES_PER_SAMPLE + METADATA_BYTES)
    else:
        frame = cfg["raw_frame_samples"]
        frame_bytes = frame * cfg["raw_bytes_per_sample"] + METADATA_BYTES
    frames = 0
    for i in range(cfg["channels"]):
        freq = cfg["min_freq_mhz"] + i * SAMPLE_RATE_HZ * 1e-6
        span = duration + widening * abs(freq ** -2 - REF_FREQ_MHZ ** -2)
        samples = min(math.ceil(span * SAMPLE_RATE_HZ) + 1, cfg["max_dump_samples"])
        frames += -(-samples // frame) + 1
    return frames * frame_bytes


def beam_targets(cfg: dict, req: dict, held) -> list[str]:
    """Whose dumps *req* counts as: the target of each beam it asks for,
    from the tracking job's *held* (its state's ``beams``: ``{name:
    {"slot": n}}``), or ``beam n`` for a beam without one.  By target
    because a night gives one beam number to several.  Empty for a dump
    of the inputs."""
    if not req.get("beamformed"):
        return []
    names = {slot: name for name, slot in held_slots(cfg, held).items()}
    return [names.get(n, f"beam {n}") for n in req.get("beams", range(cfg["beams"]))]


def held_slots(cfg: dict, held) -> dict[str, int]:
    """The beam number of each name in the tracking job's *held* (its
    state's ``beams``), for those that have one of kotekan's beams."""
    if not isinstance(held, dict):
        return {}
    return {name: b["slot"] for name, b in held.items()
            if isinstance(b, dict) and isinstance(b.get("slot"), int)
            and not isinstance(b["slot"], bool) and 0 <= b["slot"] < cfg["beams"]}


def kotekan_request(req: dict) -> dict:
    """*req* as kotekan's ``POST /baseband`` takes it: without choco's
    own fields."""
    return {k: v for k, v in req.items() if k not in CHOCO_FIELDS}


def authorized(cfg: dict, remote_addr: str | None, supplied: str | None) -> bool:
    """Whether a request comes from the proxy: its address *and* the
    trigger secret."""
    try:
        peer = ipaddress.ip_address(remote_addr or "")
    except ValueError:
        return False
    if peer.version == 6 and peer.ipv4_mapped is not None:
        peer = peer.ipv4_mapped      # a dual-stack bind, as auth.peer_address
    return peer == cfg["peer"] and bool(supplied) and hmac.compare_digest(
        supplied.encode("latin-1", "replace"), cfg["secret"].encode())


def _no_duplicates(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"duplicate key {key!r}")
        out[key] = value
    return out


def _no_constants(name):
    raise ValueError(f"{name} is not a number")


def _integer(body: dict, key: str, low: int, high: int) -> int:
    value = body[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise Refused("malformed", f"{key} must be an integer")
    if not low <= value <= high:
        raise Refused("out_of_range", f"{key} must be between {low} and {high}")
    return value


def _number(body: dict, key: str, low: float, high: float) -> float:
    value = body[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise Refused("malformed", f"{key} must be a number")
    try:
        value = float(value)
    except OverflowError:
        value = math.inf
    if not low <= value <= high:        # also refuses an infinity
        raise Refused("out_of_range", f"{key} must be between {low:g} and {high:g}")
    return value


def parse_request(data: bytes, cfg: dict, sender: str, now: float,
                  scheduled: bool = False, held=None) -> dict:
    """The request to forward, rebuilt from *data*, or :class:`Refused`.

    Exactly kotekan's seven fields, each of its type and inside the
    configured limits, and optionally ``beamformed`` (true or false) and
    with it ``beams`` (distinct beam numbers, at most ``MAX_BEAMS``); the
    start inside the window around *now* (kotekan reads a negative start
    as "now", which a relayed trigger never means).  ``target`` in place
    of ``beams`` names a tracking target: the request becomes one for the
    beam that the tracking job's *held* (its state's ``beams``) has on it,
    or is refused as ``no_beam``.  ``ra_deg`` with ``dec_deg`` is the
    event's ICRS position, kept with the request and not sent to kotekan
    (:func:`kotekan_request`).  ``file_path`` becomes ``<sender>/YYYY/MM/DD/event_<id>``
    from the start time.  A dump larger than choco would ever forward
    (:func:`dump_bytes` past ``max_gb_per_day``, or for the beams
    ``max_backlog_gb``) is ``out_of_range``.  *scheduled* is choco's own
    request: the sender is ``SCHEDULED_SENDER``, and it must ask for one
    beam.
    """
    if scheduled:
        sender = SCHEDULED_SENDER
    elif sender not in cfg["senders"]:
        raise Refused("unknown_sender", "unknown sender")
    if len(data) > MAX_BODY_BYTES:
        raise Refused("malformed", "body too large")
    try:
        body = json.loads(data.decode("utf-8"), object_pairs_hook=_no_duplicates,
                          parse_constant=_no_constants)
    except (ValueError, RecursionError) as e:
        raise Refused("malformed", f"not valid JSON: {e}") from None
    if not isinstance(body, dict) or not set(FIELDS) <= set(body) <= set(FIELDS + OPTIONAL_FIELDS):
        raise Refused("malformed", f"the body must be an object with exactly: {', '.join(FIELDS)}; "
                                   f"and optionally {', '.join(OPTIONAL_FIELDS)}")

    event_id = _integer(body, "event_id", 1, _UINT64_MAX)
    seconds = _integer(body, "start_unix_seconds", 0, 2 ** 62)
    nano = _integer(body, "start_unix_nano", 0, 999_999_999)
    duration = _integer(body, "duration_nano", 1, int(cfg["max_duration_s"] * 1e9))
    dm = _number(body, "dm", 0.0, cfg["max_dm"])
    dm_error = _number(body, "dm_error", 0.0, cfg["max_dm_error"])
    path = body["file_path"]
    if not isinstance(path, str) or len(path) > _MAX_PATH_LEN or not _PATH_RE.fullmatch(path):
        raise Refused("malformed", "file_path must be plain names (letters, digits, - and _) "
                                   "separated by /")

    target = body.get("target")
    beamformed = body.get("beamformed", target is not None)
    if not isinstance(beamformed, bool):
        raise Refused("malformed", "beamformed must be true or false")
    beams = body.get("beams")
    if "target" in body:
        if not isinstance(target, str) or not NAME_RE.match(target):
            raise Refused("malformed", "target must be the name of a tracking target")
        if not beamformed or beams is not None:
            raise Refused("malformed", "target stands for beamformed and beams: send neither")
    elif beams is not None:
        if not beamformed:
            raise Refused("malformed", "beams needs beamformed")
        if not isinstance(beams, list) or not 1 <= len(beams) <= MAX_BEAMS:
            raise Refused("malformed", f"beams must be a list of 1 to {MAX_BEAMS} beam numbers")
        beams = [_integer({"beams": b}, "beams", 0, cfg["beams"] - 1) for b in beams]
        if len(set(beams)) != len(beams):
            raise Refused("malformed", "beams names a beam twice")

    position = None
    if "ra_deg" in body or "dec_deg" in body:
        if not ("ra_deg" in body and "dec_deg" in body):
            raise Refused("malformed", "ra_deg and dec_deg go together")
        position = (_number(body, "ra_deg", 0.0, 360.0), _number(body, "dec_deg", -90.0, 90.0))

    if target is not None:
        slot = held_slots(cfg, held).get(target)
        if slot is None:
            raise Refused("no_beam", f"no tracking beam is on {target} now")
        beams = [slot]
    if scheduled and (beams is None or len(beams) != 1):
        raise Refused("malformed", "a scheduled dump is of one beam")

    start = seconds + nano / 1e9
    if not now - cfg["max_age_s"] <= start <= now + cfg["max_ahead_s"]:
        raise Refused("outside_window",
                      f"start is {now - start:+.1f} s before now; accepted from "
                      f"{cfg['max_age_s']:g} s in the past to {cfg['max_ahead_s']:g} s ahead")
    day = datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y/%m/%d")
    req = {"event_id": event_id, "start_unix_seconds": seconds, "start_unix_nano": nano,
           "duration_nano": duration, "dm": dm, "dm_error": dm_error,
           "file_path": f"{sender}/{day}/event_{event_id}"}
    if beamformed:
        req["beamformed"] = True
    if beams is not None:
        req["beams"] = sorted(beams)
    if target is not None:
        req["target"] = target
    if position is not None:
        req["ra_deg"], req["dec_deg"] = position
    size_gb = dump_bytes(cfg, req) / 1e9
    limit_gb = min(cfg["max_gb_per_day"], cfg["max_backlog_gb"] if beamformed else math.inf)
    if size_gb > limit_gb:
        raise Refused("out_of_range", f"the dump is {size_gb:.0f} GB, more than the "
                                      f"{limit_gb:g} GB choco forwards at one time")
    return req


class TriggerLog:
    """The record of every trigger: one JSON object per line, appended.

    It is also the memory of which ``event_id`` were forwarded and of
    the data budget (:meth:`claim`), read back at start so a restart
    does not let a repeat or a burst through, and the counts ``/metrics``
    shows (since this process started, one for each of ``RESULTS``;
    choco's own dumps, of ``SCHEDULED_SENDER``, in ``scheduled_counts``).
    The ``event_id`` alone, whoever sent it: kotekan's receiver
    names an event's files by it and appends to a file that exists.
    ``recent`` is the newest records in brief (:func:`summarize`), for
    the Triggered dumps page, and ``forwards`` every forwarded event's by
    ``event_id``, what ``/files`` matches the dumps to: a line with every
    node's reply runs to 0.7 MB, so no page reads the file.
    """

    def __init__(self, path: Path):
        self.path = Path(path)
        self.counts: dict[str, int] = dict.fromkeys(RESULTS, 0)
        self.scheduled_counts: dict[str, int] = dict.fromkeys(RESULTS, 0)
        self._forwarded: set[int] = set()
        self.recent: deque[dict] = deque(maxlen=RECENT_RECORDS)
        self.forwards: dict[int, dict] = {}
        self._busy_until = -math.inf        # of the last dump of the inputs
        self._backlog = 0.0                 # bytes not yet written ...
        self._backlog_at = -math.inf        # ... at this time
        self._sent: deque[tuple[float, int]] = deque()   # (unix, bytes) of each forward
        self._dumps: dict[str, deque[float]] = {}        # target -> unix of its beam dumps
        self._scheduled: dict[str, deque[float]] = {}    # ... and of choco's own
        self._lock = threading.Lock()
        try:
            with open(self.path) as f:
                for line in f:
                    try:
                        rec = json.loads(line)
                    except ValueError:
                        continue
                    if not isinstance(rec, dict):
                        continue
                    self._remember(rec)
                    if rec.get("result") == "forwarded":
                        self._forwarded.add(rec.get("event_id"))
                        self._restore_budget(rec)
        except OSError:
            pass

    def _restore_budget(self, rec: dict) -> None:
        busy_until = rec.get("busy_until")
        if isinstance(busy_until, (int, float)):
            self._busy_until = max(self._busy_until, busy_until)
        unix = summarize(rec)["unix"]
        targets = rec.get("targets")
        if unix is not None and isinstance(targets, list):
            dumps = self._scheduled if rec.get("sender") == SCHEDULED_SENDER else self._dumps
            for name in targets:
                dumps.setdefault(str(name), deque()).append(unix)
        size, backlog = rec.get("bytes"), rec.get("backlog_bytes")
        if unix is None or not isinstance(size, int):
            return
        self._sent.append((unix, size))
        if isinstance(backlog, (int, float)) and unix >= self._backlog_at:
            self._backlog, self._backlog_at = float(backlog), unix

    def claim(self, event_id: int, now: float, cfg: dict, size: int, raw: bool,
              dm: float, targets=(), scheduled: bool = False) -> tuple[str | None, dict]:
        """Mark *event_id*, a dump of *size* bytes, as forwarded at *now*,
        or say why not and in how many seconds to try again.

        - ``duplicate``: it already was.
        - ``too_soon``: a dump of the beams that would take their backlog
          (forwarded, draining at ``write_mb_s``) past
          ``max_backlog_gb``.  A dump of the inputs while the last one is
          still read out (``sweep_s_per_dm`` per unit of its DM) or
          written (at ``raw_write_mb_s``): a node reads out one at a time
          and holds 1.3 of them.  The two kinds have their own buffers,
          so neither waits for the other.
        - ``daily_limit``: both kinds together past ``max_gb_per_day`` in
          the last 24 h.
        - ``beam_limit``: a dump of the beams for which one of *targets*
          (:func:`beam_targets`) has had ``max_beam_dumps`` in the last
          12 h (``NIGHT_S``).  A *scheduled* dump counts against
          ``max_scheduled_dumps`` and only with the other scheduled ones,
          so choco's own dumps never use up a telescope's.

        On success the second value holds the fields for the
        ``forwarded`` record, from which a restart reads the budget back;
        on refusal, ``retry_after_s``.  Claimed before the nodes are
        asked, so a trigger that arrives while the first is still going
        out is refused too.
        """
        rate = cfg["write_mb_s"] * 1e6
        counted = self._scheduled if scheduled else self._dumps
        limit = cfg["max_scheduled_dumps" if scheduled else "max_beam_dumps"]
        with self._lock:
            if event_id in self._forwarded:
                return "duplicate", {}
            waits = []
            for name in targets:
                dumps = counted.setdefault(name, deque())
                while dumps and dumps[0] <= now - NIGHT_S:
                    dumps.popleft()
                if len(dumps) >= limit:
                    waits.append(dumps[-limit] + NIGHT_S - now)
            if waits:
                return "beam_limit", {"retry_after_s": max(waits)}
            backlog = max(0.0, self._backlog - rate * max(0.0, now - self._backlog_at))
            if raw and now < self._busy_until:
                return "too_soon", {"retry_after_s": self._busy_until - now}
            excess = backlog + size - cfg["max_backlog_gb"] * 1e9
            if not raw and excess > 0:
                return "too_soon", {"retry_after_s": excess / rate}
            while self._sent and self._sent[0][0] <= now - DAY_S:
                self._sent.popleft()
            excess = sum(s for _, s in self._sent) + size - cfg["max_gb_per_day"] * 1e9
            if excess > 0:
                for unix, sent in self._sent:
                    excess -= sent
                    if excess <= 0:
                        return "daily_limit", {"retry_after_s": unix + DAY_S - now}
                return "daily_limit", {"retry_after_s": DAY_S}      # larger than a day's limit
            self._forwarded.add(event_id)
            self._sent.append((now, size))
            fields = {"bytes": size}
            for name in targets:
                counted[name].append(now)
            if targets:
                fields["targets"] = list(targets)
            if raw:
                self._busy_until = (now + cfg["sweep_s_per_dm"] * dm
                                    + size / (cfg["raw_write_mb_s"] * 1e6))
                fields["busy_until"] = round(self._busy_until, 3)
            else:
                self._backlog, self._backlog_at = backlog + size, now
                fields["backlog_bytes"] = round(self._backlog)
            return None, fields

    def _remember(self, rec: dict) -> None:
        if rec.get("sender") == SCHEDULED_SENDER:
            return
        summary = summarize(rec)
        self.recent.append(summary)
        if summary["result"] == "forwarded" and summary["event_id"] is not None:
            self.forwards[summary["event_id"]] = summary

    def record(self, result: str, **fields) -> None:
        """Append one line and count *result* (``forwarded`` or a
        :class:`Refused` reason).  A record that cannot be written is
        logged, never raised: the trigger matters more than its line."""
        rec = {"time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
               "result": result, **fields}
        with self._lock:
            counts = (self.scheduled_counts if fields.get("sender") == SCHEDULED_SENDER
                      else self.counts)
            counts[result] = counts.get(result, 0) + 1
            self._remember(rec)
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                with open(self.path, "a") as f:
                    f.write(json.dumps(rec, sort_keys=True) + "\n")
            except OSError as e:
                logger.error(f"baseband trigger record not written to {self.path}: {e}")


#: Records kept in memory for the Triggered dumps page's list, newest last.
RECENT_RECORDS = 100


def summarize(rec: dict) -> dict:
    """One record in brief, for the pages and the dumpplot job: when
    (``unix``), by whom, the ``event_id`` and ``result``, the request's
    start (``start_unix``, at 400 MHz), DM, DM error and length, the
    nodes ``asked`` (None when none were) and the ``answered`` that named
    files, and the ``files`` they named (each reply is kotekan's, an
    entry per frequency it will send; of a beam dump, the frequencies:
    the receiver writes them into fewer files), whether it asked for the
    ``beamformed`` dump and its ``beams`` (None for all), the ``target``
    it named, and the event's ``ra_deg`` and ``dec_deg`` (ICRS).  A field
    the record lacks or has in an odd form is None."""
    try:
        unix = datetime.fromisoformat(rec.get("time")).timestamp()
    except (TypeError, ValueError):
        unix = None
    event_id = rec.get("event_id")
    request = rec.get("request") if isinstance(rec.get("request"), dict) else {}
    nodes = rec.get("nodes") if isinstance(rec.get("nodes"), dict) else None
    replies = [r for r in (nodes or {}).values() if isinstance(r, dict)]
    dm, duration = request.get("dm"), request.get("duration_nano")
    dm_error = request.get("dm_error")
    beams = request.get("beams")
    target, ra, dec = (request.get(k) for k in CHOCO_FIELDS)
    seconds, nano = request.get("start_unix_seconds"), request.get("start_unix_nano")

    def number(x):
        return isinstance(x, (int, float)) and not isinstance(x, bool)

    def integer(x):
        return isinstance(x, int) and not isinstance(x, bool)
    return {
        "unix": unix,
        "sender": rec.get("sender") if isinstance(rec.get("sender"), str) else None,
        "event_id": event_id if integer(event_id) else None,
        "result": rec.get("result") if isinstance(rec.get("result"), str) else "?",
        "start_unix": seconds + nano / 1e9 if integer(seconds) and integer(nano) else None,
        "dm": float(dm) if number(dm) else None,
        "dm_error": float(dm_error) if number(dm_error) else None,
        "duration_s": duration / 1e9 if integer(duration) else None,
        "asked": len(nodes) if nodes is not None else None,
        "answered": sum(1 for r in replies if r),
        "files": sum(len(r) for r in replies),
        "beamformed": request.get("beamformed") is True,
        "beams": beams if isinstance(beams, list) and all(map(integer, beams)) else None,
        "target": target if isinstance(target, str) else None,
        "ra_deg": float(ra) if number(ra) and number(dec) else None,
        "dec_deg": float(dec) if number(ra) and number(dec) else None,
    }
