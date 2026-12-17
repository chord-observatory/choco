"""The instrument page: the signal path from the feeds to the files.

What it is drawn from, all read-only:

- the wiring table (``wiring.csv``): which switch port carries which CRS
  crate slot, and which switch port feeds which X-engine node's NIC port.
  Nothing on the network reports this, so it is kept by hand, like
  ``pdb_map.csv``, and checked against the live packet rates;
- kotekan's own config: ``dish_inputs`` and ``crs_board_remap`` place
  every feed on a board (``board_layout``), and ``missing_source_ids``
  names the boards expected to be silent;
- the devices (:mod:`choco.devices` has each reader), polled by
  :class:`InstrumentMonitor` every few seconds while the page is watched:
  each node's kotekan ``/metrics`` (the DPDK NIC counters), the F-engine
  -> X-engine switch over SNMP and, given a read-only account, the
  Arista's eAPI (``show`` commands only); the CRS boards come from
  choco's own fpga_master monitor (:func:`board_state`);
- at most every ``SLOW_EVERY_S``, the slower sources: every host's
  node_exporter (reachability, network rates, and on the transfer host
  the transfer job's textfile series), the rack PDU over SNMP, and over
  eAPI the switch's error counters, PHY (signal, FEC) and optics;
- the dish supply through its exporter (``/metrics?target=``): the
  supply's SCPI socket takes very few sessions, so the exporter holds the
  one and serves Prometheus and choco from it, live;
- Prometheus, on the same cadence, only for the Arista until choco has
  its eAPI account (the switch monitor's ``switch_interface_*``).

Two switches: the Dell (ports ``etpN``, ``etpNa``-``d``) carries the CRS
boards' data to the X-engines and the X-engines' products out again; the
Arista (ports ``EthernetN/M``) takes the products on to the receivers.
Their port names differ, so one table holds both.

This module holds the wiring table, the monitor, and what the readings
mean (:func:`overview`, the page's model).  :mod:`choco.flowchart` places
it on the page.
"""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import gevent

from .devices import (NODE_EXPORTER_PARAMS, NODE_EXPORTER_PORT, parse_nic_metrics,
                      parse_node_exporter, parse_supply, parse_switch, parse_switch_slow, PduSnmp,
                      Rates, _short_host, SUPPLY_TIMEOUT_S, _SWITCH_CMDS, _SWITCH_QUERIES,
                      _SWITCH_SLOW_CMDS, SwitchEapi, SwitchSnmp)
from .dishlabels import dish_table, find_key, PLACEHOLDER_LABEL
from .http import fetch
from .monitor import PolledMonitor
from .pdbmap import numbered_csv

logger = logging.getLogger(__name__)

DEFAULT_WIRING_FILENAME = "wiring.csv"

_PORT_RE = re.compile(r"^(Ethernet\d{1,2}(/\d)?|etp\d{1,2}[a-d]?)$")

_NODE_RE = re.compile(r"^[a-z][a-z0-9-]{0,62}$")

#: Below this many packets per second a link counts as carrying nothing.
#: A healthy board port carries about 1.5 Mpps, a node port about 0.4 Mpps.
IDLE_PPS = 1000.0

#: A NIC that misses or drops more than this share of its packets is
#: flagged.  Healthy ports miss a few packets per second out of 1.5 Mpps
#: (about 1e-5), which costs nothing in the files.
DROP_FRACTION = 1e-4

#: Switch out-port and node NIC rates further apart than this are flagged.
#: The Dell refreshes its counters every 3-7 s, so a rate over
#: ``SNMP_WINDOW_S`` is good to about 12 %.
RATE_MISMATCH = 0.15

#: The switch monitor polls every 30 s; older than this, its numbers are stale.
SWITCH_STALE_S = 180.0

#: The page asks for a poll this often while it is open; the background
#: loop (``InstrumentMonitor.INTERVAL_S``) keeps the header badge fresh.
PAGE_POLL_S = 5.0

#: The slow sources (node_exporter, the PDU, the switch's PHY and optics,
#: Prometheus) are read at most this often.
SLOW_EVERY_S = 30.0

#: fpga_master samples every board about every 11 s; a board whose newest
#: sample is older than this is not being read.
BOARD_STALE_S = 90.0

#: FPGA core temperature (°C): the warning and critical lines of the
#: FPGACoreTemperature alerts.
CORE_TEMP_WARN_C = 75.0

CORE_TEMP_BAD_C = 85.0

#: The thresholds of chord-sysops' KotekanVisTransfer* alerts, so the card
#: and Grafana agree: failing at two runs in a row, stale when idle with
#: no success for 2 h, long when one run has gone 12 h (a baseband dump
#: takes hours).
TRANSFER_FAILING = 2

TRANSFER_STALE_S = 2 * 3600

TRANSFER_LONG_S = 12 * 3600


# --- The wiring table, and the boards from kotekan's config --------------------


def port_key(name: str) -> tuple:
    """Sort key for switch interface names: Ethernet2/1 before Ethernet10/1."""
    return tuple(int(p) if p.isdigit() else p for p in re.split(r"(\d+)", name))


@dataclass(frozen=True)
class WiringRow:
    """One switch port: a crate slot (board side; ``slot_unknown`` when it
    receives a board and nobody has recorded which), an X-engine's DPDK NIC
    port, or (``node`` without ``nic_port``) any other device by name."""

    switch_port: str
    crate_slot: int | None = None
    node: str | None = None
    nic_port: int | None = None
    notes: str = ""
    slot_unknown: bool = False
    #: The port at the other end, for a link between the two switches.
    peer_port: str = ""

    @property
    def is_board(self) -> bool:
        return self.crate_slot is not None or self.slot_unknown

    @property
    def is_nic(self) -> bool:
        return self.node is not None and self.nic_port is not None

    @property
    def role(self) -> str:
        if self.is_board:
            return f"crate slot {'?' if self.slot_unknown else self.crate_slot}"
        return f"{self.node} port {self.nic_port}" if self.is_nic else self.node or ""


@dataclass
class Wiring:
    rows: list[WiringRow]
    errors: list[str]
    path: str | None = None
    mtime: float | None = None

    def by_slot(self) -> dict[int, WiringRow]:
        return {r.crate_slot: r for r in self.rows if r.crate_slot is not None}

    def by_port(self) -> dict[str, WiringRow]:
        return {r.switch_port: r for r in self.rows}


def parse_wiring(text: str) -> tuple[list[WiringRow], list[str]]:
    """Rows and per-line errors.  A bad row is reported and skipped, so
    one typo costs one link, not the table."""
    rows: list[WiringRow] = []
    errors: list[str] = []
    linenos, reader = numbered_csv(text)
    need = {"switch_port", "crate_slot", "node", "nic_port"}
    if not reader.fieldnames or not need <= {f.strip() for f in reader.fieldnames}:
        return [], [f"header must name {', '.join(sorted(need))} (and optionally notes, peer_port)"]
    seen_port: set[str] = set()
    seen_slot: set[int] = set()
    seen_nic: set[tuple[str, int]] = set()
    for n, raw in zip(linenos[1:], reader):
        row = {(k or "").strip(): (v or "").strip() for k, v in raw.items()}
        port, slot, node, nic = (row.get(k, "") for k in ("switch_port", "crate_slot", "node", "nic_port"))
        where = f"line {n}"
        if not _PORT_RE.match(port):
            errors.append(f"{where}: switch_port {port!r} is not EthernetN/M or etpN")
            continue
        if port in seen_port:
            errors.append(f"{where}: {port} is listed twice")
            continue
        if slot and (node or nic):
            errors.append(f"{where}: {port} names both a crate slot and a node")
            continue
        entry = None
        if slot == "?":
            entry = WiringRow(port, slot_unknown=True, notes=row.get("notes", ""))
        elif slot:
            if not slot.isdigit() or not 1 <= int(slot) <= 16:
                errors.append(f"{where}: crate_slot {slot!r} is not 1-16")
                continue
            if int(slot) in seen_slot:
                errors.append(f"{where}: crate slot {slot} is listed twice")
                continue
            seen_slot.add(int(slot))
            entry = WiringRow(port, crate_slot=int(slot), notes=row.get("notes", ""))
        elif node:
            if not _NODE_RE.match(node) or nic not in ("0", "1", ""):
                errors.append(f"{where}: node {node!r} / nic_port {nic!r} is not a node name and 0, 1 or nothing")
                continue
            if not nic:
                seen_port.add(port)
                rows.append(WiringRow(port, node=node, notes=row.get("notes", ""), peer_port=row.get("peer_port", "")))
                continue
            if (node, int(nic)) in seen_nic:
                errors.append(f"{where}: {node} port {nic} is listed twice")
                continue
            seen_nic.add((node, int(nic)))
            entry = WiringRow(port, node=node, nic_port=int(nic), notes=row.get("notes", ""))
        else:
            errors.append(f"{where}: {port} names neither a crate slot nor a node")
            continue
        seen_port.add(port)
        rows.append(entry)
    return rows, errors


class WiringFile:
    """The table on disk, re-read when its mtime changes."""

    def __init__(self, path):
        self.path = Path(path) if path else None
        self._cached: Wiring | None = None

    def get(self) -> Wiring:
        if self.path is None:
            return Wiring([], ["no wiring file configured"])
        try:
            mtime = self.path.stat().st_mtime
        except OSError as e:
            return Wiring([], [f"{self.path}: {e.strerror or e}"], str(self.path))
        if self._cached is None or self._cached.mtime != mtime:
            try:
                text = self.path.read_text()
            except OSError as e:
                return Wiring([], [f"{self.path}: {e.strerror or e}"], str(self.path))
            rows, errors = parse_wiring(text)
            self._cached = Wiring(rows, errors, str(self.path), mtime)
        return self._cached


def board_layout(config) -> tuple[list[dict], str | None]:
    """Each CRS board and the feeds on its ADCs, from a rendered X-engine
    config, in crate-slot order; or ``([], reason)``.

    The element axis is ``[P][D]``: output slot *i* of ``crs_board_remap``
    holds polarization ``i // (n_boards / n_pol)`` of dish group ``i % (n_boards
    / n_pol)``, and takes the board whose source_id is ``crs_board_remap[i]``
    (crate slot = source_id + 1).  ADC *k* of that board carries dish
    ``group * per_board + k``.
    """
    try:
        table = dish_table(config)
    except ValueError as e:
        return [], str(e)
    if table is None:
        return [], "the X-engine config has no dish_inputs table"
    labels, kinds, npol = table
    remap = find_key(config, "crs_board_remap")
    if not isinstance(remap, list) or not remap or not all(isinstance(s, int) for s in remap):
        return [], "the X-engine config has no crs_board_remap"
    nboard = len(remap)
    if nboard % npol or len(labels) % (nboard // npol):
        return [], f"{len(labels)} dishes and {npol} polarizations do not fill {nboard} boards"
    groups = nboard // npol
    per_board = len(labels) // groups
    silent = find_key(config, "missing_source_ids") or []
    silent = {s for s in silent if isinstance(s, int)}
    pols = "XY" if npol == 2 else [str(p) for p in range(npol)]
    boards = []
    for i, source_id in enumerate(remap):
        pol, group = divmod(i, groups)
        dishes = labels[group * per_board:(group + 1) * per_board]
        dkinds = kinds[group * per_board:(group + 1) * per_board]
        boards.append({
            "slot": source_id + 1,
            "source_id": source_id,
            "pol": pols[pol],
            "group": group,
            "feeds": [{"adc": k, "dish": d, "label": f"{d}{pols[pol]}" if d != PLACEHOLDER_LABEL else None,
                       "kind": kind}
                      for k, (d, kind) in enumerate(zip(dishes, dkinds))],
            "silent_expected": source_id in silent,
        })
    boards.sort(key=lambda b: b["slot"])
    return boards, None


# --- The monitor ---------------------------------------------------------------


class InstrumentMonitor(PolledMonitor):
    """Reads the X-engine NICs from kotekan, the F-engine -> X-engine switch
    over SNMP (*switch_snmp*), the Arista from its eAPI (with an account,
    else Prometheus), each host's node_exporter, the rack PDU
    over SNMP (*pdu*, a :class:`PduSnmp`) and the dish supply through its
    exporter (*supply*: ``(exporter URL, target)``).

    *nodes* returns ``[(short name, kotekan base URL)]``, read at each
    poll; their hosts, and *transfer_host* (the host that runs the
    acquisitions' transfer), are the node_exporters read.  ``health`` is the
    signal path's: ``ok`` when kotekan, the switch and Prometheus (where
    used) answer and the switch numbers are fresh, ``degraded`` when one
    does not or a wired link is down, ``down`` when nothing answers.
    node_exporter, the PDU and the supply are reported in ``sources`` but
    judged by their own pages (the PDU and the supply have their badges).
    """

    INTERVAL_S = 30

    def __init__(self, url: str | None, switch_instance: str | None = None,
                 wiring: WiringFile | None = None, timeout: float = 5.0,
                 nodes=None, switch_eapi: SwitchEapi | None = None,
                 pdu: PduSnmp | None = None, transfer_host: str | None = None,
                 supply: tuple[str, str] | None = None,
                 switch_snmp: SwitchSnmp | None = None):
        self.url = (url or "").rstrip("/") or None
        self.switch_instance = switch_instance or None
        self.wiring = wiring or WiringFile(None)
        self.timeout = float(timeout)
        self.nodes = nodes or (lambda: [])
        self.eapi = switch_eapi
        self.snmp = switch_snmp
        self.pdu = pdu
        self.supply = supply
        self.transfer_host = transfer_host or None
        self.switch: dict[str, dict] = {}
        self.nics: dict[tuple[str, int], dict] = {}
        self.psu: dict | None = None
        self.devices: dict = {}
        self.switch_monitor: dict = {}
        self.transfer: dict | None = None
        self.sources: dict[str, dict] = {}
        self.problems: list[str] = []
        self.last_seen: float | None = None
        self._prom_switch: dict[str, dict] = {}
        self._eapi_slow: dict[str, dict] = {}
        self._snmp_switch: dict[str, dict] = {}
        self._slow_at: float | None = None
        self._rates = Rates()
        self._busy = False
        super().__init__()

    @property
    def configured(self) -> bool:
        return (bool(self.url) or self.eapi is not None or self.pdu is not None or bool(self.transfer_host)
                or self.supply is not None or self.snmp is not None)

    # host/port for the strip's tooltip, like the other monitors
    @property
    def host(self) -> str | None:
        return urlsplit(self.url).hostname if self.url else None

    @property
    def port(self) -> int | None:
        return urlsplit(self.url).port if self.url else None

    def _query(self, expr: str) -> list[dict]:
        resp = fetch("GET", f"{self.url}/api/v1/query", params={"query": expr},
                     timeout=self.timeout)
        body = resp.json()
        if body.get("status") != "success":
            raise ValueError(f"Prometheus: {body.get('error') or body.get('status')}")
        return body["data"]["result"]

    def poll_once(self) -> None:
        # two watchers' polls, or a watcher's and the loop's, never overlap
        if self._busy:
            return
        self._busy = True
        try:
            self._poll()
        finally:
            self._busy = False

    def _poll(self) -> None:
        now = self.last_polled = time.time()
        if not self.configured:
            self.health, self.error = "unconfigured", "no instrument source configured"
            return
        sources = {}
        nics, kotekan = self._poll_nics()
        if kotekan:
            sources["kotekan"] = kotekan
        slow = self._slow_at is None or now - self._slow_at >= SLOW_EVERY_S
        direct = None
        if self.eapi is not None:
            try:
                direct = parse_switch(self.eapi.run(_SWITCH_CMDS), self._rates, time.time())
                if slow:
                    self._eapi_slow = parse_switch_slow(self.eapi.run(_SWITCH_SLOW_CMDS), self._rates, time.time())
                for name, fields in self._eapi_slow.items():
                    direct.setdefault(name, {}).update(fields)
                sources["switch"] = {"ok": True, "via": "eAPI"}
            except (OSError, ValueError, KeyError, TypeError) as e:
                sources["switch"] = {"ok": False, "via": "eAPI", "error": f"switch eAPI: {e}"}
        if self.snmp is not None:
            try:
                self._snmp_switch = self.snmp.read(slow)
                sources["switch_snmp"] = {"ok": True, "via": "SNMP"}
            except OSError as e:
                self._snmp_switch = {}
                sources["switch_snmp"] = {"ok": False, "via": "SNMP", "error": f"switch {self.snmp.host}: {e}"}
        if slow:
            sources.update(self._poll_slow())
            self._slow_at = now
        else:
            sources.update({k: v for k, v in self.sources.items()
                            if k in ("prometheus", "node_exporter", "pdu", "supply")})
        switch = {k: dict(v) for k, v in self._prom_switch.items()} if direct is None else {}
        for name, fields in (direct or {}).items():
            switch.setdefault(name, {}).update(fields)
        switch.update(self._snmp_switch)
        self.switch, self.nics, self.sources = switch, nics, sources
        if any(src.get("ok") for src in sources.values()):
            self.last_seen = now
        self.problems = link_problems(self.wiring.get(), switch, nics)
        path = {k: v for k, v in sources.items() if k in ("kotekan", "switch", "switch_snmp", "prometheus")}
        errors = [src["error"] for src in path.values() if not src.get("ok")]
        mon = self.switch_monitor
        age = now - mon["last_success"] if mon.get("last_success") else None
        if self.url and direct is None and not errors and (not mon.get("up") or age is None or age > SWITCH_STALE_S):
            errors.append("the switch monitor is down" if not mon.get("up") else
                          "the switch monitor has not polled the switch for " +
                          (f"{age / 60:.0f} min" if age is not None else "ever"))
        if not any(src.get("ok") for src in (path or sources).values()):
            self.health, self.error = "down", "; ".join(errors) or "no source answered"
        elif errors or self.problems:
            self.health, self.error = "degraded", (errors or self.problems)[0]
        else:
            self.health, self.error = "ok", None

    def _poll_nics(self) -> tuple[dict, dict | None]:
        """Every node's kotekan ``/metrics`` at once; the NIC rows and the
        source's state (None without nodes)."""
        nodes = list(self.nodes())
        if not nodes:
            return {}, None

        def get(base):
            try:
                return fetch("GET", f"{base}/metrics", timeout=self.timeout).text
            except OSError:
                return None
        jobs = [gevent.spawn(get, base) for _, base in nodes]
        gevent.joinall(jobs, timeout=self.timeout + 1)
        nics: dict[tuple[str, int], dict] = {}
        answered = 0
        for (name, _), job in zip(nodes, jobs):
            text = job.value if job.successful() else None
            if text is None:
                continue
            answered += 1
            t_poll = time.time()
            for port, fields in parse_nic_metrics(text).items():
                row = {}
                for field, (v, ts) in fields.items():
                    t = ts or t_poll
                    if field == "up":
                        row["up"] = v
                    elif field == "packets":
                        r = self._rates((name, port, field), v, t)
                        if r is not None:
                            row["pps"] = r
                    else:
                        r = self._rates((name, port, field), v, t)
                        if r is not None:
                            row[field[:-6]] = r
                if row:
                    nics[(name, port)] = row
        return nics, {"ok": answered > 0, "n": answered, "of": len(nodes),
                      **({} if answered else {"error": "no kotekan /metrics answered"})}

    def _poll_slow(self) -> dict[str, dict]:
        """The slow sources, each on its own: node_exporter, the PDU, the
        dish supply and (for the switch, without the account) Prometheus;
        their states for ``sources``."""
        sources: dict[str, dict] = {}
        hosts, transfer, state = self._poll_node_exporters()
        if state:
            sources["node_exporter"] = state
        outlets = {"outlets": [], "inlet_w": None}
        if self.pdu is not None:
            try:
                outlets = self.pdu.read()
                sources["pdu"] = {"ok": True, "via": "SNMP"}
            except OSError as e:
                outlets = {k: self.devices.get(k) for k in ("outlets", "inlet_w")} if self.devices else outlets
                sources["pdu"] = {"ok": False, "via": "SNMP", "error": f"PDU {self.pdu.host}: {e}"}
        self.devices = {**outlets, "hosts": hosts}
        self.transfer = transfer
        if self.supply is not None:
            url, target = self.supply
            try:
                text = fetch("GET", f"{url.rstrip('/')}/metrics", params={"target": target},
                             timeout=max(self.timeout, SUPPLY_TIMEOUT_S)).text
                self.psu = parse_supply(text)
                sources["supply"] = ({"ok": True, "via": "exporter"} if self.psu is not None else
                                     {"ok": False, "via": "exporter", "error": f"{url}: not a supply's answer"})
            except OSError as e:
                self.psu = None
                sources["supply"] = {"ok": False, "via": "exporter", "error": f"dish supply exporter {url}: {e}"}
        if self.url and self.eapi is None:
            try:
                self._poll_prometheus()
                sources["prometheus"] = {"ok": True}
            except (OSError, ValueError, KeyError, TypeError) as e:
                sources["prometheus"] = {"ok": False, "error": f"Prometheus at {self.url}: {e}"}
        return sources

    def _poll_node_exporters(self) -> tuple[dict, dict | None, dict | None]:
        """Every host's node_exporter at once: ``hosts`` ({short name: up,
        rx_bps, tx_bps}), the transfer host's transfer series (None when it
        gave none) and the source's state (None without hosts)."""
        targets = [(name, urlsplit(base).hostname) for name, base in self.nodes()]
        if self.transfer_host:
            targets.append((_short_host(self.transfer_host), self.transfer_host))
        targets = [(n, h) for n, h in dict(targets).items() if h]
        if not targets:
            return {}, None, None

        def get(host):
            try:
                return fetch("GET", f"http://{host}:{NODE_EXPORTER_PORT}/metrics", params=NODE_EXPORTER_PARAMS,
                             timeout=self.timeout).text
            except OSError:
                return None
        jobs = [gevent.spawn(get, host) for _, host in targets]
        gevent.joinall(jobs, timeout=self.timeout + 1)
        hosts: dict[str, dict] = {}
        transfer = None
        for (name, _), job in zip(targets, jobs):
            text = job.value if job.successful() else None
            if text is None:
                hosts[name] = {"up": 0.0}
                continue
            got, t = parse_node_exporter(text), time.time()
            h = hosts[name] = {"up": 1.0}
            for way in ("rx", "tx"):
                if got[way] is not None:
                    r = self._rates((name, "host", way), got[way], t)
                    if r is not None:
                        h[f"{way}_bps"] = r * 8
            if self.transfer_host and name == _short_host(self.transfer_host) and got["transfer"]:
                transfer = {**got["transfer"], "host": name}
        answered = sum(1 for h in hosts.values() if h["up"])
        return hosts, transfer, {"ok": answered > 0, "n": answered, "of": len(targets),
                                 **({} if answered else {"error": "no node_exporter answered"})}

    def _poll_prometheus(self) -> None:
        """The switch, while choco has no eAPI account."""
        sw = f'{{instance="{self.switch_instance}"}}' if self.switch_instance else ""
        switch: dict[str, dict] = {}
        for field, q in _SWITCH_QUERIES.items():
            for r in self._query(q.replace("{sw}", sw)):
                m, v = r["metric"], float(r["value"][1])
                entry = switch.setdefault(m.get("interface", "?"), {})
                if "direction" in m:
                    entry[f"{m['direction']}_{field}"] = v
                else:
                    entry[field] = v
        for r in self._query(f"switch_interface_info{sw}"):
            entry = switch.setdefault(r["metric"].get("interface", "?"), {})
            entry["type"] = r["metric"].get("type")
            entry["speed"] = r["metric"].get("speed")
            entry["vlan"] = r["metric"].get("vlan")
        for r in self._query(f"switch_interface_status_info{sw}"):
            entry = switch.setdefault(r["metric"].get("interface", "?"), {})
            entry["status"] = r["metric"].get("status")
        mon = {}
        for field, q in (("up", f"switch_monitor_up{sw}"),
                         ("last_success", f"switch_monitor_last_success_timestamp_seconds{sw}")):
            for r in self._query(q):
                mon[field] = float(r["value"][1])
        self._prom_switch, self.switch_monitor = switch, mon

    def to_dict(self) -> dict:
        return {
            "configured": self.configured,
            "host": self.host,
            "port": self.port,
            "health": self.health,
            "error": self.error,
            "last_polled": self.last_polled,
            "last_seen": self.last_seen,
            "n_problems": len(self.problems),
            "sources": self.sources,
        }


# --- What the readings mean ----------------------------------------------------


def _num(d: dict | None, key: str):
    v = (d or {}).get(key)
    return v if isinstance(v, (int, float)) else None


def in_port_state(stats: dict | None, silent_expected: bool = False) -> tuple[str, str]:
    """(tone, word) for a board-facing switch port."""
    if silent_expected:
        return "off", "silent (listed)"
    if stats is None:
        return "off", "no data"
    if not stats.get("up"):
        return "bad", "down"
    pps = _num(stats, "in_pps")
    if pps is not None and pps < IDLE_PPS:
        return "warn", "no traffic"
    if (_num(stats, "fec_unc") or 0) > 0 or (_num(stats, "errors") or 0) > 0:
        return "warn", "errors"
    return "ok", "up"


def board_state(source_id: int, fpga: dict | None, now: float | None = None) -> tuple[str, str]:
    """(tone, word) for a CRS board as fpga_master sees it.

    *source_id* is fpga_master's slot index (crate slot − 1), the key of
    *fpga*, ``FpgaMonitor.to_dict()``.  ``off`` whenever fpga_master gives
    nothing current about the board: not configured, down, not running,
    the slot not in its hardware map, no samples or samples older than
    :data:`BOARD_STALE_S`.  Otherwise the core temperature and the QSFP
    decide.
    """
    if not fpga or not fpga.get("configured"):
        return "off", "no fpga_master"
    if fpga.get("health") == "down":
        return "off", "fpga_master down"
    if str(source_id) not in (fpga.get("hw_map") or {}):
        state = fpga.get("state")
        return "off", f"fpga_master {state}" if state and state != "on" else "not in the hardware map"
    if not fpga["hw_map"][str(source_id)]:
        return "off", "empty slot"
    b = (fpga.get("boards") or {}).get(str(source_id))
    if not b or not b.get("sample_ts"):
        return "off", "no samples"
    age = (time.time() if now is None else now) - b["sample_ts"]
    if age > BOARD_STALE_S:
        return "off", f"samples {age / 60:.0f} min old"
    temp = b.get("core_temp")
    if temp is not None and temp > CORE_TEMP_BAD_C:
        return "bad", f"core {temp:.0f} °C"
    if temp is not None and temp > CORE_TEMP_WARN_C:
        return "warn", f"core {temp:.0f} °C"
    if b.get("qsfp") is False:
        return "warn", "no QSFP"
    return "ok", "ok"


def board_facts(source_id: int, fpga: dict | None) -> str:
    """One line of what fpga_master knows about the board, for a tooltip."""
    if not fpga:
        return ""
    parts = []
    serials = (fpga.get("hw_map") or {}).get(str(source_id)) or []
    if serials:
        parts.append(", ".join(serials))
    b = (fpga.get("boards") or {}).get(str(source_id)) or {}
    if b.get("core_temp") is not None:
        parts.append(f"core {b['core_temp']:.0f} °C")
    if b.get("board_temp") is not None:
        parts.append(f"board {b['board_temp']:.0f} °C")
    if "qsfp" in b:
        parts.append("QSFP present" if b["qsfp"] else "no QSFP")
    if b.get("clock"):
        parts.append(f"clock {b['clock']}")
    if b.get("adc_overflow") or b.get("fft_overflow"):
        parts.append(f"overflows ADC {b.get('adc_overflow', 0):.0f} FFT {b.get('fft_overflow', 0):.0f}")
    return " · ".join(parts)


def out_port_state(stats: dict | None) -> tuple[str, str]:
    """(tone, word) for a node-facing switch port."""
    if stats is None:
        return "off", "no data"
    if not stats.get("up"):
        return "bad", "down"
    pps = _num(stats, "out_pps")
    if pps is not None and pps < IDLE_PPS:
        return "warn", "no traffic"
    if (_num(stats, "out_discards") or 0) > 0 or (_num(stats, "fec_unc") or 0) > 0:
        return "warn", "errors"
    return "ok", "up"


def nic_state(stats: dict | None) -> tuple[str, str]:
    """(tone, word) for an X-engine NIC port; no series means kotekan is not exporting."""
    if not stats:
        return "off", "no kotekan"
    if not stats.get("up"):
        return "bad", "link down"
    pps = _num(stats, "pps")
    if pps is not None and pps < IDLE_PPS:
        return "warn", "no traffic"
    lost = (_num(stats, "missed") or 0) + (_num(stats, "ring_full") or 0) + (_num(stats, "errors") or 0)
    if pps and lost > DROP_FRACTION * pps:
        return "warn", "drops"
    return "ok", "up"


def device_port_state(stats: dict | None) -> tuple[str, str]:
    """(tone, word) for a port that feeds neither a board nor a DPDK NIC:
    only its link counts, since such a device may send nothing."""
    if stats is None:
        return "off", "no data"
    return ("ok", "up") if stats.get("up") else ("bad", "down")


def port_state(row: WiringRow, stats: dict | None) -> tuple[str, str]:
    """(tone, word) for a port by what the wiring table puts on it."""
    return (in_port_state if row.is_board else out_port_state if row.is_nic else device_port_state)(stats)


def switch_of(port: str) -> str:
    """Which switch a port name belongs to."""
    return "Dell 400G" if port.startswith("etp") else "Arista"


def rate_mismatch(out_pps, nic_pps) -> bool:
    if out_pps is None or nic_pps is None or max(out_pps, nic_pps) < IDLE_PPS:
        return False
    return abs(out_pps - nic_pps) > RATE_MISMATCH * max(out_pps, nic_pps)


def link_problems(wiring: Wiring, switch: dict, nics: dict) -> list[str]:
    """What the wiring table and the live numbers disagree on, worst first."""
    out = list(wiring.errors)
    for row in sorted(wiring.rows, key=lambda r: port_key(r.switch_port)):
        stats = switch.get(row.switch_port)
        tone, word = port_state(row, stats)
        if tone in ("bad", "warn"):
            out.append(f"{row.switch_port} ({row.role}): {word}")
        if row.is_nic:
            nic = nics.get((row.node, row.nic_port))
            if nic and rate_mismatch(_num(stats, "out_pps"), _num(nic, "pps")):
                out.append(f"{row.switch_port} sends {_num(stats, 'out_pps') / 1e3:.0f} kpps but "
                           f"{row.node} port {row.nic_port} receives {_num(nic, 'pps') / 1e3:.0f} kpps: "
                           f"check the wiring table")
    return out


def transfer_state(t: dict | None, now: float) -> tuple[str, str]:
    """``(tone, word)`` of the transfer from its series (``_TRANSFER_SERIES``
    fields), judged as the chord-sysops alerts judge it."""
    if not t:
        return "off", "no data"
    failures = t.get("failures") or 0
    running = bool(t.get("running"))
    last_success, last_start = t.get("last_success"), t.get("last_start")
    if failures >= TRANSFER_FAILING:
        return "bad", f"{failures:.0f} runs failed"
    if running and last_start and now - last_start > TRANSFER_LONG_S:
        return "warn", "running long"
    if not running and (not last_success or now - last_success > TRANSFER_STALE_S):
        return "warn", "stale"
    if failures:
        return "warn", "last run failed"
    return "ok", "sending" if running else "idle"


def outlet_watts(devices: dict | None, name: str) -> float | None:
    """The power drawn on the PDU outlets labelled *name*, or None."""
    ws = [o["watts"] for o in (devices or {}).get("outlets", []) if o["name"] == name]
    return sum(ws) if ws else None


def host_health(name: str, devices: dict | None) -> dict:
    """A server's PDU power and its node_exporter: reachable (``host_up``)
    and the network rates, from the monitor's ``devices``."""
    h = (devices or {}).get("hosts", {}).get(name) or {}
    return {"watts": outlet_watts(devices, name), "host_up": h.get("up"),
            "rx_bps": h.get("rx_bps"), "tx_bps": h.get("tx_bps")}


def overview(boards: list[dict], wiring: Wiring, switch: dict, nics: dict,
             power: dict, nodes: dict, devices: dict | None = None,
             flags: dict | None = None, fpga: dict | None = None,
             now: float | None = None) -> dict:
    """Rows for the diagram and the tables.

    *boards*: :func:`board_layout`.  *power*: feed label -> True/False/None
    (the PDB channel; absent when the PDB table does not name the feed).
    *nodes*: node name -> ``{"status", "mode", "version", "branch",
    "commit", "group"}`` from choco's registry.  *devices*: the monitor's
    ``devices`` (the PDU's outlets, each host's node_exporter).  *flags*: feed label -> why bffs flags it, for
    the flagged feeds; None when bffs has not said.  *fpga*:
    ``FpgaMonitor.to_dict()``, for each board's own state (``board_tone``
    / ``board_word``, :func:`board_state`) beside its link's (``tone`` /
    ``word``, the switch port).

    ``board_ports`` are the ports that receive a board nobody has recorded
    the slot of; ``links`` the ports of the other devices the wiring table
    names (the nodes' 25G ports, the GNSS node, the two switches' link, the
    receivers).  ``trunks`` pairs the two ends of each link between the
    switches; ``dell_links`` and ``arista_links`` are the rest of ``links``.
    """
    by_slot = wiring.by_slot()
    by_port = wiring.by_port()
    left = []
    for b in boards:
        row = by_slot.get(b["slot"])
        stats = switch.get(row.switch_port) if row else None
        tone, word = in_port_state(stats, b["silent_expected"]) if row else ("off", "port not known")
        board_tone, board_word = board_state(b["source_id"], fpga, now)
        left.append({
            **b,
            "feeds": [{**f, "power": power.get(f["label"]) if f["label"] else None,
                       "in_pdb": f["label"] in power,
                       "flagged": None if flags is None or not f["label"] else f["label"] in flags,
                       "flag_why": (flags or {}).get(f["label"]) or ""} for f in b["feeds"]],
            "port": row.switch_port if row else None,
            "notes": row.notes if row else "",
            "tone": tone, "word": word, "stats": stats or {},
            "board_tone": board_tone, "board_word": board_word, "board_facts": board_facts(b["source_id"], fpga),
        })
    right = []
    nic_rows = sorted((r for r in wiring.rows if r.is_nic), key=lambda r: (port_key(r.node), r.nic_port))
    for r in nic_rows:
        stats = switch.get(r.switch_port)
        nic = nics.get((r.node, r.nic_port))
        sw_tone, sw_word = out_port_state(stats)
        nic_tone, nic_word = nic_state(nic)
        mismatch = rate_mismatch(_num(stats, "out_pps"), _num(nic, "pps"))
        if mismatch and nic_tone == "ok":
            nic_tone, nic_word = "warn", "rate differs"
        right.append({
            "node": r.node, "nic_port": r.nic_port, "port": r.switch_port, "notes": r.notes,
            "sw_tone": sw_tone, "sw_word": sw_word, "sw": stats or {},
            "nic_tone": nic_tone, "nic_word": nic_word, "nic": nic or {},
            "mismatch": mismatch, "node_state": nodes.get(r.node),
        })
    wired = {(r.node, r.nic_port) for r in nic_rows}
    unmapped = sorted(k for k in nics if k not in wired and k[0] in nodes)
    xnodes = {r.node for r in nic_rows}
    # the N² receiver first: the files hang from it
    downstream = [{"name": n, **s} for n, s in sorted(nodes.items(), key=lambda kv: (not kv[0].startswith("recv"), kv[0]))
                  if n not in xnodes]

    def port_row(r):
        stats = switch.get(r.switch_port)
        tone, word = port_state(r, stats)
        return {"port": r.switch_port, "switch": switch_of(r.switch_port), "name": r.node, "notes": r.notes, "peer": r.peer_port,
                "tone": tone, "word": word, "stats": stats or {}}
    in_order = sorted(wiring.rows, key=lambda r: port_key(r.switch_port))
    board_ports = [port_row(r) for r in in_order if r.slot_unknown]
    device_links = [port_row(r) for r in in_order if r.node and not r.is_nic]
    # the fibres between the switches: one entry a link, the Dell's end first
    link_at = {p["port"]: p for p in device_links}
    trunks = [{"dell": p, "arista": link_at[p["peer"]]} for p in device_links
              if p["port"].startswith("etp") and p["peer"] in link_at]
    paired = {end["port"] for t in trunks for end in t.values()}
    table = []
    for name in sorted(set(switch) | set(by_port), key=port_key):
        if not name.startswith(("Ethernet", "etp")):
            continue
        stats = switch.get(name)
        row = by_port.get(name)
        if row is None:
            tone, word = ("off", (stats or {}).get("status") or "no data")
        else:
            tone, word = port_state(row, stats)
        table.append({"name": name, "switch": switch_of(name), "role": row.role if row else "", "tone": tone, "word": word,
                      "stats": stats or {}})
    hosts = {name: {**st, "name": name, **host_health(name, devices)}
             for name, st in sorted(nodes.items(), key=lambda kv: port_key(kv[0]))}
    return {
        "boards": left, "nics": right, "unmapped": unmapped, "downstream": downstream,
        "hosts": hosts, "switch_ports": table, "board_ports": board_ports, "links": device_links,
        "trunks": trunks, "dell_links": [p for p in device_links if p["port"].startswith("etp") and p["port"] not in paired],
        "arista_links": [p for p in device_links if not p["port"].startswith("etp") and p["port"] not in paired],
        "in_gbps": sum((b["stats"].get("in_bps") or 0) for b in left + board_ports) / 1e9,
        "out_gbps": sum((n["sw"].get("out_bps") or 0) for n in right) / 1e9,
    }
