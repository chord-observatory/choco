"""The instrument page's device readers and their parsers: Prometheus text
from node_exporter and the dish supply's exporter, the rack PDU and the
Dell switch over SNMP (host tools), kotekan's NIC counters, and the
Arista's eAPI (``show`` commands only).

Each reader returns plain dicts; :mod:`choco.instrument` polls them and
judges what they mean.  Stdlib only, apart from ``http.fetch``.
"""

from __future__ import annotations

import math
import re
import time
from collections import deque

from . import hosttool
from .http import fetch

# --- Prometheus exporters: the hosts' node_exporter and the dish supply's ------


#: Instant queries, by the snapshot field they fill.  ``{sw}`` is the
#: switch instance selector, filled in at poll time.
_SWITCH_QUERIES = {
    "up": "switch_interface_up{sw}",
    "signal": "switch_interface_signal_detect{sw}",
    "fec_lock": "switch_interface_fec_alignment_lock{sw}",
    "bps": "sum by (interface, direction) (rate(switch_interface_octets_total{sw}[2m])) * 8",
    "pps": "sum by (interface, direction) (rate(switch_interface_packets_total{sw}[2m]))",
    "errors": "sum by (interface) (rate(switch_interface_errors_total{sw}[5m]))",
    "discards": "sum by (interface, direction) (rate(switch_interface_discards_total{sw}[5m]))",
    "fec_corr": "rate(switch_interface_fec_corrected_codewords_total{sw}[5m])",
    "fec_unc": "rate(switch_interface_fec_uncorrected_codewords_total{sw}[5m])",
    # the weakest lane; of a link that is up the weakest lit one, since a
    # single-lane optic (100GBASE-DR) reports its three absent lanes at -30
    "rx_dbm": "min by (interface) (switch_interface_rx_power_dbm{sw} > -29 and on (interface) "
              "switch_interface_up{sw} == 1) or min by (interface) (switch_interface_rx_power_dbm{sw})",
}

#: The dish supply exporter's series, by the field they fill; any
#: ``keysight_psu_fault{fault=...}`` set makes ``fault`` 1.
_SUPPLY_SERIES = {
    "keysight_psu_up": "up",
    "keysight_psu_output_on": "output_on",
    "keysight_psu_voltage_volts": "volts",
    "keysight_psu_current_amps": "amps",
}

#: The exporter opens the SCPI session and runs ten queries on a cold read.
SUPPLY_TIMEOUT_S = 15.0

#: node_exporter's port and the collectors read: the network counters and
#: the textfile directory, where the transfer host writes the transfer
#: job's series (chord-sysops ``kotekan_vis_transfer``).
NODE_EXPORTER_PORT = 9100

NODE_EXPORTER_PARAMS = {"collect[]": ["netdev", "textfile"]}

#: The transfer job's textfile series, by the field they fill.
_TRANSFER_SERIES = {
    "kotekan_vis_transfer_running": "running",
    "kotekan_vis_transfer_consecutive_failures": "failures",
    "kotekan_vis_transfer_last_success_timestamp_seconds": "last_success",
    "kotekan_vis_transfer_last_start_timestamp_seconds": "last_start",
    "kotekan_vis_transfer_last_run_bytes_transferred": "last_run_bytes",
}

_SAMPLE_RE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+(\S+)")


def _short_host(instance: str) -> str:
    """``cx27.site.chord-observatory.ca:12048`` -> ``cx27``."""
    return instance.split(":")[0].split(".")[0]


def parse_node_exporter(text: str) -> dict:
    """node_exporter's text -> ``{"rx", "tx", "transfer"}``: the network
    byte counters summed over the host's interfaces but loopback (None when
    the netdev collector gave none; DPDK traffic does not show here) and
    the transfer job's series where the host writes them."""
    rx = tx = 0.0
    seen = False
    transfer: dict[str, float] = {}
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        m = _SAMPLE_RE.match(line)
        if not m:
            continue
        name, labels, value = m.groups()
        try:
            v = float(value)
        except ValueError:
            continue
        if name in ("node_network_receive_bytes_total", "node_network_transmit_bytes_total"):
            if 'device="lo"' in (labels or ""):
                continue
            seen = True
            if name == "node_network_receive_bytes_total":
                rx += v
            else:
                tx += v
        elif name in _TRANSFER_SERIES:
            transfer[_TRANSFER_SERIES[name]] = v
    return {"rx": rx if seen else None, "tx": tx if seen else None, "transfer": transfer}


def parse_supply(text: str) -> dict | None:
    """The dish supply exporter's answer -> ``{up, output_on, volts, amps,
    fault}``, ``fault`` 1 when any fault bit is set; None without
    ``keysight_psu_up`` (not the exporter's answer for a supply)."""
    out: dict[str, float] = {}
    fault = 0.0
    for line in text.splitlines():
        m = _SAMPLE_RE.match(line) if line and line[0] != "#" else None
        if not m:
            continue
        name, _labels, value = m.groups()
        try:
            v = float(value)
        except ValueError:
            continue
        if name in _SUPPLY_SERIES:
            out[_SUPPLY_SERIES[name]] = v
        elif name == "keysight_psu_fault" and v:
            fault = 1.0
    if "up" not in out:
        return None
    return {**out, "fault": fault}


# --- SNMP: the rack PDU and the Dell switch ------------------------------------


#: PDU outlet names of the devices that are not hosts (a host's outlets
#: carry its name).
SWITCH_OUTLET = "arista"

CRATE_OUTLET = "f-engine"

#: The Raritan PDU's PDU2-MIB columns (PDU 1): outlet names, outlet and
#: inlet sensor readings with the outlets' decimal digits.  A sensor row's
#: last index is its type; 5 is active power, in watts.
_PDU_OUTLET_NAME = "1.3.6.1.4.1.13742.6.3.5.3.1.3.1"

_PDU_OUTLET_VALUE = "1.3.6.1.4.1.13742.6.5.4.3.1.4.1"

_PDU_OUTLET_DIGITS = "1.3.6.1.4.1.13742.6.3.5.4.1.7.1"

_PDU_INLET_VALUE = "1.3.6.1.4.1.13742.6.5.2.3.1.4.1"

ACTIVE_POWER = 5


def _pdu_name(instance: str) -> str:
    """A PDU target as Prometheus names it: a hostname shortened, an address kept."""
    host = instance.split(":")[0]
    return host if re.fullmatch(r"[\d.]+", host) else host.split(".")[0]


def _snmp(tool: str, host: str, community: str, timeout: float, *args: str) -> str:
    """The output of ``snmpbulkwalk`` or ``snmpget`` (reads only), numeric
    and terse; ``OSError`` when the tool is missing or the device refuses."""
    r = hosttool.run_tool([tool, "-v2c", "-c", community, "-t", f"{timeout:g}", "-r", "1",
                           "-On", "-Oq", host, *args], timeout=3 * timeout + 5)
    if r is None:
        raise OSError(f"{tool} is not installed or did not finish")
    if r.returncode != 0:
        lines = (r.stderr or "").strip().splitlines()
        raise OSError(lines[-1] if lines else f"{tool} exit {r.returncode}")
    return r.stdout


def parse_snmp_walk(text: str, base: str) -> dict[tuple[int, ...], str]:
    """``snmpbulkwalk -On -Oq`` lines under *base* -> {index: value}, the
    index the OID's components after *base*, a string's quotes removed."""
    out: dict[tuple[int, ...], str] = {}
    prefix = "." + base.lstrip(".") + "."
    for line in text.splitlines():
        oid, _, value = line.strip().partition(" ")
        if not oid.startswith(prefix):
            continue
        try:
            index = tuple(int(x) for x in oid[len(prefix):].split("."))
        except ValueError:
            continue
        value = value.strip()
        out[index] = value[1:-1] if len(value) >= 2 and value[0] == value[-1] == '"' else value
    return out


class PduSnmp:
    """The rack PDU (Raritan, PDU2-MIB) over SNMP v2c, read with net-snmp's
    ``snmpbulkwalk`` (a host tool, like ``dot``); read-only by protocol use:
    only walks are sent."""

    def __init__(self, host: str, community: str = "public", timeout: float = 5.0):
        self.host, self.community, self.timeout = host, community, float(timeout)

    @property
    def name(self) -> str:
        """The PDU as the outlet table names it: a hostname shortened, an address kept."""
        return _pdu_name(self.host)

    def _walk(self, base: str) -> dict[tuple[int, ...], str]:
        return parse_snmp_walk(_snmp("snmpbulkwalk", self.host, self.community, self.timeout, base), base)

    def read(self) -> dict:
        """``{"outlets": [{outlet, name, pdu, watts}], "inlet_w"}``; raises
        OSError when the PDU does not answer."""
        names = self._walk(_PDU_OUTLET_NAME)
        values = self._walk(_PDU_OUTLET_VALUE)
        digits = self._walk(_PDU_OUTLET_DIGITS)
        inlets = self._walk(_PDU_INLET_VALUE)
        outlets = []
        for (outlet, sensor), v in sorted(values.items()):
            if sensor != ACTIVE_POWER:
                continue
            try:
                watts = float(v) / 10 ** int(digits.get((outlet, sensor), "0"))
            except ValueError:
                continue
            outlets.append({"outlet": outlet, "name": names.get((outlet,), ""), "pdu": self.name, "watts": watts})
        inlet = [float(v) for (_inlet, sensor), v in inlets.items() if sensor == ACTIVE_POWER and v.isdigit()]
        return {"outlets": outlets, "inlet_w": sum(inlet) if inlet else None}


class WindowRates:
    """Per-second rates over about *window* seconds, for a device that
    refreshes its counters every few seconds and does not say when: over one
    poll a rate would read zero or double."""

    #: Readings closer together than this give no rate.
    MIN_S = 45.0

    def __init__(self, window: float):
        self.window = window
        self._readings: deque[tuple[float, dict]] = deque()

    def add(self, t: float, counters: dict) -> None:
        self._readings.append((t, counters))
        # keep one reading at or before the window's start
        while len(self._readings) > 2 and self._readings[1][0] <= t - self.window:
            self._readings.popleft()

    def rate(self, key) -> float | None:
        """None until the window has ``MIN_S``, and when the counter is
        missing or went backwards (a reboot, a 32-bit wrap)."""
        if not self._readings:
            return None
        (t0, first), (t1, last) = self._readings[0], self._readings[-1]
        a, b = first.get(key), last.get(key)
        if a is None or b is None or b < a or t1 - t0 < self.MIN_S:
            return None
        return (b - a) / (t1 - t0)


#: IF-MIB and ENTITY-SENSOR-MIB columns the SNMP switch is read from.
_IF_NAME = "1.3.6.1.2.1.31.1.1.1.1"

_IF_SPEED = "1.3.6.1.2.1.31.1.1.1.15"

_IF_OPER = "1.3.6.1.2.1.2.2.1.8"

_IF_COUNTERS = {
    "in_octets": "1.3.6.1.2.1.31.1.1.1.6", "out_octets": "1.3.6.1.2.1.31.1.1.1.10",
    "in_ucast": "1.3.6.1.2.1.31.1.1.1.7", "in_mcast": "1.3.6.1.2.1.31.1.1.1.8",
    "out_ucast": "1.3.6.1.2.1.31.1.1.1.11", "out_mcast": "1.3.6.1.2.1.31.1.1.1.12",
    "in_discards": "1.3.6.1.2.1.2.2.1.13", "out_discards": "1.3.6.1.2.1.2.2.1.19",
    "in_errors": "1.3.6.1.2.1.2.2.1.14", "out_errors": "1.3.6.1.2.1.2.2.1.20",
}

_SENSOR_NAME = "1.3.6.1.2.1.47.1.1.1.1.2"

_SENSOR_VALUE = "1.3.6.1.2.1.99.1.1.1.4"

_RX_SENSOR_RE = re.compile(r"^DOM RX Power Sensor for (etp\d+)([a-d]?)/(\d+)$")

#: The window of the SNMP switch's rates.
SNMP_WINDOW_S = 60.0


class SwitchSnmp:
    """The F-engine -> X-engine switch (Dell Z9664F on SONiC) over SNMP v2c,
    with net-snmp's ``snmpbulkwalk`` and ``snmpget``; only reads are sent.

    The counters are got port by port: some ports (the etp3 and etp4
    breakouts) have none, and a walk of a counter column ends at the first
    such port.  A get of 96 values goes unanswered, so one asks for
    ``BATCH``."""

    BATCH = 60

    def __init__(self, host: str, community: str = "public", timeout: float = 5.0):
        self.host, self.community, self.timeout = host, community, float(timeout)
        self.rates = WindowRates(SNMP_WINDOW_S)
        self.watts: float | None = None
        self._names: dict[int, str] = {}
        self._slow: dict[str, dict] = {}

    def _run(self, tool: str, *args: str) -> str:
        return _snmp(tool, self.host, self.community, self.timeout, *args)

    def _walk(self, base: str) -> dict[int, str]:
        return {i[0]: v for i, v in parse_snmp_walk(self._run("snmpbulkwalk", base), base).items() if len(i) == 1}

    def _read_slow(self) -> None:
        """The port names and speeds, the optics' receive power (the weakest
        lane, dBm) and the supplies' power."""
        self._names = self._walk(_IF_NAME)
        slow: dict[str, dict] = {}
        for i, v in self._walk(_IF_SPEED).items():
            if i in self._names and v.isdigit() and int(v):
                slow.setdefault(self._names[i], {})["type"] = f"{int(v) / 1000:g}G"
        values = self._walk(_SENSOR_VALUE)
        watts = []
        for i, name in self._walk(_SENSOR_NAME).items():
            v = values.get(i, "")
            if not v.isdigit():
                continue
            m = _RX_SENSOR_RE.match(name)
            if m and int(v):                        # 1e-4 mW; 0 from a lane or cable without light
                port, sub, lane = m.group(1), m.group(2), int(m.group(3))
                if sub:     # a breakout module's lanes all carry its first port's name: one lane a port
                    if lane > 4:
                        continue
                    port += "abcd"[lane - 1]
                e = slow.setdefault(port, {})
                e["rx_dbm"] = min(10 * math.log10(int(v) / 1e4), e.get("rx_dbm", math.inf))
            elif name.startswith("Power for PSU"):  # mW
                watts.append(int(v) / 1e3)
        self._slow, self.watts = slow, sum(watts) if watts else None

    def read(self, slow: bool = True) -> dict[str, dict]:
        """The snapshot's fields by port name, as :func:`parse_switch` gives
        them; raises OSError when the switch does not answer.  *slow*: also
        what changes slowly."""
        if slow or not self._names:
            self._read_slow()
        oper = self._walk(_IF_OPER)
        keys = {f".{oid}.{i}": (name, field) for i, name in self._names.items() if oper.get(i) == "1"
                for field, oid in _IF_COUNTERS.items()}
        oids, counters = list(keys), {}
        for k in range(0, len(oids), self.BATCH):
            for line in self._run("snmpget", *oids[k:k + self.BATCH]).splitlines():
                oid, _, v = line.strip().partition(" ")
                if oid in keys and v.isdigit():     # else "No Such Instance ..."
                    counters[keys[oid]] = int(v)
        self.rates.add(time.time(), counters)
        out: dict[str, dict] = {}
        for i, name in self._names.items():
            up = oper.get(i) == "1"
            e = out[name] = {"up": float(up), "status": "connected" if up else "notconnect",
                             **self._slow.get(name, {})}
            if not up:
                e.pop("rx_dbm", None)
                continue

            def rate(*fields):
                rs = [self.rates.rate((name, f)) for f in fields]
                return None if None in rs else sum(rs)
            for field, v in (("in_bps", rate("in_octets")), ("out_bps", rate("out_octets")),
                             ("in_pps", rate("in_ucast", "in_mcast")), ("out_pps", rate("out_ucast", "out_mcast")),
                             ("in_discards", rate("in_discards")), ("out_discards", rate("out_discards")),
                             ("errors", rate("in_errors", "out_errors"))):
                if v is not None:
                    e[field] = v * 8 if field.endswith("_bps") else v
        return out


# --- kotekan's /metrics: the NIC counters --------------------------------------


#: kotekan /metrics lines the NIC rows are made of, by the field they fill.
_NIC_METRICS = {
    "kotekan_dpdk_nic_link_up": "up",
    "kotekan_dpdk_nic_rx_packets_total": "packets",
    "kotekan_dpdk_nic_rx_missed_total": "missed_total",
    "kotekan_dpdk_nic_rx_errors_total": "errors_total",
    "kotekan_dpdk_distributor_ring_full_dropped_packets_total": "ring_full_total",
}

_METRIC_RE = re.compile(r'^([a-z_]+)\{([^}]*)\}\s+(\S+)(?:\s+(\d+))?$')

_LABEL_RE = re.compile(r'(\w+)="([^"]*)"')


def parse_nic_metrics(text: str) -> dict[int, dict]:
    """kotekan's ``/metrics`` -> {port: {field: (value, timestamp_s|None)}}
    for the ``_NIC_METRICS`` lines; a counter split over stages is summed."""
    out: dict[int, dict] = {}
    for line in text.splitlines():
        if not line.startswith("kotekan_dpdk_"):
            continue
        m = _METRIC_RE.match(line)
        if not m or m.group(1) not in _NIC_METRICS:
            continue
        port = dict(_LABEL_RE.findall(m.group(2))).get("port", "")
        if not port.isdigit():
            continue
        try:
            v = float(m.group(3))
        except ValueError:
            continue
        ts = int(m.group(4)) / 1e3 if m.group(4) else None
        field = _NIC_METRICS[m.group(1)]
        prev = out.setdefault(int(port), {}).get(field)
        out[int(port)][field] = (v + prev[0], ts) if prev else (v, ts)
    return out


class Rates:
    """Per-second rates from successive counter readings: the first
    reading and a counter that went backwards (a restart) give None."""

    def __init__(self):
        self._last: dict = {}

    def __call__(self, key, value: float, t: float):
        prev = self._last.get(key)
        self._last[key] = (value, t)
        if prev is None or t <= prev[1] or value < prev[0]:
            return None
        return (value - prev[0]) / (t - prev[1])


# --- The Arista's eAPI ---------------------------------------------------------


#: Commands the switch reader may send.  Nothing else ever leaves choco.
_SHOW_RE = re.compile(r"^show [a-z0-9 /|^.-]+$")

_SWITCH_CMDS = ["show interfaces status", "show interfaces counters", "show interfaces counters discards"]

#: Read on the slow cadence: the error counters, the PHY (signal detect,
#: FEC lock and codewords) and the optics, as the switch monitor reads them.
_SWITCH_SLOW_CMDS = ["show interfaces counters errors", "show interfaces phy detail",
                     "show interfaces transceiver"]

#: The error counters summed into ``errors`` (the switch monitor's set).
_ERROR_KEYS = ("fcsErrors", "alignmentErrors", "symbolErrors", "inErrors", "frameTooShorts",
               "frameTooLongs", "outErrors")


class SwitchEapi:
    """The switch's JSON-RPC API, read-only: every command must be a
    ``show``, refused here before anything is sent; no ``enable``."""

    def __init__(self, url: str, username: str, password: str, timeout: float = 5.0):
        self.url, self.auth, self.timeout = url, (username, password), timeout

    def run(self, cmds: list[str]) -> list[dict]:
        for c in cmds:
            if not _SHOW_RE.match(c):
                raise ValueError(f"read-only: refusing to send {c!r} to the switch")
        resp = fetch("POST", self.url, timeout=self.timeout, auth=self.auth, verify=False,
                     json={"jsonrpc": "2.0", "method": "runCmds", "id": 1,
                           "params": {"version": 1, "format": "json", "cmds": cmds}})
        body = resp.json()
        if "error" in body:
            raise ValueError(f"eAPI: {body['error'].get('message', body['error'])}")
        return body["result"]


def parse_switch(results: list[dict], rates: Rates, t: float) -> dict[str, dict]:
    """``_SWITCH_CMDS`` results -> the switch snapshot's fields (``up``,
    ``status``, ``type``, ``in_/out_bps``, ``in_/out_pps``,
    ``in_/out_discards``), rates from the counters' change since the last
    reading, timed by the switch's own ``lastUpdateTimestamp`` where given
    (it refreshes the counters every few seconds, not at each read)."""
    status, counters, discards = results
    out: dict[str, dict] = {}
    for name, d in (status.get("interfaceStatuses") or {}).items():
        out[name] = {"up": 1.0 if d.get("linkStatus") == "connected" else 0.0,
                     "status": d.get("linkStatus"), "type": d.get("interfaceType")}
    for name, c in (counters.get("interfaces") or {}).items():
        e = out.setdefault(name, {})
        tc = c.get("lastUpdateTimestamp") if isinstance(c.get("lastUpdateTimestamp"), (int, float)) else t
        for way in ("in", "out"):
            octets = c.get(f"{way}Octets")
            pkts = sum(c.get(f"{way}{k}Pkts") or 0 for k in ("Ucast", "Multicast", "Broadcast"))
            if isinstance(octets, (int, float)):
                bps = rates((name, way, "octets"), octets, tc)
                if bps is not None:
                    e[f"{way}_bps"] = bps * 8
            pps = rates((name, way, "pkts"), pkts, tc)
            if pps is not None:
                e[f"{way}_pps"] = pps
    for name, c in (discards.get("interfaces") or {}).items():
        e = out.setdefault(name, {})
        tc = (counters.get("interfaces") or {}).get(name, {}).get("lastUpdateTimestamp")
        tc = tc if isinstance(tc, (int, float)) else t
        for way in ("in", "out"):
            v = c.get(f"{way}Discards")
            if isinstance(v, (int, float)):
                r = rates((name, way, "discards"), v, tc)
                if r is not None:
                    e[f"{way}_discards"] = r
    return out


def _eos_value(obj):
    """eAPI's phy-detail fields are ``{"value": x, "changes": n, ...}``."""
    return obj["value"] if isinstance(obj, dict) and "value" in obj else None


def _long_port(name: str) -> str:
    return "Ethernet" + name[2:] if re.match(r"^Et\d", name) else name


def parse_switch_slow(results: list[dict], rates: Rates, t: float) -> dict[str, dict]:
    """``_SWITCH_SLOW_CMDS`` results -> ``errors`` (all error counters, a
    rate), ``signal`` and ``fec_lock`` (1/0), ``fec_corr`` / ``fec_unc``
    (codewords per second) and ``rx_dbm`` (the weakest lane's receive
    power; a four-lane optic listed lane by lane folds into its /1 port)."""
    errors, phy, xcvr = results
    out: dict[str, dict] = {}
    for name, c in (errors.get("interfaceErrorCounters") or {}).items():
        total = sum(v for k, v in c.items() if k in _ERROR_KEYS and isinstance(v, (int, float)))
        r = rates((name, "errors"), total, t)
        if r is not None:
            out.setdefault(name, {})["errors"] = r
    statuses = phy.get("interfacePhyStatuses") or {}
    for name, d in statuses.items():
        ps = (d.get("phyStatuses") or [{}])[0]
        e = out.setdefault(name, {})
        signal = _eos_value((ps.get("pma") or {}).get("signalDetect"))
        if isinstance(signal, bool):
            e["signal"] = float(signal)
        fec = ps.get("fec") or {}
        lock = _eos_value(fec.get("alignmentLock"))
        if isinstance(lock, bool):
            e["fec_lock"] = float(lock)
        for key, field in (("correctedCodewords", "fec_corr"), ("uncorrectedCodewords", "fec_unc")):
            v = _eos_value(fec.get(key))
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                r = rates((name, field), v, t)
                if r is not None:
                    e[field] = r
    for port, d in (xcvr.get("interfaces") or {}).items():
        if not isinstance(d, dict):
            continue
        name = _long_port(port)
        m = re.match(r"^(Ethernet\d+)/\d+$", name)
        if m and name not in statuses and f"{m.group(1)}/1" in statuses:
            name = f"{m.group(1)}/1"
        params = d.get("parameters")
        if isinstance(params, dict):
            chans = (params.get("rxPower") or {}).get("channels") or {}
            vals = [float(v) for ch, v in chans.items() if str(ch).isdigit() and isinstance(v, (int, float))]
        else:
            vals = [float(d["rxPower"])] if isinstance(d.get("rxPower"), (int, float)) else []
        if vals:
            e = out.setdefault(name, {})
            e["rx_dbm"] = min(vals + ([e["rx_dbm"]] if "rx_dbm" in e else []))
    return out
