"""The instrument page: the wiring table, the board layout from kotekan's
config, the Prometheus poll and the page."""

import pytest
import yaml

from choco import devices, instrument
from pathlib import Path
from types import SimpleNamespace

from choco.devices import (PduSnmp, SwitchEapi, SwitchSnmp, WindowRates, parse_node_exporter,
                           parse_snmp_walk, parse_supply, parse_switch_slow)
from choco.flowchart import flow_diagram, short_build
from choco.instrument import (InstrumentMonitor, Wiring, WiringFile, WiringRow, board_facts,
                              board_layout, board_state, in_port_state, link_problems, nic_state,
                              out_port_state, outlet_watts, overview, parse_wiring, transfer_state)
from choco.tones import job_tone, job_label, worst_tone
from tests.helpers import login

WIRING = """\
# comment lines are skipped
switch_port,crate_slot,node,nic_port,notes
Ethernet9/1,1,,,
Ethernet10/1,2,,,
Ethernet11/1,3,,,
Ethernet12/1,4,,,
Ethernet1/1,,cx1,0,
Ethernet32/1,,cx1,1,inferred
"""

# Four dishes, two polarizations, four boards of two ADCs: output slot i
# holds pol i // 2 of dish group i % 2; board 4 (source_id 3) is listed silent.
TELESCOPE = {
    "telescope": {
        "num_dishes": 4,
        "num_polarizations": 2,
        "crs_board_remap": [0, 2, 1, 3],
        "dish_inputs": [{"dish_idx": i, "type": "ArrayDish", "label": label}
                        for i, label in enumerate(["A01", "A02", "B01", "B02"])],
    },
    "missing_source_ids": [3],
}


def _result(value, **labels):
    return {"metric": labels, "value": [0, str(value)]}


#: Prometheus replies by the start of the query.
REPLIES = {
    "switch_interface_up": [_result(1, interface=f"Ethernet{p}/1") for p in (9, 10, 11, 1, 32)]
                           + [_result(0, interface="Ethernet12/1")],
    "sum by (interface, direction) (rate(switch_interface_packets_total":
        [_result(1.5e6, interface=f"Ethernet{p}/1", direction="in") for p in (9, 10, 11)]
        + [_result(4e5, interface="Ethernet1/1", direction="out"),
           _result(4e5, interface="Ethernet32/1", direction="out")],
    "sum by (interface, direction) (rate(switch_interface_octets_total":
        [_result(9.7e9, interface="Ethernet9/1", direction="in")],
    "switch_interface_info": [_result(1, interface="Ethernet9/1", type="100GBASE-SR4", speed="100G")],
    "switch_interface_status_info": [_result(1, interface="Ethernet33", status="notconnect")],
    "kotekan_dpdk_nic_link_up": [_result(1, instance="cx1.example:12048", port="0"),
                                 _result(1, instance="cx1.example:12048", port="1")],
    "rate(kotekan_dpdk_nic_rx_packets_total": [_result(4e5, instance="cx1.example:12048", port="0"),
                                               _result(2e5, instance="cx1.example:12048", port="1")],
    "switch_monitor_up": [_result(1)],
    "switch_monitor_last_success_timestamp_seconds": [_result(1e12)],
}


#: What the monitor reads for one server, cx1: its PDU outlets and its node_exporter.
DEVICES = {
    "outlets": [{"outlet": 5, "name": "cx1", "pdu": "10.222.0.27", "watts": 747.0},
                {"outlet": 6, "name": "cx1", "pdu": "10.222.0.27", "watts": 3.0},
                {"outlet": 11, "name": "arista", "pdu": "10.222.0.27", "watts": 98.0}],
    "inlet_w": 8100.0,
    "hosts": {"cx1": {"up": 1.0}},
}


def node_exporter_text(n: int, transfer: bool = False) -> str:
    """node_exporter's answer on the n-th read: 1 GB received and 100 MB
    sent on ens18 per read (loopback ignored); the transfer host also
    carries the transfer job's textfile series."""
    lines = ["# HELP node_network_receive_bytes_total Network device statistic receive_bytes.",
             "# TYPE node_network_receive_bytes_total counter",
             f'node_network_receive_bytes_total{{device="ens18"}} {1e9 * n:e}',
             f'node_network_receive_bytes_total{{device="lo"}} {5e12:e}',
             f'node_network_transmit_bytes_total{{device="ens18"}} {1e8 * n:e}',
             'node_scrape_collector_success{collector="netdev"} 1']
    if transfer:
        lines += ["kotekan_vis_transfer_running 1", "kotekan_vis_transfer_consecutive_failures 0",
                  "kotekan_vis_transfer_last_success_timestamp_seconds 1e+10",
                  "kotekan_vis_transfer_last_run_bytes_transferred 2.5e+12"]
    return "\n".join(lines) + "\n"


#: The dish supply exporter's answer for 10.222.0.31.
SUPPLY_TEXT = """\
keysight_psu_up 1
keysight_psu_info{vendor="Keysight",model="N8732A",serial="US1",firmware="A.01"} 1
keysight_psu_output_on 1
keysight_psu_voltage_volts 48.1
keysight_psu_current_amps 12.5
keysight_psu_power_watts 601.25
keysight_psu_fault{fault="ov"} 0
keysight_psu_fault{fault="ot"} 0
"""
SUPPLY = ("http://grafana.example:9121", "10.222.0.31")


def _oid(base, *index):
    return "." + base + "." + ".".join(str(i) for i in index)


#: The PDU's walks, by base OID (snmpbulkwalk -On -Oq).
SNMP = {
    devices._PDU_OUTLET_NAME: "\n".join(f'{_oid(devices._PDU_OUTLET_NAME, o)} "{n}"'
                                            for o, n in ((5, "cx1"), (6, "cx1"), (11, "arista"))),
    devices._PDU_OUTLET_VALUE: "\n".join(f"{_oid(devices._PDU_OUTLET_VALUE, o, s)} {v}"
                                             for o, s, v in ((5, 1, 2160), (5, 5, 750), (6, 5, 3), (11, 5, 98))),
    devices._PDU_OUTLET_DIGITS: "\n".join(f"{_oid(devices._PDU_OUTLET_DIGITS, o, s)} {d}"
                                              for o, s, d in ((5, 1, 3), (5, 5, 0), (6, 5, 0), (11, 5, 0))),
    devices._PDU_INLET_VALUE: f"{_oid(devices._PDU_INLET_VALUE, 1, 5)} 8100\n"
                                 f"{_oid(devices._PDU_INLET_VALUE, 1, 4)} 236",
}


def fake_snmp(argv, **kw):
    """``run_tool`` for snmpbulkwalk: the walk of SNMP's base OID."""
    return SimpleNamespace(returncode=0, stdout=SNMP[argv[-1]], stderr="")


#: FpgaMonitor.to_dict() with the four boards of TELESCOPE, slot 3 empty,
#: sampled at t=1000.
FPGA = {
    "configured": True, "health": "ok", "state": "on",
    "crate": "K7BP16-0011",
    "hw_map": {"0": ["CRS-0228"], "1": ["CRS-0244"], "2": ["CRS-0214"], "3": []},
    "boards": {"0": {"core_temp": 55.0, "board_temp": 46.0, "qsfp": True, "clock": "BP_CLK_10MHZ",
                     "adc_overflow": 0.0, "fft_overflow": 0.0, "sample_ts": 1000.0},
               "1": {"core_temp": 88.0, "qsfp": True, "sample_ts": 1000.0},
               "2": {"core_temp": 50.0, "qsfp": False, "sample_ts": 1000.0}},
}


class _Reply:
    def __init__(self, body, text=""):
        self._body, self.text = body, text

    def json(self):
        return self._body


def kotekan_metrics(n: int) -> str:
    """A node's /metrics on its n-th read, 1 s apart: port 0 receives 4e5
    packets/s and drops 100/s on a full ring, port 1 receives 2e5/s."""
    t = 1792977515000 + 1000 * n
    return "\n".join([
        "# HELP kotekan_dpdk_nic_link_up the link",
        f'kotekan_dpdk_nic_link_up{{stage_name="/dpdk",port="0"}} 1.000000 {t}',
        f'kotekan_dpdk_nic_link_up{{stage_name="/dpdk",port="1"}} 1.000000 {t}',
        f'kotekan_dpdk_nic_rx_packets_total{{stage_name="/dpdk",port="0"}} {4e5 * n:.6f} {t}',
        f'kotekan_dpdk_nic_rx_packets_total{{stage_name="/dpdk",port="1"}} {2e5 * n:.6f} {t}',
        f'kotekan_dpdk_distributor_ring_full_dropped_packets_total{{stage_name="/dpdk/handlers/0",port="0"}} {100 * n:.6f} {t}',
        f'kotekan_dpdk_distributor_packets_total{{stage_name="/dpdk/handlers/0",port="0"}} {4e5 * n:.6f} {t}',
        "kotekan_running 1",
    ])


def eapi_results(n: int) -> list[dict]:
    """``_SWITCH_CMDS`` replies on the n-th read, 1 s apart in the counters."""
    return [{"interfaceStatuses": {"Ethernet9/1": {"linkStatus": "connected", "interfaceType": "100GBASE-SR4"},
                                   "Ethernet12/1": {"linkStatus": "notconnect"}}},
            {"interfaces": {"Ethernet9/1": {"inOctets": int(9.7e9 * n), "inUcastPkts": int(1.5e6 * n),
                                            "inMulticastPkts": 0, "outOctets": 0,
                                            "lastUpdateTimestamp": 1792977515.0 + n}}},
            {"interfaces": {"Ethernet9/1": {"inDiscards": 0, "outDiscards": 5 * n}}}]


def eapi_slow_results(n: int) -> list[dict]:
    """``_SWITCH_SLOW_CMDS`` replies on the n-th read: error counters, the
    PHY and the optics (one optic per lane entry, one by channels)."""
    return [{"interfaceErrorCounters": {"Ethernet9/1": {"fcsErrors": 2 * n, "symbolErrors": n, "inErrors": 0,
                                                        "outErrors": 0}}},
            {"interfacePhyStatuses": {
                "Ethernet9/1": {"phyStatuses": [{"pma": {"signalDetect": {"value": True, "changes": 2}},
                                                 "fec": {"encoding": "reedSolomon",
                                                         "alignmentLock": {"value": True},
                                                         "correctedCodewords": {"value": 100 * n},
                                                         "uncorrectedCodewords": {"value": 0}}}]},
                "Ethernet12/1": {"phyStatuses": [{"pma": {"signalDetect": {"value": False}}}]}}},
            {"interfaces": {"Ethernet9/1": {"parameters": {"rxPower": {"channels": {"1": -1.5, "2": -2.25,
                                                                                    "3": -1.0, "4": -1.75}}}},
                            "Ethernet12/1": {"rxPower": -9.0}, "Et12/2": {"rxPower": -30.0}}}]


def fake_fetch(calls, reads=None):
    """Prometheus answers from REPLIES, every kotekan /metrics from
    kotekan_metrics, the switch from eapi_results; *reads* counts the reads
    per URL."""
    reads = {} if reads is None else reads

    def fetch(method, url, *, timeout, params=None, **kw):
        reads[url] = reads.get(url, 0) + 1
        if url.endswith(":9121/metrics"):
            calls.append(url)
            assert params == {"target": "10.222.0.31"}
            return _Reply(None, SUPPLY_TEXT)
        if url.endswith(":9100/metrics"):
            calls.append(url)
            return _Reply(None, node_exporter_text(reads[url], transfer="alpenhorn" in url))
        if url.endswith("/metrics"):
            calls.append(url)
            return _Reply(None, kotekan_metrics(reads[url]))
        if method == "POST":
            cmds = kw["json"]["params"]["cmds"]
            calls.append(cmds)
            key = (url, cmds[0])
            reads[key] = reads.get(key, 0) + 1
            replies = eapi_slow_results if cmds == devices._SWITCH_SLOW_CMDS else eapi_results
            return _Reply({"jsonrpc": "2.0", "id": 1, "result": replies(reads[key])})
        q = params["query"]
        calls.append(q)
        hit = next((v for k, v in REPLIES.items() if q.startswith(k)), [])
        return _Reply({"status": "success", "data": {"resultType": "vector", "result": hit}})
    return fetch


class TestWiring:
    def test_parses_both_kinds_of_row(self):
        rows, errors = parse_wiring(WIRING)
        assert errors == []
        assert rows[0] == WiringRow("Ethernet9/1", crate_slot=1)
        assert rows[-1] == WiringRow("Ethernet32/1", node="cx1", nic_port=1, notes="inferred")

    def test_refuses_bad_rows_one_at_a_time(self):
        text = WIRING + "\n".join([
            "Et5,5,,,",                      # not EthernetN/1
            "Ethernet9/1,6,,,",              # port twice
            "Ethernet13/1,1,,,",             # slot twice
            "Ethernet14/1,17,,,",            # slot out of range
            "Ethernet15/1,7,cx2,0,",         # both kinds
            "Ethernet2/1,,cx1,0,",           # nic twice
            "Ethernet3/1,,cx2,2,",           # nic port not 0/1
            "Ethernet4/1,,,,",               # neither
            "Ethernet16/1,8,,,",             # fine
        ])
        rows, errors = parse_wiring(text)
        assert len(errors) == 8 and errors[0].startswith("line 9:")
        assert rows[-1].switch_port == "Ethernet16/1"

    def test_refuses_a_table_without_its_header(self):
        rows, errors = parse_wiring("port,slot\nEthernet9/1,1\n")
        assert rows == [] and "header" in errors[0]

    def test_file_rereads_on_change_and_reports_a_missing_file(self, tmp_path):
        path = tmp_path / "wiring.csv"
        wf = WiringFile(path)
        assert wf.get().rows == [] and "No such file" in wf.get().errors[0]
        path.write_text(WIRING)
        assert len(wf.get().rows) == 6
        assert WiringFile(None).get().errors == ["no wiring file configured"]


class TestBoards:
    def test_places_every_feed_on_its_board_and_adc(self):
        boards, problem = board_layout(TELESCOPE)
        assert problem is None
        assert [(b["slot"], b["pol"]) for b in boards] == [(1, "X"), (2, "Y"), (3, "X"), (4, "Y")]
        # output slot 1 takes source_id 2 (crate slot 3): pol X of dish group 1
        assert [f["label"] for f in boards[2]["feeds"]] == ["B01X", "B02X"]
        assert boards[2]["feeds"][1]["adc"] == 1
        assert [f["label"] for f in boards[1]["feeds"]] == ["A01Y", "A02Y"]
        assert [b["silent_expected"] for b in boards] == [False, False, False, True]

    def test_says_why_it_cannot(self):
        assert board_layout({})[1] == "the X-engine config has no dish_inputs table"
        cfg = {"telescope": {k: v for k, v in TELESCOPE["telescope"].items() if k != "crs_board_remap"}}
        assert board_layout(cfg)[1] == "the X-engine config has no crs_board_remap"
        cfg = {"telescope": {**TELESCOPE["telescope"], "crs_board_remap": [0, 1, 2]}}
        assert "do not fill" in board_layout(cfg)[1]


class TestStates:
    def test_board_port(self):
        assert in_port_state(None) == ("off", "no data")
        assert in_port_state({"up": 1}, silent_expected=True)[0] == "off"
        assert in_port_state({"up": 0}) == ("bad", "down")
        assert in_port_state({"up": 1, "in_pps": 10}) == ("warn", "no traffic")
        assert in_port_state({"up": 1, "in_pps": 1.5e6, "fec_unc": 3}) == ("warn", "errors")
        assert in_port_state({"up": 1, "in_pps": 1.5e6}) == ("ok", "up")

    def test_board_state_is_what_fpga_master_knows_now(self):
        # grey whenever fpga_master has nothing current to say
        assert board_state(0, None) == ("off", "no fpga_master")
        assert board_state(0, {"configured": False}) == ("off", "no fpga_master")
        assert board_state(0, {"configured": True, "health": "down"}) == ("off", "fpga_master down")
        assert board_state(0, {"configured": True, "health": "ok", "state": "off"}) == ("off", "fpga_master off")
        assert board_state(9, FPGA, 1010) == ("off", "not in the hardware map")
        assert board_state(3, FPGA, 1010) == ("off", "empty slot")
        assert board_state(0, {**FPGA, "boards": {}}, 1010) == ("off", "no samples")
        assert board_state(0, FPGA, 1000 + 200) == ("off", "samples 3 min old")
        # then the board's own facts
        assert board_state(0, FPGA, 1010) == ("ok", "ok")
        assert board_state(1, FPGA, 1010) == ("bad", "core 88 °C")
        assert board_state(1, {**FPGA, "boards": {"1": {"core_temp": 76.0, "sample_ts": 1000.0}}}, 1010) == \
            ("warn", "core 76 °C")
        assert board_state(2, FPGA, 1010) == ("warn", "no QSFP")
        assert board_facts(0, FPGA) == "CRS-0228 · core 55 °C · board 46 °C · QSFP present · clock BP_CLK_10MHZ"
        assert board_facts(2, FPGA) == "CRS-0214 · core 50 °C · no QSFP"
        assert board_facts(3, FPGA) == "" and board_facts(0, None) == ""

    def test_node_port_and_nic(self):
        assert out_port_state({"up": 1, "out_pps": 4e5, "out_discards": 2}) == ("warn", "errors")
        assert nic_state(None) == ("off", "no kotekan")
        assert nic_state({"up": 0}) == ("bad", "link down")
        # a few misses per second out of 1.5 Mpps are normal
        assert nic_state({"up": 1, "pps": 1.5e6, "missed": 20}) == ("ok", "up")
        assert nic_state({"up": 1, "pps": 1.5e6, "missed": 500}) == ("warn", "drops")

    def test_problems_name_the_link_and_a_rate_mismatch(self):
        rows, _ = parse_wiring(WIRING)
        switch = {"Ethernet9/1": {"up": 1, "in_pps": 1.5e6}, "Ethernet10/1": {"up": 0},
                  "Ethernet1/1": {"up": 1, "out_pps": 4e5}, "Ethernet32/1": {"up": 1, "out_pps": 4e5}}
        nics = {("cx1", 0): {"up": 1, "pps": 4e5}, ("cx1", 1): {"up": 1, "pps": 2e5}}
        out = link_problems(Wiring(rows, ["line 9: bad"]), switch, nics)
        assert out[0] == "line 9: bad"
        assert "Ethernet10/1 (crate slot 2): down" in out
        assert "Ethernet11/1 (crate slot 3): no data" not in out      # off is not a problem
        assert any(p.startswith("Ethernet32/1 sends 400 kpps but cx1 port 1 receives 200 kpps") for p in out)


class TestOverview:
    def test_rows_join_the_boards_ports_and_nodes(self):
        boards, _ = board_layout(TELESCOPE)
        rows, _ = parse_wiring(WIRING)
        switch = {"Ethernet9/1": {"up": 1, "in_pps": 1.5e6, "in_bps": 7.7e10},
                  "Ethernet1/1": {"up": 1, "out_pps": 4e5, "out_bps": 7.3e10},
                  "Ethernet32/1": {"up": 1, "out_pps": 4e5},
                  "Ethernet33": {"status": "notconnect"}, "Management1": {"up": 1}}
        nics = {("cx1", 0): {"up": 1, "pps": 4e5}, ("cx1", 1): {"up": 1, "pps": 2e5},
                ("cx2", 0): {"up": 1, "pps": 4e5}}
        nodes = {"cx1": {"status": "started"}, "cx2": {"status": "started"}, "recv1": {"status": "idle"}}
        v = overview(boards, Wiring(rows, []), switch, nics, {"A01X": True, "A02X": False}, nodes, fpga=FPGA, now=1010)
        b1 = v["boards"][0]
        assert (b1["port"], b1["tone"]) == ("Ethernet9/1", "ok")
        # the board's own state beside its link's
        assert [(b["board_tone"], b["board_word"]) for b in v["boards"]] == \
            [("ok", "ok"), ("bad", "core 88 °C"), ("warn", "no QSFP"), ("off", "empty slot")]
        assert b1["board_facts"].startswith("CRS-0228")
        assert [b["board_tone"] for b in overview(boards, Wiring(rows, []), switch, nics, {}, nodes)["boards"]] == \
            ["off"] * 4
        assert [(f["power"], f["in_pdb"]) for f in b1["feeds"]] == [(True, True), (False, True)]
        assert v["boards"][3]["word"] == "silent (listed)"
        assert [(x["node"], x["nic_port"]) for x in v["nics"]] == [("cx1", 0), ("cx1", 1)]
        assert v["nics"][1]["mismatch"] and v["nics"][1]["nic_word"] == "rate differs"
        assert v["unmapped"] == [("cx2", 0)]
        assert [d["name"] for d in v["downstream"]] == ["recv1", "cx2"]      # the files' receiver first
        assert [p["name"] for p in v["switch_ports"]][:3] == ["Ethernet1/1", "Ethernet9/1", "Ethernet10/1"]
        assert "Management1" not in [p["name"] for p in v["switch_ports"]]
        assert round(v["in_gbps"], 1) == 77.0


class TestFlow:
    def test_one_column_per_board_and_nic_port_and_a_card_per_node(self):
        boards, _ = board_layout(TELESCOPE)
        rows, _ = parse_wiring(WIRING)
        switch = {"Ethernet9/1": {"up": 1, "in_pps": 1.5e6, "in_bps": 7.7e10},
                  "Ethernet1/1": {"up": 1, "out_pps": 4e5, "out_bps": 7.3e10},
                  "Ethernet32/1": {"up": 0}}
        nics = {("cx1", 0): {"up": 1, "pps": 4e5}}
        nodes = {"cx1": {"status": "started", "group": "cx", "branch": "chord",
                         "version": "chord.2021.10+1242.g340808ce76"},
                 "recv1": {"status": "idle", "group": "recv"}}
        devices = DEVICES
        v = overview(boards, Wiring(rows, []), switch, nics, {"A01X": True, "A02X": False, "B01X": True}, nodes,
                     devices, {"B01X": "autos: low"}, FPGA, 1010)
        stages = {"switch": {"title": "Switch", "tone": "warn", "word": "1/2 ok"},
                  "pdb": {"title": "Feeds", "tone": "ok", "word": "2/2 on"},
                  "power_cards": [{"name": "Dish supply", "line": "on", "tone": "ok"},
                                  {"name": "PDB controller", "line": "answering", "tone": "ok"}]}
        f = flow_diagram(v, stages, "/choco")
        texts = [ln["text"] for c in f["cards"] for ln in c["lines"]]
        assert sum(t.startswith("slot ") for t in texts) == 4
        # the card is the board as fpga_master sees it, the link below it the switch port
        slot_cards = [c for c in f["cards"] if c["lines"][0]["text"].startswith("slot ")]
        assert [c["tone"] for c in slot_cards] == ["ok", "bad", "warn", "off"]
        assert slot_cards[0]["title"].endswith("ok (CRS-0228 · core 55 °C · board 46 °C · QSFP present · "
                                               "clock BP_CLK_10MHZ); link up")
        assert slot_cards[3]["lines"][0]["cls"] == "fl-t muted"
        assert [l["tone"] for l in f["links"] if l["title"].startswith("slot 1 →")] == ["ok"]
        assert len([t for t in f["ticks"] if t["y"] == f["switch"]["y"]]) == 4
        assert [t["label"] for t in f["ticks"] if t["label"].startswith("p")] == ["p0", "p1"]
        assert [x["text"] for x in f["feeds"][:2]] == ["A01X", "A02X"]
        # the colour is the bffs flag, the fill the PDB power
        tone = {x["text"]: x for x in f["feeds"]}
        assert [tone[k]["tone"] for k in ("A01X", "A02X", "B01X", "A01Y")] == ["ok-on", "ok-off", "bad-on", "ok-none"]
        assert tone["B01X"]["title"].endswith("power on; flagged (autos: low)")
        unknown = overview(boards, Wiring(rows, []), switch, nics, {"A01X": True}, nodes)
        assert flow_diagram(unknown, stages)["feeds"][0]["tone"] == "none-on"
        node = next(c for c in f["cards"] if c["lines"][0]["text"] == "cx1")
        assert node["href"] == "/choco/pipeline/cx/cx1"
        assert "chord +1242" in texts and "750 W" in texts
        assert not any("iDRAC" in t or "°" in t for t in texts if t)
        assert any(c["lines"][0]["text"] == "recv1" for c in f["cards"])
        assert f["bus"] and f["bus"]["tone"] == "ok"
        tones = [l["tone"] for l in f["links"]]
        assert "bad" in tones and tones.count("ok") >= 2
        assert next(l for l in f["lanes"] if l["key"] == "switch")["word"] == "1/2 ok"
        assert len(f["switch"]["mesh"]) == 8
        assert f["width"] < 1100 and not f["texts"]       # no control column without control cards

    def test_control_beside_the_xengines_and_jobs_under_the_files(self):
        boards, _ = board_layout(TELESCOPE)
        rows, _ = parse_wiring(WIRING)
        nodes = {"cx1": {"status": "started", "group": "cx"}, "recv1": {"status": "started", "group": "recv"}}
        v = overview(boards, Wiring(rows, []), {}, {}, {}, nodes)
        stages = {"files": {"tone": "ok", "word": "ok"},
                  "control_cards": [{"name": "CHOCO", "tone": "ok"}, {"name": "BFFS", "tone": "warn", "line": "3 feeds flagged"}],
                  "job_cards": [{"name": "WF", "tone": "ok"}, {"name": "MAP", "tone": "bad"}],
                  "processing": {"title": "Processing", "tone": "bad", "word": "1/2 ok"}}
        f = flow_diagram(v, stages)
        names = [c["lines"][0]["text"] for c in f["cards"]]
        assert {"CHOCO", "BFFS", "WF", "MAP"} <= set(names)
        assert any(l["label"] == "subset files" and l["tone"] == "warn" for l in f["links"])
        assert sum("reads the files" in l["title"] for l in f["links"]) == 2
        assert next(l for l in f["lanes"] if l["key"] == "processing")["word"] == "1/2 ok"
        assert f["texts"][0]["text"] == "Control" and f["width"] == 1240

    def test_a_node_outside_normal_still_sends_to_the_receiver(self):
        boards, _ = board_layout(TELESCOPE)
        rows, _ = parse_wiring(WIRING)
        nodes = {"cx1": {"status": "started", "group": "cx", "mode": "maintenance"},
                 "recv1": {"status": "started", "group": "recv", "mode": "development"}}
        v = overview(boards, Wiring(rows, []), {}, {("cx1", 0): {"up": 1, "pps": 4e5}}, {}, nodes)
        f = flow_diagram(v, {"files": {"tone": "ok"}})
        assert next(c for c in f["cards"] if c["lines"][0]["text"] == "cx1")["tone"] == "maint"
        assert next(l for l in f["links"] if l["title"] == "cx1 → recv1")["tone"] == "ok"
        # every link tone the diagram draws has a stroke on the page
        css = (Path(__file__).parent.parent / "choco/templates/instrument.html").read_text()
        assert all(f"svg.fl .ln-{l['tone']}" in css for l in f["links"])


#: A Dell and an Arista: board ports without their slot, one node, its 25G
#: port, the GNSS node, the switches' link and the N² receiver.
NET_WIRING = """\
switch_port,crate_slot,node,nic_port,notes,peer_port
etp41,?,,,
etp42,?,,,
etp33,,cx1,0,
etp57,,cx1,1,
etp3a,,cx1,,25G
etp5,,gps1,,GNSS
etp1,,arista,,,Ethernet1/1
Ethernet1/1,,dell400g,,,etp1
Ethernet7/2,,recv1,,
"""
NET_NODES = {"baseband": {"status": "started", "group": "recv"}, "cx1": {"status": "started", "group": "cx"},
             "recv1": {"status": "started", "group": "recv"}}


class TestDataNetwork:
    def _view(self, switch):
        boards, _ = board_layout(TELESCOPE)
        rows, errors = parse_wiring(NET_WIRING)
        assert errors == []
        return overview(boards, Wiring(rows, []), switch, {}, {}, NET_NODES)

    def test_wiring_names_other_devices_and_unrecorded_slots(self):
        rows, _ = parse_wiring(NET_WIRING)
        w = Wiring(rows, [])
        assert w.by_slot() == {} and {(r.node, r.nic_port) for r in w.rows if r.is_nic} == {("cx1", 0), ("cx1", 1)}
        assert [r.role for r in rows[:6]] == ["crate slot ?", "crate slot ?", "cx1 port 0", "cx1 port 1", "cx1", "gps1"]
        # a device's port is judged by its link only: it may send nothing
        got = link_problems(w, {"etp41": {"up": 0}, "etp5": {"up": 1, "out_pps": 0}, "etp1": {"up": 0}}, {})
        assert got == ["etp1 (arista): down", "etp41 (crate slot ?): down"]

    def test_view_keeps_the_unplaced_board_ports_and_the_links(self):
        v = self._view({"etp41": {"up": 1, "in_bps": 9e10, "in_pps": 1.5e6}, "Ethernet7/2": {"up": 1}})
        assert [(b["port"], b["word"]) for b in v["boards"]][0] == (None, "port not known")
        assert [(p["port"], p["tone"]) for p in v["board_ports"]] == [("etp41", "ok"), ("etp42", "off")]
        assert v["in_gbps"] == 90.0
        assert [(p["switch"], p["name"]) for p in v["links"]] == [
            ("Arista", "dell400g"), ("Arista", "recv1"), ("Dell 400G", "arista"), ("Dell 400G", "cx1"),
            ("Dell 400G", "gps1")]
        # each link between the switches once, with both its ends
        assert [(t["dell"]["port"], t["arista"]["port"]) for t in v["trunks"]] == [("etp1", "Ethernet1/1")]
        assert [p["port"] for p in v["dell_links"]] == ["etp3a", "etp5"]
        assert [p["port"] for p in v["arista_links"]] == ["Ethernet7/2"]

    def test_diagram_draws_the_dell_the_arista_and_the_gnss_node(self):
        v = self._view({"etp41": {"up": 1, "in_bps": 9e10}, "etp42": {"up": 0}, "etp3a": {"up": 1},
                        "etp5": {"up": 1}, "etp1": {"up": 1}, "Ethernet1/1": {"up": 1, "in_bps": 1.3e9},
                        "Ethernet7/2": {"up": 0}})
        gnss = {"name": "gps1", "sub": "GNSS services", "tone": "ok", "line": "forecast ok",
                "port": next(p for p in v["links"] if p["name"] == "gps1")}
        f = flow_diagram(v, {"gnss_card": gnss, "datanet": {"title": "Data network", "word": "4/5 ok"}})
        by = {c["lines"][0]["text"]: c for c in f["cards"]}
        net, arista, gps = by["Dell 400G · data network"], by["Arista 100G"], by["gps1"]
        assert net["lines"][0]["sub"] == ""                  # etp3a counts nothing: no total
        assert arista["lines"][0]["sub"] == "1.30 Gb/s from the Dell" and arista["tone"] == "bad"
        assert gps["x"] + gps["w"] < arista["x"]
        assert net["y"] + net["h"] < arista["y"] and arista["y"] + arista["h"] < by["recv1"]["y"]
        links = {l["title"]: l for l in f["links"]}
        assert links["etp42: down; it receives a board, which one is not recorded"]["dash"]
        assert links["cx1 → etp3a: up"]["tone"] == "ok" and links["Dell → Arista: Ethernet1/1 up, etp1 up"]
        assert links["Arista Ethernet7/2 → recv1: down"]["tone"] == "bad"
        assert links["Arista → baseband: the port is not recorded"]["tone"] == "off"
        # the files hang from recv1, not from the first name
        assert by["N² files"]["x"] == by["recv1"]["x"]
        assert "datanet" in [l["key"] for l in f["lanes"]]


class FakeDell:
    """``run_tool`` for a switch whose port 17 has no counters and which
    answers no get over 60 values.  Counters grow by 1000 per read."""

    NAMES = {1: "etp1", 17: "etp3a", 33: "etp5", 257: "etp33"}

    def __init__(self):
        self.n = 0

    def __call__(self, argv, **kw):
        out = []
        if argv[0] == "snmpget":
            oids = argv[argv.index("switch.example") + 1:]
            assert 0 < len(oids) <= 60
            self.n += 1
            for o in oids:
                port = int(o.rsplit(".", 1)[1])
                out.append(f"{o} No Such Instance currently exists at this OID" if port == 17 else f"{o} {self.n * 1000}")
        else:
            base = argv[-1]
            table = {devices._IF_NAME: {i: f'"{n}"' for i, n in self.NAMES.items()},
                     devices._IF_SPEED: {1: 100000, 17: 25000, 33: 100000, 257: 100000},
                     devices._IF_OPER: {1: 1, 17: 1, 33: 2, 257: 1},
                     devices._SENSOR_NAME: {5: '"DOM RX Power Sensor for etp1/1"', 6: '"DOM RX Power Sensor for etp1/2"',
                                               7: '"DOM RX Power Sensor for etp33/1"', 8: '"Power for PSU1"',
                                               9: '"Power for PSU2"'},
                     devices._SENSOR_VALUE: {5: 10000, 6: 5012, 7: 0, 8: 128000, 9: 144000}}[base]
            out = [f".{base}.{i} {v}" for i, v in table.items()]
        return SimpleNamespace(returncode=0, stdout="\n".join(out) + "\n", stderr="")


class TestSwitchSnmp:
    def test_rates_over_the_window(self):
        r = WindowRates(60)
        r.add(0, {"a": 0, "b": 50})
        assert r.rate("a") is None
        r.add(10, {"a": 100, "b": 60})
        assert r.rate("a") is None                           # too short to trust
        for t in range(20, 121, 10):
            r.add(t, {"a": t * 10, "b": 5})
        assert r.rate("a") == 10 and r.rate("b") == 0
        assert r._readings[0][0] == 60                       # older readings are dropped
        r.add(130, {"a": 3})
        assert r.rate("a") is None and r.rate("c") is None   # a reboot; no such counter

    def test_reads_ports_by_index(self, monkeypatch):
        monkeypatch.setattr("choco.hosttool.run_tool", FakeDell())
        monkeypatch.setattr(instrument.time, "time", iter(range(0, 10000, 10)).__next__)
        sw = SwitchSnmp("switch.example")
        for _ in range(8):
            got = sw.read()
        assert got["etp1"]["in_bps"] == 800 and got["etp1"]["in_pps"] == 200 and got["etp1"]["type"] == "100G"
        assert round(got["etp1"]["rx_dbm"], 1) == -3.0       # the weakest lane
        assert got["etp3a"] == {"up": 1.0, "status": "connected", "type": "25G"}      # no counters, still up
        assert got["etp5"]["up"] == 0.0 and "in_bps" not in got["etp5"]
        assert "rx_dbm" not in got["etp33"] and got["etp33"]["out_discards"] == 100   # a copper cable
        assert sw.watts == 272

    def test_a_breakout_module_gives_each_port_its_own_lane(self, monkeypatch):
        fake = FakeDell()
        fake.NAMES = {9: "etp2a", 11: "etp2b"}
        light = {1: 12589, 2: 1, 5: 5000}

        def run(argv, **kw):
            if argv[0] == "snmpget":
                return SimpleNamespace(returncode=0, stdout="", stderr="")
            base = argv[-1]
            table = {devices._IF_NAME: {i: f'"{n}"' for i, n in fake.NAMES.items()}, devices._IF_OPER: {9: 1, 11: 2},
                     devices._SENSOR_NAME: {i: f'"DOM RX Power Sensor for etp2a/{i}"' for i in light},
                     devices._SENSOR_VALUE: light}.get(base, {})
            return SimpleNamespace(returncode=0, stdout="".join(f".{base}.{i} {v}\n" for i, v in table.items()), stderr="")
        monkeypatch.setattr("choco.hosttool.run_tool", run)
        got = SwitchSnmp("switch.example").read()
        assert round(got["etp2a"]["rx_dbm"], 1) == 1.0       # not lane 2's, which is etp2b's
        assert "rx_dbm" not in got["etp2b"]                  # down

    def test_a_silent_switch_leaves_no_old_numbers(self, monkeypatch):
        monkeypatch.setattr("choco.hosttool.run_tool", FakeDell())
        m = InstrumentMonitor(None, switch_snmp=SwitchSnmp("switch.example"))
        m.poll_once()
        assert m.sources["switch_snmp"]["ok"] and m.switch["etp1"]["up"] == 1.0
        monkeypatch.setattr("choco.hosttool.run_tool", lambda argv, **kw: SimpleNamespace(
            returncode=1, stdout="", stderr="Timeout: No Response from switch.example\n"))
        m.poll_once()
        assert m.switch == {} and m.health == "down" and "No Response" in m.error

    def test_the_shipped_wiring_table_parses(self):
        rows, errors = parse_wiring((Path(__file__).parent.parent / "configs/wiring.csv").read_text())
        assert errors == [] and sum(r.is_nic for r in rows) == 16 and sum(r.is_board for r in rows) == 16


class TestJobs:
    def test_tone_and_word_follow_the_landing_macros(self):
        assert [job_tone(h) for h in ("ok", "degraded", "stale", "failed", "never_run", None)] == \
            ["ok", "warn", "warn", "bad", "off", "off"]
        assert job_tone("unknown", running=True) == "info" and job_label("unknown", running=True) == "running"
        assert job_label("never_run") == "not run"
        assert worst_tone(["ok", "info", "warn"]) == "warn" and worst_tone([]) == "off"


class TestDirectSources:
    def test_node_exporter_counters_and_the_transfer(self):
        got = parse_node_exporter(node_exporter_text(3, transfer=True))
        assert got["rx"] == 3e9 and got["tx"] == 3e8          # loopback left out
        assert got["transfer"] == {"running": 1.0, "failures": 0.0, "last_success": 1e10,
                                   "last_run_bytes": 2.5e12}
        assert parse_node_exporter("# nothing\nnode_load1 0.5\n") == {"rx": None, "tx": None, "transfer": {}}

    def test_snmp_walk_lines(self):
        base = "1.3.6.1.4.1.13742.6.3.5.3.1.3.1"
        text = f'.{base}.1 "cx47"\n.{base}.12 "an \\"odd\\" name"\n.1.3.6.1.2.1.1.5.0 "other"\nNo more variables\n'
        assert parse_snmp_walk(text, base) == {(1,): "cx47", (12,): 'an \\"odd\\" name'}

    def test_the_pdu_over_snmp(self, monkeypatch):
        monkeypatch.setattr("choco.hosttool.run_tool", fake_snmp)
        d = PduSnmp("10.222.0.27").read()
        assert d["inlet_w"] == 8100.0
        assert [(o["outlet"], o["name"], o["watts"]) for o in d["outlets"]] == \
            [(5, "cx1", 750.0), (6, "cx1", 3.0), (11, "arista", 98.0)]   # active power only
        assert outlet_watts(d, "cx1") == 753 and outlet_watts(d, "nope") is None
        assert d["outlets"][0]["pdu"] == "10.222.0.27"

    def test_a_silent_pdu_raises(self, monkeypatch):
        monkeypatch.setattr("choco.hosttool.run_tool", lambda argv, **kw: SimpleNamespace(
            returncode=1, stdout="", stderr="Timeout: No Response from 10.222.0.27\n"))
        with pytest.raises(OSError, match="No Response"):
            PduSnmp("10.222.0.27").read()
        monkeypatch.setattr("choco.hosttool.run_tool", lambda argv, **kw: None)
        with pytest.raises(OSError, match="not installed"):
            PduSnmp("10.222.0.27").read()

    def test_the_dish_supply_from_its_exporter(self):
        assert parse_supply(SUPPLY_TEXT) == {"up": 1.0, "output_on": 1.0, "volts": 48.1, "amps": 12.5, "fault": 0.0}
        tripped = SUPPLY_TEXT.replace('fault="ot"} 0', 'fault="ot"} 1')
        assert parse_supply(tripped)["fault"] == 1.0
        assert parse_supply("keysight_psu_up 0\n") == {"up": 0.0, "fault": 0.0}   # the PSU did not answer
        assert parse_supply("keysight_psu_exporter_up 1\n") is None             # not a supply's answer

    def test_the_switch_phy_and_optics(self):
        from choco.devices import Rates
        rates = Rates()
        parse_switch_slow(eapi_slow_results(1), rates, 1000.0)
        out = parse_switch_slow(eapi_slow_results(2), rates, 1010.0)
        e9, e12 = out["Ethernet9/1"], out["Ethernet12/1"]
        assert e9["signal"] == 1.0 and e9["fec_lock"] == 1.0
        assert e9["errors"] == 0.3 and e9["fec_corr"] == 10.0 and e9["fec_unc"] == 0.0
        assert e9["rx_dbm"] == -2.25                       # the weakest lane
        assert e12["signal"] == 0.0 and "fec_lock" not in e12
        assert e12["rx_dbm"] == -30.0                      # Et12/2 folds into Ethernet12/1

    def test_short_build(self):
        assert short_build("chord", "chord.2021.10+1242.g340808ce76") == "chord +1242"
        assert short_build("kv/proj-rollout", "x+89.gabc") == "kv/proj-rollout"
        assert short_build("a-very-long-branch-name", None) == "a-very-long-br…"
        assert short_build(None, None) == "—"


class TestMonitor:
    def _monitor(self, monkeypatch, tmp_path, **kw):
        calls = []
        fetch = fake_fetch(calls)
        monkeypatch.setattr(instrument, "fetch", fetch)
        monkeypatch.setattr(devices, "fetch", fetch)
        monkeypatch.setattr(instrument.time, "time", iter(range(1000, 100000)).__next__)
        monkeypatch.setattr("choco.hosttool.run_tool", fake_snmp)
        (tmp_path / "wiring.csv").write_text(WIRING)
        kw.setdefault("url", "http://prom.example:9090/")
        kw.setdefault("pdu", PduSnmp("10.222.0.27"))
        kw.setdefault("transfer_host", "alpenhorn.example")
        kw.setdefault("supply", SUPPLY)
        m = InstrumentMonitor(kw.pop("url"), switch_instance="10.0.0.21",
                              wiring=WiringFile(tmp_path / "wiring.csv"),
                              nodes=lambda: [("cx1", "http://cx1.example:12048")], **kw)
        return m, calls

    def test_unconfigured_never_polls(self):
        m = InstrumentMonitor(None)
        assert m.health == "unconfigured" and not m.configured
        m.poll_once()
        assert m.error == "no instrument source configured"

    def test_poll_fills_the_snapshot_and_judges_the_links(self, monkeypatch, tmp_path):
        m, calls = self._monitor(monkeypatch, tmp_path)
        m.poll_once()
        assert (m.host, m.port) == ("prom.example", 9090)
        assert 'switch_interface_up{instance="10.0.0.21"}' in calls
        assert m.switch["Ethernet9/1"]["in_pps"] == 1.5e6 and m.switch["Ethernet9/1"]["type"] == "100GBASE-SR4"
        # the NICs come from kotekan itself; a rate needs two readings
        assert m.nics[("cx1", 1)] == {"up": 1.0}
        n_prom = sum(isinstance(c, str) and not c.endswith("/metrics") for c in calls)
        m.poll_once()
        assert m.nics[("cx1", 1)]["pps"] == 2e5
        assert m.nics[("cx1", 0)]["pps"] == 4e5 and m.nics[("cx1", 0)]["ring_full"] == 100
        # the slow sources wait SLOW_EVERY_S; kotekan is read every poll
        assert sum(isinstance(c, str) and not c.endswith("/metrics") for c in calls) == n_prom
        assert sum(c.endswith(":9100/metrics") for c in calls if isinstance(c, str)) == 2
        assert m.sources["kotekan"] == {"ok": True, "n": 1, "of": 1}
        assert m.sources["node_exporter"] == {"ok": True, "n": 2, "of": 2} and m.sources["pdu"]["ok"]
        assert m.psu["volts"] == 48.1
        # the outlets over SNMP, each host from its own node_exporter, the transfer from its host's
        assert outlet_watts(m.devices, "cx1") == 753 and m.devices["hosts"]["cx1"]["up"] == 1.0
        assert m.transfer == {"running": 1.0, "failures": 0.0, "last_success": 1e10,
                              "last_run_bytes": 2.5e12, "host": "alpenhorn"}
        assert not any("pdu_" in c or "idrac" in c or 'job="node"' in c or "kotekan_vis_transfer" in c
                       or "keysight" in c for c in calls if isinstance(c, str))
        assert m.sources["supply"] == {"ok": True, "via": "exporter"}
        assert m.health == "degraded"
        assert "Ethernet12/1 (crate slot 4): down" in m.problems
        assert m.to_dict()["n_problems"] == len(m.problems)

    def test_a_stale_switch_monitor_degrades(self, monkeypatch, tmp_path):
        m, _ = self._monitor(monkeypatch, tmp_path)
        monkeypatch.setitem(REPLIES, "switch_monitor_last_success_timestamp_seconds", [_result(1.0)])
        m.poll_once()
        assert m.health == "degraded" and "has not polled the switch" in m.error

    def test_the_switch_from_its_eapi_when_choco_has_an_account(self, monkeypatch, tmp_path):
        eapi = SwitchEapi("https://switch.example/command-api", "ro", "pw")
        m, calls = self._monitor(monkeypatch, tmp_path, switch_eapi=eapi)
        m.poll_once()
        m.poll_once()
        assert ["show interfaces status", "show interfaces counters", "show interfaces counters discards"] in calls
        assert devices._SWITCH_SLOW_CMDS in calls
        # with the account, nothing of the switch comes from Prometheus
        assert not any(isinstance(c, str) and c.startswith(("switch_", "sum by (interface")) for c in calls)
        assert m.switch["Ethernet9/1"]["signal"] == 1.0 and m.switch["Ethernet9/1"]["rx_dbm"] == -2.25
        sw = m.switch["Ethernet9/1"]
        # the counters' change over the 1 s between the readings
        assert sw["in_bps"] == 9.7e9 * 8 and sw["in_pps"] == 1.5e6 and sw["out_discards"] == 5
        assert m.switch["Ethernet12/1"]["up"] == 0.0 and m.sources["switch"]["ok"]
        with pytest.raises(ValueError):
            eapi.run(["configure terminal"])
        with pytest.raises(ValueError):
            eapi.run(["show version; reload"])

    def test_silent_hosts_and_pdu_leave_the_signal_path_alone(self, monkeypatch, tmp_path):
        """node_exporter and the PDU are reported, not judged here: the PDU
        has its own badge, the hosts their own column."""
        m, _ = self._monitor(monkeypatch, tmp_path)
        good = fake_fetch([])

        def no_node_exporter(method, url, **kw):
            if url.endswith(":9100/metrics"):
                raise OSError("refused")
            return good(method, url, **kw)
        monkeypatch.setattr(instrument, "fetch", no_node_exporter)
        monkeypatch.setattr(devices, "fetch", no_node_exporter)
        monkeypatch.setattr("choco.hosttool.run_tool", lambda argv, **kw: None)
        m.poll_once()
        assert not m.sources["node_exporter"]["ok"] and not m.sources["pdu"]["ok"]
        assert m.devices["hosts"]["cx1"] == {"up": 0.0}
        assert "node_exporter" not in (m.error or "") and "PDU" not in (m.error or "")

    def test_prometheus_down_is_down(self, monkeypatch, tmp_path):
        m, _ = self._monitor(monkeypatch, tmp_path)

        def broken(*a, **kw):
            raise OSError("connection refused")
        monkeypatch.setattr(instrument, "fetch", broken)
        monkeypatch.setattr(devices, "fetch", broken)
        m.poll_once()
        assert m.health == "down" and "connection refused" in m.error


@pytest.fixture
def inst_app(app, configs_dir, monkeypatch, tmp_path):
    """The shared app with a telescope config on cx1/cx2 and the monitor fed
    by the fake Prometheus."""
    for name in ("cx1", "cx2"):
        (configs_dir / "cx" / f"{name}.yaml").write_text(yaml.safe_dump(TELESCOPE))
    for node in app.config["registry"].nodes.values():
        node.load_config()
    monkeypatch.setattr(instrument, "fetch", fake_fetch([]))
    monkeypatch.setattr(devices, "fetch", fake_fetch([]))
    (tmp_path / "wiring.csv").write_text(WIRING)
    monkeypatch.setattr("choco.hosttool.run_tool", fake_snmp)
    m = app.config["instrument_monitor"]
    m.url, m.switch_instance, m.wiring = "http://prom.example:9090", None, WiringFile(tmp_path / "wiring.csv")
    m.pdu, m.transfer_host, m.supply = PduSnmp("10.222.0.27"), "alpenhorn.example", SUPPLY
    m.poll_once()
    return app


class TestTransfer:
    """The acquisitions' transfer card, judged as chord-sysops' alerts judge it."""

    NOW = 1e9

    @pytest.mark.parametrize("series, expected", [
        (None, ("off", "no data")),
        ({"running": 1, "failures": 0, "last_start": NOW - 600, "last_success": NOW - 9000}, ("ok", "sending")),
        ({"running": 0, "failures": 0, "last_success": NOW - 600}, ("ok", "idle")),
        ({"running": 0, "failures": 0, "last_success": NOW - 7300}, ("warn", "stale")),
        ({"running": 0, "failures": 1, "last_success": NOW - 600}, ("warn", "last run failed")),
        ({"running": 1, "failures": 0, "last_start": NOW - 13 * 3600}, ("warn", "running long")),
        ({"running": 0, "failures": 2, "last_success": NOW - 600}, ("bad", "2 runs failed")),
    ])
    def test_the_verdict(self, series, expected):
        assert transfer_state(series, self.NOW) == expected

    def test_the_card_ends_the_processing_lane(self, inst_app):
        assert inst_app.config["instrument_monitor"].transfer["host"] == "alpenhorn"
        client = inst_app.test_client()
        login(client)
        body = client.get("/partials/instrument").data.decode()
        assert ">Transfer<" in body and "to Fir · last run 2.3 TiB" in body
        assert "kotekan-vis-transfer on alpenhorn" in body and "the last run sent 2.3 TiB" in body

    def test_a_run_in_progress_shows_its_send_rate(self, inst_app):
        """The byte counter counts a run only when it ends, so during a
        long run the card shows the host's send rate instead (a rate needs
        two readings of its node_exporter)."""
        import re
        m = inst_app.config["instrument_monitor"]
        m._slow_at = None
        m.poll_once()
        assert m.devices["hosts"]["alpenhorn"]["tx_bps"] > 0
        client = inst_app.test_client()
        login(client)
        body = client.get("/partials/instrument").data.decode()
        assert re.search(r"to Fir · \d+(\.\d)? [MG]b/s", body) and ", at " in body

    def test_missing_series_read_no_data(self, inst_app):
        inst_app.config["instrument_monitor"].transfer = None
        client = inst_app.test_client()
        login(client)
        body = client.get("/partials/instrument").data.decode()
        assert ">Transfer<" in body and "no data" in body
        assert "no kotekan_vis_transfer series from alpenhorn&#39;s node_exporter" in body

    def test_no_card_without_a_transfer_host(self, client):
        login(client)
        assert ">Transfer<" not in client.get("/partials/instrument").data.decode()


class TestPage:
    def test_page_draws_the_path(self, inst_app):
        client = inst_app.test_client()
        login(client)
        body = client.get("/").data.decode()
        assert "<h3>Signal path" not in body and 'class="fl"' in body and "slot 3" in body and "B01–B02 X" in body
        # no page title; the facts and the description follow the diagram
        assert "<h2>Instrument</h2>" not in body
        assert body.index('class="fl"') < body.index('class="inst-facts"') < body.index('class="note"')
        # the link problems are listed on /switch only; here the diagram shows them
        assert "Ethernet12/1 (crate slot 4): down" not in body
        assert "/pipeline/cx/cx1" in body and "48.1 V" in body
        assert "Processing" in body and "Control" in body and "Bad feeds" in body
        # the tables live on their own pages; the cards link there
        assert "Ethernet33" not in body and "PDU outlets" not in body
        assert 'href="/switch"' in body and 'href="/power/analog#supply"' in body
        part = client.get("/partials/instrument").data.decode()
        assert 'class="fl"' in part and "<html" not in part

    def test_switch_page_shows_each_link_end_to_end(self, inst_app):
        client = inst_app.test_client()
        login(client)
        body = client.get("/switch").data.decode()
        assert "CRS boards → Dell" in body and "Dell → X-engines" in body
        assert "Ethernet12/1 (crate slot 4): down" in body
        assert "cx1 · 0" in body and "Wiring table" in body
        assert "Ethernet33" not in body and "1 more have no link" in body
        part = client.get("/partials/switch").data.decode()
        assert "Dell → X-engines" in part and "<html" not in part

    def test_switch_page_shows_the_fibres_between_the_switches(self, inst_app, tmp_path):
        m = inst_app.config["instrument_monitor"]
        (tmp_path / "net.csv").write_text(NET_WIRING)
        m.wiring = WiringFile(tmp_path / "net.csv")
        m.switch = {"etp1": {"up": 1, "out_bps": 1.3e9, "rx_dbm": 0.1}, "Ethernet1/1": {"up": 1, "vlan": "51"}}
        client = inst_app.test_client()
        login(client)
        monkey = pytest.MonkeyPatch()
        monkey.setattr(type(m), "poll_if_stale", lambda self, s: None)
        body = client.get("/switch").data.decode()
        monkey.undo()
        assert "between the rooms" in body and "1.30 Gb/s" in body and ">51<" in body
        assert "of 4 boards ok" in body
        assert "Which board is on which port is not recorded" in body and "<th>Slot</th>" not in body

    def test_nodes_page_carries_each_server(self, inst_app):
        client = inst_app.test_client()
        login(client)
        body = client.get("/nodes").data.decode()
        assert "Server" in body and "answering" in body and "753 W" in body and "iDRAC" not in body
        assert "753 W" in client.get("/partials/dashboard-table").data.decode()

    def test_power_page_has_the_supply_and_the_outlets(self, inst_app):
        client = inst_app.test_client()
        login(client)
        assert client.get("/service/pdb?layout=dish").headers["Location"].endswith("/power/analog?layout=dish")
        assert client.get("/service/power").headers["Location"].endswith("/power/analog")
        body = client.get("/power/analog").data.decode()
        assert "Dish supply" in body and "48.10 V" in body and "PDU outlets" not in body
        body = client.get("/power/rack").data.decode()
        assert "PDU outlets" in body and "750 W" in body and "Dish supply" not in body
        part = client.get("/partials/power-outlets").data.decode()
        assert "PDU outlets" in part and "<html" not in part
        assert "48.10 V" in client.get("/partials/power-supply").data.decode()

    def test_badges_appear_in_the_strip_when_configured(self, inst_app, client):
        login(client)
        strip = client.get("/partials/menu").data.decode()
        assert 'aria-label="Switch: degraded"' in strip and 'href="/switch"' in strip
        assert "PATH" not in strip and 'href="/power/analog"' in strip and "Analog power" in strip
        assert 'aria-label="Rack power: up"' in strip and 'href="/power/rack"' in strip

    def test_unconfigured_page_says_how(self, client):
        login(client)
        body = client.get("/").data.decode()
        assert "instrument.prometheus_url" in body
        strip = client.get("/partials/menu").data.decode()
        assert 'aria-label="Switch:' not in strip and 'aria-label="Rack power:' not in strip
        assert "Server" not in client.get("/nodes").data.decode()
