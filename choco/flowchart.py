"""The front page's flowchart: where every card, link and label of the signal
path sits (:func:`flow_diagram`), from :func:`choco.instrument.overview`.
The template draws the SVG from these positions; colour is a tone.
"""

from __future__ import annotations

import re

from .tones import node_tone, worst_tone

#: A node mode's word on its card and the card's tone, for the modes that
#: show (normal shows nothing): the same words and tones as the templates'
#: mode_word / mode_tone macros.
_MODE_CARD = {"maintenance": ("maint", "maint"), "development": ("dev", "dev")}


def _mode_card(state: dict | None, tone: str) -> tuple[str, str]:
    """The suffix for a node's status line and its card's tone: a node
    not in normal mode says so, and a healthy one takes the mode's tone."""
    word, mode_tone = _MODE_CARD.get((state or {}).get("mode"), ("", tone))
    return (f" · {word}" if word else ""), (mode_tone if tone == "ok" else tone)


def _fmt_gbps(v) -> str:
    return f"{v / 1e9:.1f}" if isinstance(v, (int, float)) else ""


def _link_width(bps) -> float | None:
    """A link's stroke width for its rate: 1.5 px idle to 5 px at 100 Gb/s."""
    return round(1.5 + 3.5 * min(bps / 1e11, 1.0), 2) if isinstance(bps, (int, float)) and bps > 0 else None


def _dish_span(feeds: list[dict]) -> str:
    named = [f["dish"] for f in feeds if f["label"]]
    return f"{named[0]}–{named[-1]}" if len(named) > 1 else (named[0] if named else "—")


_VERSION_RE = re.compile(r"\+(\d+)\.g([0-9a-f]+)")


def short_build(branch: str | None, version: str | None, width: int = 15) -> str:
    """``chord`` + ``chord.2021.10+1242.g340808ce76`` -> ``chord +1242``;
    the branch alone, cut to *width*, when both do not fit."""
    m = _VERSION_RE.search(version or "")
    text = f"{branch} +{m.group(1)}" if branch and m else branch or version or "—"
    if len(text) > width:
        text = branch if branch and len(branch) <= width else text[:width - 1] + "…"
    return text


#: Geometry of the flowchart, in SVG user units: a gutter of stage labels
#: on the left, one column per board (and per NIC port) to its right, the
#: stages stacked top to bottom.
_W, _GUT, _X1 = 1240, 132, 1030

#: The control column to the right of the X-engines: what choco pushes to them.
_RC, _RCW = 1056, 174

_Y = {"power": 12, "bus": 76, "feeds": 92, "feed_dy": 13, "crate": 206, "board": 214, "board_h": 40,
      "switch": 320, "switch_h": 66, "node": 446, "node_h": 112, "recv": 618, "recv_h": 52,
      "files": 692, "files_h": 48, "jobs": 776, "jobs_h": 48}

_CARD_W = 250

#: The data network between the X-engines and the receivers, drawn when the
#: wiring table records it: the Dell again (``net``), then the Arista and,
#: beside it, the GNSS node.  The receivers and all below move down.
_NET = {"net": 584, "net_h": 24, "hop": 634, "hop_h": 28, "gnss": 634, "gnss_h": 52, "shift": 74}

_GNSS_W = 214


def _port_label(port: str | None) -> str:
    return (port or "—").replace("Ethernet", "Et").split("/")[0]


def _draw_data_net(Y, x0, x1, nb, node_bottoms, node_ports, hop_ports, receivers, recv_centres,
                   gnss, card, links) -> None:
    """The X-engines' products: each node's 25G port into the Dell, the
    Dell to the Arista and to the GNSS node, the Arista to the receivers."""
    N = _NET
    net, net_b, hop, hop_b = N["net"], N["net"] + N["net_h"], N["hop"], N["hop"] + N["hop_h"]
    sent = [node_ports[name]["stats"].get("in_bps") for _, _, name in node_bottoms if name in node_ports]
    # some of the Dell's ports count nothing: a sum over the others would mislead
    total = sum(sent) if sent and all(isinstance(v, (int, float)) for v in sent) else None
    tones = [node_ports[name]["tone"] for _, _, name in node_bottoms if name in node_ports]
    card(x0, net, x1 - x0, N["net_h"], worst_tone(tones),
         [{"dy": 16, "text": "Dell 400G · data network", "cls": "fl-t",
           "sub": f"{total / 1e9:.1f} Gb/s from the X-engines" if total is not None else ""}],
         "The same switch as above: the nodes' 25G ports")
    for ncx, tone, name in node_bottoms:
        p = node_ports.get(name)
        links.append({"d": f"M{ncx},{nb} V{net - 3}", "tone": worst_tone([tone, p["tone"]]) if p else "off",
                      "label": "", "w": _link_width((p or {}).get("stats", {}).get("in_bps")),
                      "title": f"{name} → {p['port']}: {p['word']}"
                               + (f", {p['stats']['in_bps'] / 1e9:.2f} Gb/s" if "in_bps" in p["stats"] else "")
                      if p else f"{name}: its 25G port is not in the wiring table"})
    if gnss:
        gx, p = x0 + _GNSS_W / 2, gnss.get("port") or {}
        card(x0, N["gnss"], _GNSS_W, N["gnss_h"], gnss.get("tone", "off"),
             [{"dy": 20, "text": gnss["name"], "cls": "fl-b", "sub": gnss.get("sub", "")},
              {"dy": 38, "text": gnss.get("line", ""), "cls": "fl-sm muted"}], gnss.get("title", ""), gnss.get("href"))
        links.append({"d": f"M{gx},{net_b} V{N['gnss'] - 3}", "tone": p.get("tone", "off"), "label": "",
                      "w": _link_width(p.get("stats", {}).get("out_bps")),
                      "title": f"{p.get('port', '?')} → {gnss['name']}: {p.get('word', 'not in the wiring table')}"})
    if not recv_centres:
        return
    by_name = {d["name"]: d for d in hop_ports}
    # the Dell's own row for the Arista is the link's far end
    up = [d for d in hop_ports if d["name"].startswith("dell")] + [d for n, d in node_ports.items() if n == "arista"]
    hx0, hx1 = recv_centres[0] - _CARD_W / 2, recv_centres[-1] + _CARD_W / 2
    mid = (hx0 + hx1) / 2
    into = [d["stats"].get("in_bps") for d in hop_ports if d["name"].startswith("dell")]
    into = [v for v in into if isinstance(v, (int, float))]
    card(hx0, hop, hx1 - hx0, N["hop_h"], worst_tone([d["tone"] for d in hop_ports]),
         [{"dy": 18, "text": "Arista 100G", "cls": "fl-t",
           "sub": f"{sum(into) / 1e9:.2f} Gb/s from the Dell" if into else ""}],
         "The Arista 7060CX, between the Dell and the receivers")
    links.append({"d": f"M{mid},{net_b} V{hop - 3}", "tone": worst_tone([d["tone"] for d in up]), "label": "",
                  "title": "Dell → Arista: " + (", ".join(f"{d['port']} {d['word']}" for d in up) or "not recorded")})
    for d, rcx in zip(receivers, recv_centres):
        p = by_name.get(d["name"])
        links.append({"d": f"M{rcx},{hop_b} V{Y['recv'] - 3}", "tone": p["tone"] if p else "off", "label": "",
                      "w": _link_width((p or {}).get("stats", {}).get("out_bps")),
                      "title": f"Arista {p['port']} → {d['name']}: {p['word']}" if p else
                      f"Arista → {d['name']}: the port is not recorded"})


def flow_diagram(view: dict, stages: dict, root: str = "") -> dict:
    """Positions for the flowchart, top to bottom: the analog power, the
    feeds (by PDB power), the CRS boards, the switch, the X-engine nodes, the
    receiver and the files.  One column per board above the switch and one
    per NIC port below it, so every link is a straight drop.

    *view* is :func:`overview`.  *stages* gives each lane's label,
    ``{key: {"title", "tone", "word", "href", "notes"}}`` for ``power``,
    ``pdb``, ``fpga``, ``switch``, ``xengine``, ``recv`` and ``files``, and
    three lists of ``{"name", "sub", "line", "tone", "title", "href"}``
    cards: ``power_cards`` (the first feeds the second), ``control_cards``
    (what choco pushes to the X-engines, beside them; one named ``BFFS``
    gets the loop from the files) and ``job_cards`` (the jobs that read the
    files, under them; lane ``processing``).  ``gnss_card`` is the GNSS
    node's card, on the data network.  *root* prefixes the links to node pages.
    Everything returned is numbers and words; the template only draws.
    """
    net_links = view.get("links") or []
    node_ports = {d["name"]: d for d in net_links if d["port"].startswith("etp")}
    hop_ports = [d for d in net_links if d["port"].startswith("Ethernet")]
    has_net = bool(node_ports)
    Y = {k: v + _NET["shift"] if has_net and k in ("recv", "files", "jobs") else v for k, v in _Y.items()}
    boards, nics, hosts = view["boards"], view["nics"], view.get("hosts", {})
    x0, x1 = _GUT, _X1
    ncol = max(len(boards), len(nics), 8)
    colw = (x1 - x0) / ncol

    def cx(i):
        return x0 + colw * (i + 0.5)

    cards, links, ticks, feeds, texts = [], [], [], [], []

    def card(x, y, w, h, tone, lines, title="", href=None, folder=False):
        cards.append({"x": x, "y": y, "w": w, "h": h, "tone": tone, "title": title, "href": href,
                      "folder": folder, "tx": x + w / 2, "lines": lines})

    # power: the first card feeds the second; the PDB card's bus feeds every board column
    pcards = stages.get("power_cards") or []
    pdb_x = None
    for k, pc in enumerate(pcards[:3]):
        x = x1 - _CARD_W if k == 2 else x0 + k * (_CARD_W + 44)
        card(x, Y["power"], _CARD_W, 48, pc.get("tone", "off"),
             [{"dy": 19, "text": pc["name"], "cls": "fl-b", "sub": pc.get("sub", "")},
              {"dy": 36, "text": pc.get("line", ""), "cls": "fl-t muted"}],
             pc.get("title", ""), pc.get("href"))
        if k == 1:
            pdb_x = x + _CARD_W / 2
    if len(pcards) > 1:
        y = Y["power"] + 24
        links.append({"d": f"M{x0 + _CARD_W},{y} L{x0 + _CARD_W + 42},{y}", "tone": pcards[0].get("tone", "off"),
                      "label": "", "title": f"{pcards[0]['name']} → {pcards[1]['name']}"})
    pdb_tone = (stages.get("pdb") or {}).get("tone", "off")
    bus = None
    if boards and pdb_x is not None:
        drops = " ".join(f"M{cx(i)},{Y['bus']} V{Y['feeds'] - 8}" for i in range(len(boards)))
        bus = {"d": f"M{pdb_x},{Y['power'] + 48} V{Y['bus']} M{cx(0)},{Y['bus']} H{cx(len(boards) - 1)} {drops}",
               "tone": pdb_tone}

    # feeds and boards, one column each
    free_ports = view.get("board_ports") or []
    by = Y["board"]
    for i, b in enumerate(boards):
        c = cx(i)
        for k, f in enumerate(b["feeds"]):
            # one dot, two facts: the fill is the PDB power, the colour the flag
            tone = ("none" if f["flagged"] is None else "bad" if f["flagged"] else "ok") + "-" + \
                ("on" if f["power"] else "off" if f["power"] is False else "none")
            state = ("power on" if f["power"] else "power off" if f["power"] is False
                     else "PDB state unknown" if f["in_pdb"] else "not in the PDB table")
            state += ("; bffs: no state" if f["flagged"] is None else
                      f"; flagged ({f['flag_why']})" if f["flagged"] and f["flag_why"] else
                      "; flagged" if f["flagged"] else "; good")
            feeds.append({"x": c, "y": Y["feeds"] + k * Y["feed_dy"], "tone": tone,
                          "text": f["label"] or "—",
                          "title": f"{f['label']} · slot {b['slot']} ADC {f['adc']}: {state}" if f["label"]
                          else f"slot {b['slot']} ADC {f['adc']}: no dish"})
        top = Y["feeds"] + len(b["feeds"]) * Y["feed_dy"] - 6
        links.append({"d": f"M{c},{top} V{by - 2}", "tone": "ok" if b["tone"] == "ok" else "off", "label": "",
                      "title": f"feeds → crate slot {b['slot']}"})
        # the card is the board as fpga_master sees it; the link below it, the switch port
        card(c - colw / 2 + 3, by, colw - 6, Y["board_h"], b["board_tone"],
             [{"dy": 17, "text": f"slot {b['slot']}", "cls": "fl-t" + (" muted" if b["board_tone"] == "off" else "")},
              {"dy": 31, "text": f"{_dish_span(b['feeds'])[:1]} · {b['pol']}", "cls": "fl-sm muted"}],
             f"crate slot {b['slot']} (source_id {b['source_id']}), {_dish_span(b['feeds'])} {b['pol']}: "
             f"{b['board_word']}" + (f" ({b['board_facts']})" if b["board_facts"] else "") + f"; link {b['word']}",
             (stages.get("fpga") or {}).get("href"))
        sy = Y["switch"]
        # without the slot's port, the unplaced board ports stand in, in
        # port order and dashed: each carries a board, not this one
        guess = free_ports[i] if b["port"] is None and i < len(free_ports) else None
        src = guess or b
        links.append({"d": f"M{c},{by + Y['board_h']} V{sy - 3}", "tone": src["tone"], "dash": guess is not None,
                      "label": _fmt_gbps(src["stats"].get("in_bps")) if src["stats"].get("up") else
                      src["word"] if guess or b["port"] else "",
                      "w": _link_width(src["stats"].get("in_bps")),
                      "lx": c, "ly": (by + Y["board_h"] + sy) / 2 + 3,
                      "title": f"{guess['port']}: {guess['word']}; it receives a board, which one is not recorded"
                      if guess else f"slot {b['slot']} → {b['port'] or '?'}: {b['word']}"})
        ticks.append({"x": c, "y": sy, "tone": src["tone"], "label": _port_label(src["port"]), "ly": sy + 15})

    # switch → NIC ports → nodes
    sb = Y["switch"] + Y["switch_h"]
    ny = Y["node"]
    groups: list[dict] = []
    for i, x in enumerate(nics):
        c = cx(i)
        ticks.append({"x": c, "y": sb, "tone": x["sw_tone"], "label": _port_label(x["port"]),
                      "ly": sb - 7})
        links.append({"d": f"M{c},{sb} V{ny - 3}", "tone": x["sw_tone"] if x["sw_tone"] != "ok" else x["nic_tone"],
                      "label": _fmt_gbps(x["sw"].get("out_bps")) if x["sw"].get("up") else x["sw_word"],
                      "w": _link_width(x["sw"].get("out_bps")),
                      "lx": c, "ly": (sb + ny) / 2 + 3,
                      "title": f"{x['port']} → {x['node']} port {x['nic_port']}: switch {x['sw_word']}, NIC {x['nic_word']}"
                               + (f", {x['nic']['pps'] / 1e6:.2f} Mpps" if isinstance(x["nic"].get("pps"), float) else "")})
        ticks.append({"x": c, "y": ny, "tone": x["nic_tone"], "label": f"p{x['nic_port']}", "ly": ny + 13,
                      "title": f"{x['node']} DPDK port {x['nic_port']}: {x['nic_word']}"})
        if not groups or groups[-1]["name"] != x["node"]:
            groups.append({"name": x["node"], "cols": []})
        groups[-1]["cols"].append(i)
    node_bottoms = []
    for g in groups:
        h = hosts.get(g["name"]) or {"status": None}
        left, right = cx(g["cols"][0]) - colw / 2 + 4, cx(g["cols"][-1]) + colw / 2 - 4
        pline = f"{h['watts']:.0f} W" if h.get("watts") is not None else ""
        suffix, tone = _mode_card(h, node_tone(h))
        status = (h.get("status") or "not in nodes.yaml") + suffix
        card(left, ny, right - left, Y["node_h"], tone,
             [{"dy": 30, "text": g["name"], "cls": "fl-b"},
              {"dy": 44, "text": status, "cls": "fl-sm muted"},
              {"dy": 59, "text": short_build(h.get("branch"), h.get("version")), "cls": "fl-sm mono"},
              {"dy": 74, "text": pline, "cls": "fl-sm muted"}],
             f"{g['name']}: {status}" + (f" · kotekan {h['version']}" if h.get("version") else "")
             + (f" ({h['commit'][:10]})" if h.get("commit") else ""),
             f"{root}/pipeline/{h['group']}/{g['name']}" if h.get("group") else None)
        # the link is the data the node sends, which no mode stops: its
        # health, not the card's mode tone
        node_bottoms.append(((left + right) / 2, node_tone(h), g["name"]))

    # receiver(s) and files
    downstream = view.get("downstream") or []
    shown = downstream[:3]
    total = len(shown) * _CARD_W + max(len(shown) - 1, 0) * 20
    rx0 = (x0 + x1) / 2 - total / 2
    if has_net and stages.get("gnss_card"):
        rx0 = max(rx0, x0 + _GNSS_W + 24)
    recv_centres = []
    for k, d in enumerate(shown):
        h = hosts.get(d["name"]) or d
        x = rx0 + k * (_CARD_W + 20)
        rx_bps = h.get("rx_bps")
        line = " · ".join([short_build(h.get("branch"), h.get("version"))] +
                          ([f"receiving {rx_bps / 1e9:.2f} Gb/s"] if isinstance(rx_bps, (int, float)) else []))
        suffix, tone = _mode_card(d, node_tone(d))
        card(x, Y["recv"], _CARD_W, Y["recv_h"], tone,
             [{"dy": 20, "text": d["name"], "cls": "fl-b",
               "sub": (d.get("status") or "?") + suffix},
              {"dy": 38, "text": line, "cls": "fl-sm muted"}],
             f"{d['name']}: {d.get('status') or '?'}" + (f" · kotekan {h['version']}" if h.get("version") else ""),
             f"{root}/pipeline/{d['group']}/{d['name']}" if d.get("group") else None)
        recv_centres.append(x + _CARD_W / 2)
    target = recv_centres[0] if recv_centres else (x0 + x1) / 2
    nb = ny + Y["node_h"]
    if has_net:
        _draw_data_net(Y, x0, x1, nb, node_bottoms, node_ports, hop_ports, shown, recv_centres,
                       stages.get("gnss_card"), card, links)
    else:
        for ncx, tone, name in node_bottoms:
            mid = (nb + Y["recv"]) / 2
            links.append({"d": f"M{ncx},{nb} C{ncx},{mid} {target},{mid} {target},{Y['recv'] - 3}",
                          "tone": tone if recv_centres else "off", "label": "",
                          "title": f"{name} → {shown[0]['name'] if shown else 'receiver'}"})
    fs = stages.get("files") or {}
    if recv_centres:
        links.append({"d": f"M{target},{Y['recv'] + Y['recv_h']} V{Y['files'] - 3}", "tone": fs.get("tone", "off"),
                      "label": "", "title": "the receiver writes the N² files"})
    card(target - _CARD_W / 2, Y["files"], _CARD_W, Y["files_h"], fs.get("tone", "off"),
         [{"dy": 20, "text": "N² files", "cls": "fl-b", "sub": fs.get("word", "")},
          {"dy": 37, "text": fs.get("line", "full · subset"), "cls": "fl-sm muted"}],
         f"The N² files: {fs.get('word', '')}", fs.get("href"), folder=True)

    # control: beside the X-engines, an arrow into them from each card
    ccards = stages.get("control_cards") or []
    if ccards:
        texts.append({"x": _RC, "y": ny - 8, "text": "Control", "cls": "ht"})
        ch = (Y["node_h"] - 5 * (len(ccards) - 1)) / len(ccards)
        for k, cc in enumerate(ccards):
            y = ny + k * (ch + 5)
            card(_RC, y, _RCW, ch, cc.get("tone", "off"),
                 [{"dy": min(ch / 2 - 1, 15), "text": cc["name"], "cls": "fl-b", "sub": cc.get("sub", "")},
                  {"dy": min(ch - 6, 29), "text": cc.get("line", ""), "cls": "fl-sm muted"}],
                 cc.get("title", ""), cc.get("href"))
            links.append({"d": f"M{_RC},{y + ch / 2} L{x1},{y + ch / 2}", "tone": cc.get("tone", "off"),
                          "label": "", "title": cc.get("title", "")})
            if cc["name"] == "BFFS":
                fy = Y["files"] + Y["files_h"] / 2
                links.append({"d": f"M{target + _CARD_W / 2},{fy} H{_RC + _RCW / 2} V{y + ch + 3}",
                              "tone": cc.get("tone", "off"), "label": "subset files", "lx": (target + _CARD_W / 2 + _RC + _RCW / 2) / 2,
                              "ly": fy - 5, "title": "bffs reads the subset files and flags feeds in every X-engine"})

    # the jobs that read the files, under them
    jcards = stages.get("job_cards") or []
    if jcards:
        jw = min(_CARD_W, ((x1 - x0) - 16 * (len(jcards) - 1)) / len(jcards))
        jx0 = (x0 + x1) / 2 - (len(jcards) * jw + 16 * (len(jcards) - 1)) / 2
        fb = Y["files"] + Y["files_h"]
        for k, jc in enumerate(jcards):
            x = jx0 + k * (jw + 16)
            card(x, Y["jobs"], jw, Y["jobs_h"], jc.get("tone", "off"),
                 [{"dy": 20, "text": jc["name"], "cls": "fl-b", "sub": jc.get("sub", "")},
                  {"dy": 37, "text": jc.get("line", ""), "cls": "fl-sm muted"}],
                 jc.get("title", ""), jc.get("href"))
            mid = (fb + Y["jobs"]) / 2
            jcx = x + jw / 2
            links.append({"d": f"M{target},{fb} C{target},{mid} {jcx},{mid} {jcx},{Y['jobs'] - 3}",
                          "tone": jc.get("tone", "off") if jc.get("tone") in ("ok", "warn", "bad") else "off",
                          "label": "", "title": f"{jc['name']} reads the files"})

    # stage lanes, in the gutter
    lane_y = {"power": Y["power"], "pdb": Y["bus"], "fpga": Y["crate"], "switch": Y["switch"],
              "xengine": Y["node"], **({"datanet": _NET["net"]} if has_net else {}), "recv": Y["recv"], "files": Y["files"], "processing": Y["jobs"]}
    lanes = []
    for key, y in lane_y.items():
        s = stages.get(key)
        if not s:
            continue
        word = s.get("word", "")
        lanes.append({"key": key, "y": y, "title": s.get("title", key), "word": word, "tone": s.get("tone", "off"),
                      "href": s.get("href"), "notes": s.get("notes", [])[:3],
                      "pill_w": max(44, 6.4 * len(word) + 20) if word else 0})
    sx, sw = x0 - 4, x1 - x0 + 8
    tops = [t for t in ticks if t["y"] == Y["switch"]]
    bottoms = [t for t in ticks if t["y"] == sb]
    mesh = [f"M{a['x']},{Y['switch'] + 20} L{b['x']},{sb - 20}" for a in tops for b in bottoms] \
        if len(tops) * len(bottoms) <= 400 else []
    return {
        "width": _W if ccards else x1 + 10,
        "height": (Y["jobs"] + Y["jobs_h"] if jcards else Y["files"] + Y["files_h"]) + 12,
        "lanes": lanes, "cards": cards, "texts": texts,
        "feeds": feeds, "links": links, "ticks": ticks, "bus": bus,
        "crate": {"x": x0 - 4, "y": Y["crate"], "w": x1 - x0 + 8, "h": Y["board_h"] + 16} if boards else None,
        "switch": {"x": sx, "y": Y["switch"], "w": sw, "h": Y["switch_h"], "mesh": mesh,
                   "cx": (x0 + x1) / 2, "cy": Y["switch"] + Y["switch_h"] / 2 + 4,
                   "label": (stages.get("switch") or {}).get("label", "")},
    }
