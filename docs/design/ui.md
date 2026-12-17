# Front page, service strip, service pages and monitoring endpoints

Design rationale moved out of CLAUDE.md (2026-09).  Historical: the
measurements and dates are from when each part was built.

## Front page & URL layout

``/`` is the instrument page (since 2026-10-26; see
[instrument.md](instrument.md)), not the node dashboard: node
management lives under ``/nodes/*`` — the dashboard at ``/nodes``, the
``nodes.yaml`` registry editor at ``/nodes/edit``, the node page at
``/nodes/edit/<key>``, the start and mode controls, the node-status
partial and the node-logs partial (kotekan's ``/logs`` buffer, read per
request like the pipeline partial, 2026-11-05) — and the config library under ``/configs`` (the files under the
configs directory with the nodes that render or include each, a New-file
form, and in the page head the "Pull chord from GitHub" button that mirrors
kotekan's ``config/chord/`` into the library as one validated set, see
[sync.md](sync.md)) and ``/configs/edit/<path>`` (one file; a save is checked
against every node that uses it first, see [sync.md](sync.md)).  Config *text* is edited
only in the library: the node page has no textarea (2026-10; the textarea's
prominent Save button next to the file selector's small Use button invited
saving the old text instead of applying the selection).  The node page names
the file it renders, says which other nodes share it, and carries the
selector that changes it (a nodes.yaml edit, so the cluster is paused as the
registry editor's banner says), a Re-push control, and a one-off that starts
a chosen library file without recording it.  The group editor
(``/nodes/edit-group/<group>``, one textarea broadcast to a group) was
removed with it: a group shares one library file now.  Everything that opens
an editor is an explicit button with a tooltip — "Edit config" beside the
file name on the node page, "Edit" per row on the library page, "Edit
nodes" / "Edit configs" in the dashboard header — never a bare clickable
name.  The dashboard table itself only names each node's file: a per-row
editor button made the page too busy, and the header button is one click
away.  Until 2026-10-26 ``/`` was a services table (``landing.html``, one row per
header badge with the timer's next run and the sky-map card); the
instrument flowchart replaced it, carrying each badge's state on its stage
or card, and the sky map stayed on the MAP page.  Login lands on ``/`` and the CHOCO
brand mark links there; the way to the dashboard is the menu's NODES item
(see the service-status-strip section) — plus the X-engine lane and, on the standalone pipeline/plot pages, which have no strip, a plain Nodes
nav link (``.brand.secondary``); the dashboard table only names each
node and its file, with the Pipeline and Node buttons per row.  One
test-visible consequence: the CSRF
token is seeded lazily by the ``csrf_token`` context processor, so a session
is established by fetching a page that renders a CSRF form (the dashboard),
not the front page.

**The updatable panel (2026-11-05).**  Below the dashboard's group tables,
one row per updatable endpoint across the fleet (``updatable.fleet_rows``,
``/partials/updatable``, polled every 5 s): the desired value (the rendered
block with the node's override merged over it, the merge ``desired_config``
does, without its deep copy of the whole config), who sets it (library,
override and on which nodes, or the job whose ``JOBS`` entry ``pushes`` it)
and a tag per node from the worker's last live read: ok when the node runs
the desired value, warn when it runs another or has no such endpoint, off
with no current read (not STARTED, a failed read, or one older than
``LIVE_MAX_AGE_S``), info for an endpoint only the live config has.  Values
that differ between nodes get a line each, so a stray override shows (the
first look found cx27 holding ``rfi_second_stage_enabled`` with
``valid_at_time_ns: 1``, which RfiFrameMask ignores as before its start).
Built as step one of three, read-only: the user's plan is to set one value
on every node that renders it from here, switches (a bool ``enabled`` and
at most ``valid_at_time_ns``, ``updatable.is_switch``) as toggles, and to
reset an override to the library's value.

## Service status strip

Three small monitors feed the strip, all ``monitor.PolledMonitor`` subclasses
(one greenlet each, a 30 s interval, ``poll_if_stale`` for a page being
watched; 2026-10, until then each carried its own copy of that loop):
``fpga.FpgaMonitor`` (HTTP poll of fpga_master's ``/status`` + ``/get-
frame0-time``; also records the daemon's ``state`` / ``start_result``),
``powerdb.PdbMonitor`` (same shape; polls power_db's ``/status`` +
``/channel_states`` and decodes per-channel power via
``pdbmap.decode_out_bytes``, the daisy-chain convention bffs's power source
shares, verified against the live controller) and ``datafiles.DataFileScan``
(the DATA badge — see the data-file bullet) — and ``jobstatus`` supplies a
generic on-demand ``job_status(service_unit, state_file, stale_after_s)``
helper for the oneshot jobs (EOP, bffs, calibration).  ``job_status`` combines
two cheap signals without parsing any timestamps: ``systemctl show``'s
``Result`` (the only reliable "last run failed" signal;
``ExecMainExitTimestamp`` is tested for emptiness only, to detect never-run)
and the job state file's mtime — plus ``ExecMainStatus`` to split failures by
the shared exit-code convention: exit 2 reports ``degraded`` (yellow —
dependency/input trouble, self-heals), anything else ``failed`` (red — needs a
human).  A run in progress (``ActiveState`` ``activating``) carries no verdict
at all — systemd resets ``Result`` and ``ExecMainStatus`` and blanks
``ExecMainExitTimestamp`` the moment a run starts, verified against a unit
that had just failed — so ``job_status`` remembers each unit's last completed
snapshot (``jobstatus._LAST_COMPLETED``, process-local, rebuilt by the 5 s
poll) and reports that, flagged ``running`` for the tooltip, instead of
dropping to grey for the length of every run (bffs runs ~6-20 s of every 30 s,
the waterfall ~50 s of every 2 min); a fresh process shows ``running`` until
the first completion it sees.  With ``stale_after_s`` set (EOP: 25 h — the job rewrites its state
file on every successful daily run) an old mtime downgrades health to
``stale``; without it (bffs — state rewritten only when the bad-feed list
*changes*; calibration — a night without gains is silent by design) the
mtime is informational only.  The cluster itself is the strip's first badge:
NODES (``web._nodes_health``, linking to the ``/nodes`` dashboard) rolls per-
node status up to one colour — green when every node is STARTED, red when
every node is DOWN, grey with no nodes or nothing polled yet (all UNKNOWN),
and yellow for everything between (some up, all idle, or a mix), with the
exact started/idle/down/maintenance counts in the tooltip; ``node.status`` is
kept fresh by the sync poll, so this is an in-memory sweep.  All badges are
surfaced by ``/partials/services``, rendered into ``_services_status.html``
(the shared tone macros and the ``tag()`` component in
``_service_macros.html``; see the palette bullet below), and included from
``base.html`` above the nav for authenticated users (htmx polls every 30s).
Both monitors are instantiated unconditionally so the UI is uniform; if
``fpga_master.host/port`` (or ``pdb.host/port``) are absent the badge renders
as ``unconfigured`` and the greenlet doesn't spawn.  The ``fpga_master`` and
``pdb`` blocks are **top-level** in ``config.yaml`` (``fpga_master`` was
nested under ``eop`` historically, and ``pdb`` was called ``psu`` before the
rename); ``app.load_config`` refuses the legacy ``psu:`` block and
``eop.fpga_master_host`` / ``eop.fpga_master_port`` keys, naming the
replacement, as it does the eop job's own settings, which moved to
``/etc/choco/eop.yaml`` in 2026-10.  The
jobs' files are read from ``<state_dir>/<job>/`` by name (``state_dir`` in
config.yaml, default ``/var/lib/choco``; see jobs.md); the per-job blocks
carry only ``service_unit`` (and ``bffs.control``).

**One DATA badge for the mounts and the renderer (2026-10-05).**  The
waterfall job first had a WF badge of its own, on the argument that DATA
answers "can I see the mounts" and WF "is the renderer keeping up"
(waterfall.md).  In use the two were read together anyway — a dead mount
shows in both, and the renderer's page was a detour from the files page it
linked back to — so the job's registry entry now names the page it is shown
on (``page: /files``) and has no badge or landing row of its own;
``/service/waterfall`` redirects there.  The joint tag (``data_tone`` /
``data_word`` in ``_service_macros.html``) shows the worse half — bad over
warn over off over ok, the mounts on a tie, since a dead mount is what
explains a degraded renderer — and prefixes the renderer's word, so the old
two-badge reading survives in one tag: ``down`` is the mounts, ``waterfall
degraded`` is the renderer behind healthy mounts, ``waterfall failed`` a
renderer bug; the tooltip and the landing row carry both halves.
``/api/status`` and ``/metrics`` keep ``data`` and ``waterfall`` apart: they
have different state vocabularies and alert rules key on the names.

The acquisition-notes job (2026-10-13) went straight into the same tag: it
writes the READMEs the ``/files`` table opens, so its status is a section of
that page (status block, journal) and the tag takes a list of jobs,
``[word, snapshot]`` each, worst first-listed on a tie: ``notes failed`` is
the notes job behind healthy mounts and a healthy renderer.

**TRANSITS (2026-11-04).**  ``gnss.TransitMonitor`` polls kvand's gnss-fengine
service for its transit forecast (``GET /transit_windows``, schema
``chord-gnss-transit-windows/0``, two hours ahead, refreshed every 5 min) and
keeps the latest document; a failed poll keeps it too, so the page shows the
last forecast with the error.  The service's ``/metrics`` is scraped by
Prometheus directly, so choco adds no ``choco_gnss_*`` numbers: Grafana has
the history and choco the forecast, which Prometheus cannot hold.  The monitor
checks the schema string and the fields a page reads (``check_forecast``) and
reports anything else as ``degraded`` rather than crash, since the interface
is a draft on kvand's side; ``stale`` is a forecast older than 15 min (three
missed refreshes).  The forecast's boresight is fixed by the service's own
arguments, not read from the pointing, so the monitor compares it with the
pointing job's array value (``dish_coelev_deg``: −27.3 is az 180, el 62.7)
and reports a disagreement over 0.5° as ``degraded``: the one way the
forecast is wrong without saying so, and the one thing choco can tell that
Grafana cannot.  ``gnss.summarize`` reads a forecast for one moment (the
page, the badge, ``/api/transits`` and the FPGA gains card all read the same
function) and ``gnss.timeline`` lays it out for the page's inline SVG: no
plotting library, the palette tokens as CSS classes, so it follows the theme.
"New passes" are those the current forecast predicts inside the previous
forecast's horizon that the previous one did not (same satellite within 5 min
of the closest approach is the same pass, since a refreshed TLE moves a pass
by seconds).  The first version counted every pass the previous forecast
lacked, so the far end that each 5-min refresh adds was always "new" and the
note never went away; a refresh with nothing new now clears it (review,
2026-11-04).  Only an ``ok`` forecast is advice: ``to_dict`` gives no sky
state, next transit or gain window otherwise, and the F-engine page's gains
card says why instead.  ``check_forecast`` checks the type of every field the
pages compute with, so a malformed answer is ``degraded`` at the poll rather
than a 500 on every page that reads the menu.  Local times come from the
site's zone, ``waterfall.timezone``, shared with the waterfall viewer.  The quiet windows offered for a gain measurement are the ``all``
windows at least ``gnss.min_quiet_s`` (600 s) long that are still ahead, a
window already begun counted by its remainder.

**The menu (2026-11-04).**  The strip became a menu: an aside at the left of
every page (``base.html``, ``_menu.html``, ``web.MENU``), the pages in six
groups -- Instrument, Power, Positioning, Calibration, Data, Config -- each
item the service's quiet tag where a monitor or a job stands behind it (the
same macros, the same ``aria-label`` and tooltip) and a plain link otherwise,
the current page's item marked, and at the foot the presence line, logout and
the theme toggle (the foot is outside the polled region, so the toggle keeps
its listener).  The strip had ten badges, mixed monitors with jobs, and the
pages behind it mixed concerns: the power page carried the PDB grid, the
supplies and a channel-map cross-check that re-renders a kotekan config on
every load.  The power pages are by chain now: ``/power/analog`` (the PDB
grid, the Keysight dish supply, the channel map and its cross-check, which
only that page renders) and ``/power/rack`` (the Raritan PDU, with an item of
its own whose dot is the PDU as Prometheus last read it); ``/fpga`` for the
F-engine; the old routes redirect, and the job pages keep ``/service/<name>``.
The items are in the body weight and mixed case, with labels that say what
the page is (Feed flags, Acquisitions, Sky maps), not the strip's
upper-case badge names; a page's first split into ``/power/pdb``,
``/power/supplies`` and ``/power/map`` lasted a day (user, 2026-11-04).  ``/partials/menu`` replaces ``/partials/services``: it
renders the items with their badges on load and every 30 s, the current page
read from ``HX-Current-URL`` so the mark survives the swap; a page's first
paint includes the items without health.  The menu is full height and sticky
on a monitor; below 1024 px it is a bar above the page with the items as a
wrapped row, the old strip's shape; ``?wall=1`` hides it.

**The beam pages (2026-12-09).**  Data has three: Tracking beams
(``/beams``, was Beams), Incoherent beam (``/incoherent``) and Triggered
dumps (``/triggers``).  The last two were one page, Triggering, with the
search's candidates and the relayed triggers side by side above the
waterfall.  The user split it: the incoherent beam page is the search (its
waterfall, its events, the daily stack of the events), the triggers page
is the dumps, whatever sent them, and each event will get a plot of its
dump.  ``/beam`` and ``/triggering`` redirect to ``/incoherent``, which
kept the waterfall.

## Service pages

each badge links to a ``/service/<name>`` detail page, all keyed off the
``web._service_registry()`` allowlist (``choco`` / ``eop`` / ``bffs`` /
``calibration`` / ``mapmaker``, plus the monitor pages ``fpga`` / ``pdb``) — page
slugs are looked up there, never passed to journalctl raw.  An entry with a
``page`` is shown on that page instead (the waterfall on ``/files``, below
the scan: its status block, then the state file and journal from
``_service_tail.html``, the partial ``service.html`` ends with too) and
``/service/<name>`` redirects there, ``?lines=`` and all.  A job page
(``service.html``) shows common unit facts (``job_status`` detail plus the
timer's next/last run via ``jobstatus.timer_status`` — systemd's own timestamp
strings, displayed never parsed), a per-service summary read from the job's
JSON state file (``jobstatus.read_state_json``: bffs element grid — every
element of the recorded axis, eight to a column in kotekan's order, good/bad
with the flagging source on hover, ``jobdetail.element_grid``; the bad list alone
for a state file that predates the axis — + recent transitions, EOP table
span, calibration last transit; one summariser per service in
``jobdetail.JOB_DETAILS``, one ``_detail_<name>.html`` each, both behind
``web._service_detail``), a collapsed ``<details>`` dump of the **raw** state-
file JSON (pretty-printed once at page-load, kept out of the 5 s status poll
so a large EOP table isn't re-sent), and an htmx-refreshed journal viewer
(``job_logs``, one ``journalctl -u`` subprocess; ``?lines=`` clamped to
10–1000).  Every page's status block refreshes itself every **5 s while
open**: job pages poll ``/partials/service-status/<name>`` (facts + state-file
summary), the PDB page ``/partials/service-pdb`` (facts + grid, toggles
included), the FPGA page ``/partials/service-fpga`` — the monitor partials
call ``poll_if_stale(5)`` so the hardware polls tighten only while someone is
watching; the journal keeps its own 30 s cadence.  Failure handling is
deliberate: monitor GETs get **one quick retry** (``http.fetch(retries=1)``) so a
single dropped request doesn't flip a badge red for a whole 30 s interval;
JSON of unexpected shape is tolerated (non-dict payloads ignored,
``_fetch_states`` raises ValueError so garbage and unreachable take the same
error path); a PDB poll failure keeps the last-known grid with an explicit
"showing stale states" banner; and ``web._service_detail`` wraps all state-
file summarising so corrupt job state degrades to "no summary", never a 500.

The CALIBRATION page (eigencal's page until 2026-12) reads the job's
``run.json`` the same way (``jobdetail.calibration_detail``): a **Last run**
fact with a status tag and the reason, the **Pipeline** fact (the run record
of the nightly pipeline on the calibration host, which the job copies), the
**last night** (solved fraction of the band, inputs, sent or not, the copy's
name) and the list of copies — so "why has it sent nothing?" is answered on
the page.  Below the facts a **Latest gains** card, loaded on its own like
the FPGA gains card, puts the newest copy's datasets (``gain`` complex with
the plotter's abs/arg selector, ``weight``) in the shared plot panel via
``fpga.FileArchive`` and ``/api/calibration/gain-data``, with a full-screen
page and a download link.

**Who is here (2026-10).**  ``web._note_presence`` records every
authenticated request in process (``app.config["presence"]``): the user, the
time, the page (for an htmx poll, the page it belongs to from
``HX-Current-URL``), and whether it was an action (a page load or POST) or
only a poll.  The nav's username is ``/partials/presence`` on a 60 s poll:
the operator's own name, "· N others" when others were seen within
``PRESENCE_WINDOW_S`` (10 min), and the list in the tooltip with each
person's page and how long since they last acted ("page open" for a tab
that only polls).  Ephemeral like every other runtime fact; stale entries
are dropped as the list is built.

The BFFS page additionally reads the job's per-run file (``run.json`` in
its state directory; see jobs.md) through
``jobdetail.bffs_detail`` / ``_bffs_run_summary``: a **Last run** fact (status
pill, time, bad count, whether it was sent, the degraded reasons or the
error) and an **N² file** fact (the file used, its age, or why none was),
then a **Sources** table — one row per configured source with a status
tag (``source_tone``: ok, degraded/skipped warn), the counts it
flagged and judged, its reason, and a one-line per-kind digest of its detail
(``jobdetail.bffs_source_summary``; unknown kinds fall back to ``key=value``).  Either
file may be missing; the page renders what it has.  The same reasons reach
the strip's badge tooltip ("why: …") and the front page's job card tooltip via
``_services_health`` → ``_run_reasons``, attached only when systemd's verdict
is degraded or failed, so the badge colour and its explanation cannot
disagree.  ``/api/nodes`` entries carry the sync loop's live ``status``
beside the desired ``started``.

**Manual flags from the grid (2026-10).**  Unless ``bffs.control`` is
false, every cell of the element grid is a one-button form posting to
``POST /service/bffs/manual`` (login + CSRF, like the PDB toggles; one
``logger.warning`` audit line naming the operator), which adds the label to
``manual_overrides.yaml`` in the job's state directory — the file the job's
``manual`` source reads by default — or removes it (``manualflags.toggle_manual_flag``:
other keys kept, comments not, temp-file-and-rename so the job never reads
a torn file).  The label is accepted only if it is on the element axis the
state file records — the allowlist for this write, so nothing a browser
sends reaches the file unchecked.  Before writing, the route compares that
file with the one the job's ``manual`` source reported reading in
``run.json`` (a source given an explicit ``path:`` reads elsewhere) and
refuses a mismatch, or a job with no manual source, with an error notice,
since the click would otherwise land where the job never looks; with no run
file there is nothing to check against and the write proceeds.
A cell in the file but not yet in the state's bad list (the job runs every
30 s) shows a yellow inset border ("manual flag set, applied on the next
run"), so the click is visible at once and the red follows.  The reply is
the status block swapped in place plus an out-of-band notice into
``#service-flash`` (outside the polled region), or flash-and-redirect for a
plain form POST; a once-per-session confirm gate in ``service.html`` mirrors
the PDB page's.  An unreadable override file or a path mismatch renders the
grid read-only with the reason in the caption.

## Palette and status tags

Restyled 2026-10 after an audit: the original badges were fully rounded
pills in the clrs.cc web primaries (``#008000`` / ``#ff4136`` / ``#ffdc00``
/ ``#0074d9`` / ``#aaa``) with white text, which read as a row of loud
capsules even when everything was healthy, and three of the fills failed
WCAG AA (red 3.5:1, grey 2.3:1, orange 2.4:1; the strip's yellow was
white-on-yellow at 1.4:1 because ``pill_style`` hard-coded white ink).  The
strip, the dashboard and the service pages also disagreed on the badge
shape, and the colours lived as hex literals in eleven templates.

**One stylesheet, six tones.**  ``static/choco.css`` is loaded by
``base.html`` and by the standalone pipeline/plot pages, so all three share
it.  It defines the palette as tokens on ``:root`` with a ``[data-theme=
"dark"]`` block (every choco page sets ``data-theme`` explicitly, so no
``prefers-color-scheme`` block is needed): six status tones — ``ok``,
``bad``, ``warn``, ``info`` (syncing / running / not in maintenance),
``maint`` and ``off`` (unknown, not run, idle, channel off) — each in a
*solid* form (fill + ink, for switches, dots and bad grid cells) and a
*soft* form (tint + dark ink of the same hue, for tags and good cells), a
neutral ``--surface``, and the grey brand mark.  Neutrals otherwise come
from Pico's own variables (``--pico-muted-color``,
``--pico-muted-border-color``, ``--pico-background-color``) so they follow
its themes.  Every pairing meets AA at the sizes used.  Templates never
carry a hex literal for a state: ``choco/tones.py`` (``monitor_tone``,
``job_tone``, ``node_tone``, the mode and DATA rules) maps each subsystem's
health strings onto the tones, once, for the templates (they are template
globals) and for the Python that builds the front page; until 2026-12 the
templates had macros of their own, and the two had drifted (an idle node
was grey in a table and yellow on the front page).  The
``tag()`` macro turns a tone into ``class="tag tag-<tone>"``.
``_nodes_health`` still decides the strip's roll-up (all idle is ``warn``);
``node_tone`` makes a single idle node ``off``, since idle is a chosen
state, not a warning.

**Page chrome (2026-10 audit).**  One header pattern on every page,
``.page-head``: the title (with its status tag, if any) left and the page's
actions right; one note style, ``.note``, for explanatory prose (the
configs, config-editor and node pages used ``<p><small>`` and three pages
each had their own muted class); section headings are ``h3`` everywhere,
sized down to 1.15 rem in ``choco.css`` so they sit under the 1.75 rem page
title (the service pages had skipped to ``h4`` while the dashboard used
``h3``); one compact button, ``.btn-sm`` on ``secondary outline``, for every
row-level action (Pipeline, Node, Edit, Rescan, the journal refresh), with
Pico's filled primary reserved for each page's single main action (Save,
Save & Reload, Create, Apply, Log in, the FPGA Start) — the dashboard row
had mixed azure outlines, a round grey "i" and the group buttons; static
notices are ``.notice`` with ``.notice-warn`` / ``.notice-bad`` (the nodes
editor's warning, the PDB map's bad-row list, an unreachable PDB
controller, the FPGA restart caution, a failed data root), distinct from
the transient ``.flash``; ``.table-sm`` and ``.scroll-x`` replace the inline
table and figure styles.  The build-details popover opens from the version
string itself (``.version-trigger``, a dotted underline) on both the
dashboard and the node page, replacing the "i" button and the "Show build
details" button.  The dashboard row leads with the node name and lost the
Synced column (it repeated Status).  The node page's facts are three
``dl.node-facts`` lists with one fixed label column — desired flags, the
polled runtime facts (``_node_status.html`` emits dt/dd pairs into the
polled ``dl``), the file — and its forms are ``.action-row`` rows with a
fixed label.  The journal is a plain section, not the one card on the site.

**One theme choice.**  ``base.html`` pins light and the pipeline/plot pages
dark by default, but a toggle (◐, in the nav and in the standalone headers)
stores one choice under ``localStorage.chocoTheme`` that every page applies
before first paint (``chocoPipelineTheme``, the older key, is still read).
Until the operator toggles, nothing changes from the per-page defaults; once
they do, all pages follow.  Pico handles its own dark theme and
``choco.css`` carries the dark tokens, so no template needs a second set of
colours.

**Type (2026-10).**  IBM Plex Sans for the UI and IBM Plex Mono for
labels and code, vendored as latin-subset woff2 files under
``static/fonts/`` (SIL OFL, licence beside them; ~100 KB in all, five
faces: Sans 400/500/600, Mono 400/600) and declared in ``choco.css``, which
also points Pico's two family variables at them.  Vendored rather than
linked because the site must not reach an outside font host (operators'
browsers at the site may have no internet, and nothing else on the site
loads from elsewhere) and because ``system-ui`` is Segoe, SF, Ubuntu or
DejaVu depending on the desk, with very different weights and widths —
the "too bold" pills were the strip's ``<strong>`` labels rendering at 700
in whatever the OS had.  Plex has even kerning, true tabular figures (so
``table { font-variant-numeric: tabular-nums }`` lines digits up
everywhere) and a mono sibling, so dish labels line up in both faces.
Plex at 700 reads heavy, so **600 is the site's bold**: headings, ``strong``,
table headers, the tag label and the brand mark; tag words are 400 and
the tag body 500.  ``tests/test_web_pages.py::TestVendoredFonts`` serves every
file and checks the stylesheet names no external host — and that
``pyproject.toml`` lists ``static/fonts/*``, since setuptools' ``static/*``
glob does not descend.

**Section rules.**  Every ``h3`` in ``main`` carries a hairline rule below
it (``--surface-border``) with a larger top margin, so the blocks of a page
separate without boxes or tinted bars; a heading that shares a row with
controls (the PDB bus and dish heads, the journal head with its lines
picker, the files page's root headers) puts the rule on the row instead
via ``.section-head``, and the dashboard's tinted ``.group-bar`` keeps its
own treatment because it carries the group controls.

**Night sky map in the dark (2026-10 to 2026-11).**  The skymap job's card
on the MAP page carried a night render that ``base.html``'s theme script
swapped in on a dark theme.  The skymap job's strip plot was retired in
2026-11 (the site's observatory page, linked from the menu, replaced it),
and the script went with it.

**Links to other sites.**  A menu item whose href is an ``https://`` URL
(Stellarium, on GitHub Pages) is linked as it stands, never
under choco's prefix, and is never the current item.

**Scale and density (2026-10 review).**  Pico grows the base font with
the viewport — 16 px on a phone, 20 px at 1280 and 21 px on a wide monitor
— which suits a marketing page and made the control panel enormous: a
dashboard heading was about 36 px.  ``choco.css`` pins ``--pico-font-size``
to 125% at every width — 20 px unless the operator has set a different
browser default, so font preference, zoom and display scaling still apply;
this is what Pico gave at 1280 px, and 15, 16 and 18 px were each tried
and read small on the operators' monitors (a fixed px size was never
used) — h2 to 1.4 rem, h3 to 1.15 rem, table cells to
0.4 × 0.6 rem (Pico's 0.5 × 1 rem), code in table cells, fact lists and
the group bar to plain monospace (Pico's tint made the configs table a
wall of chips), and the switches to 2 × 1.125 rem.  Pico's buttons are full-width blocks;
``choco.css`` makes every button as wide as its label, since a Save or a
Log in stretched across the page read as a banner.  A row that mixes a
select or input with a button (``.action-row``, the standalone pages'
``.pg-header``) sets Pico's form-element spacing variables once and drops
Pico's fixed select height, so every control in the row is padding plus
line-height tall and they line up; Pico alone sizes a button by its padding
and a select by a height formula, and they never matched.  Do not re-enable the
fluid scale: the sixteen-board PDB grid and a forty-row dashboard are
sized to this.

**Narrow screens (2026-10).**  Laid out for monitors, every page
overflowed a phone: at 390 px the landing page was 880 px wide, BFFS
1290 px, and the nav squeezed the strip into a column one tag wide and
some 300 px tall.  Below Pico's 1024 px container step (its container is
700 px between 768 and 1023, 510 px between 576 and 767, so the
services and files tables overflowed tablets and half-screen windows
too) the pages reflow instead.  The nav keeps the mark and the icons on
its first line and gives the strip a line of its own (the first `ul` is
`display: contents`, so the strip can wrap below the icons).  The four
wide tables (services, the nodes dashboard, files, configs) are
`table.stack`: one card per row, the row's name (`.stack-lead`) and its
status or action (`.stack-end`) on the first line, short facts inline
with their `data-label` as a small caption in the group-bar style, and
long ones (`.stack-full`) on a line each.  A card was chosen over
horizontal scroll because these tables' point is the row: a node's
toggles, status and actions, or an acquisition's size and waterfalls,
belong in view together; hiding columns would lose the version and the
span.  Grids whose point is the two axes (the PDB boards, the feed grid,
the transitions log, the journal) keep `.scroll-x`, and there `td code`
keeps its words whole; elsewhere long paths, URLs and crumbs wrap
anywhere rather than widen the page.  Below 576 px the base size drops
to 100% (16 px, what Pico gives a phone): the 20 px pin is a monitor
size, and on a phone it left about thirty characters a line.

**Orientation.**  A page row under the strip naming the four sections
was tried in the review round and removed the same day: one more line of
chrome than the pages needed, and the strip's NODES / DATA tags plus the
dashboard's Edit nodes / Edit configs buttons already reach everything.
Deep pages carry a breadcrumb inside the title
(``.crumb`` / ``.crumb-sep``): Nodes / cx47, Configs / path, Services /
BFFS, Files / acq / A01X × B02Y.  ``<title>`` is "Page — CHOCO" everywhere
(it was four formats).  ``?wall=1`` on the front page is the wall-display
mode: ``body.wall`` hides the nav, the notes and the tables under the
diagram, and widens the container.

**The dashboard says what is wrong.**  A banner announcing cluster-wide
maintenance with a "Lift maintenance on all" button was added in the
review round and removed the same day as unnecessary: the maintenance
switches and the group ▲ buttons already show and fix it, and the strip's
NODES tooltip carries the count.  The start control says
what the operator asked for and the tag what is true; when they differ a
muted "wants started" / "wants idle" (``node_wants`` in
``_service_macros.html``) sits beside the tag on the dashboard and the node
page, which is what the removed Synced column was reaching for.  Since
2026-11-05 two more tags per node follow the status: Config (does kotekan
run the base config the file renders) and Updatable (does it run choco's
updatable values), ``updatable.node_states`` being the one summary for
the dashboard, the node page (which prints the detail beside the tag),
``/api/nodes/status`` (``config_state``, ``updatable_state``), the CLI's
``nodes`` table and ``/metrics`` (``choco_nodes_config`` and
``choco_nodes_updatable`` by state); the Status tag keeps the process and
the worker's error, and the config's load error moved to the Config tag.
A group
whose nodes all render one file says so once in its bar ("renders
chord/pathfinder.j2") and drops the Config column; the column appears only
for a group whose nodes differ.  The landing table folded Last activity and
Next run into one Timing column ("state 2m ago" over "next …") and dropped
the systemd unit names from Detail — they live on the service page and in
the strip's tooltip.  The explanatory prose on the configs page and the
nodes editor's warning were cut to the consequential facts in bold.

**The tag.**  Rectangular (3 px radius), a small dot in the tone's ink, a
1 px border mixed from the ink, the font size inherited from its context
(the strip is 0.85 em, a service-page heading halves it, table cells
shrink it a little).  ``tag(tone, word, label=, href=, title=, quiet=,
extra=)`` renders an ``<a>`` with ``href`` else a ``<span>``; ``label`` is
the service name in the strip and also puts ``aria-label="LABEL: word"``
on the element so the state stays available to assistive tech.  The strip
passes ``quiet=true``: no strip tag carries a word, so the strip's width
and line breaks never change with the state (a worded ``degraded`` or
``running`` used to push the nine-service strip onto a second nav line,
since Pico's nav list does not wrap while the strip item does, and the
layout jumped whenever a job's health changed).  An **ok**, **info** or
**off** tag also drops its tint and keeps the label and a dot in its tone
on the neutral surface, so a healthy cluster is a quiet row; **warn** and
**bad** keep the tint, and colour alone says where to look.  The word is
still in ``aria-label`` and the tooltip carries the full health line.  The
strip also uses tighter tag padding than the rest of the page.  The landing
table, the dashboard status column and the service pages keep the word,
since there the row has no other status text; the node badges add a
``status-<value>`` class as a stable hook.  The CHOCO mark is ``.brand``,
a grey rectangle (``--brand-bg``), not a health colour; ``.brand.secondary``
is the outlined Nodes link on the standalone pages.

**Large surfaces in the dark.**  The dark soft tints are tuned for tags;
a notice or a flash at that strength is a big block that glows against
Pico's near-black page.  Under ``[data-theme="dark"]`` the notices and
flashes take a faint wash — the tint mixed 40–60 % into the page colour —
and the coloured left rule carries the tone.

**Controls are not status.**  The mode control
that replaced the maintenance switch (2026-11-05: three modes, see
[sync.md](sync.md)) is three rectangular buttons, each the tone of the mode
it sets on the soft tint like a group button (``--info`` normal,
``--maint`` maintenance, ``--dev`` development, a muted violet added for
it), with the current mode's button filled solid: the column has to read
as a status at rest, as the switch's amber did, and a row of three equal
tints did not say which one held.  The start control beside it followed
the same day (``_start_control.html``, ``POST
/nodes/set-started/<action>/<key>``): two words, start (``--ok``) and
idle (``--off``), the current one filled, in place of a switch that took
``--ok`` when on and was neutral off, so the two columns read one way.
Its off word is *idle*, the status word the tag and the "wants idle"
note already use, not *stop*: choco kills kotekan (there is no
``Node.stop()``), and a stop that is really a kill would mislead.
Maintenance is the one state that
silently stops pushes, so it keeps the amber that the switch had; an
in-flight htmx request dims the control rather
than greying it, so idle and "request pending" look different — scoped to
the control that issued the request (``form.htmx-request``,
``.seg-ctl.htmx-request``), because htmx
also marks a polling container in flight and an unscoped rule dimmed every
control on the PDB page for the length of each 5 s poll.  The
group-wide controls (``.group-ctl``, one ``group_ctl`` macro) are a
muted caption ("mode", "start") plus one word button per action
(``.seg-btn``, equal widths; none current, since the nodes in scope may
differ), in the order the per-node column shows the states: normal,
maint, dev; start, idle.  They began as pairs of outlined ▼/▲ glyph
buttons whose text took the tone of the switch state it set (two
uncaptioned neutral pairs were indistinguishable, and text colour alone
read as plain outlines); when the mode grew a third state a third
triangle was considered and dropped, ▼/▲ being a two-state metaphor, and
the start pair became words too so the header reads one way
(2026-11-05).  The same word buttons are the updatable panel's Set
controls.  The soft tints themselves were deepened one notch across
the family in the same round (the green read too pale), every pairing
still at AA.  They are styled with ``all: unset`` rather than Pico's
button classes because Pico's hover rules outrank any tone colour.  The
PDB page's bulk buttons follow the same text-colour rule.  The bffs element grid paints good cells in the ``ok`` tint and
bad cells in solid ``--bad`` so the flagged feeds are the figure and the
rest the ground; the manual-flag inset border is ``--warn``.  The PDB
channel grid is ``ok`` tint for on and ``off`` tint for off, with the
●/○ glyph carrying the state as well.  Flash banners, the dev-mode banner
(``--warn``), the nodes editor's warning box and the files table's error
notes all use the same tokens; ``.err`` / ``.t-bad`` / ``.t-warn`` /
``.t-ok`` / ``.muted`` are the text-only helpers.

## Monitoring endpoints

``/api/status`` (localhost bypass) is the simple overall-health JSON: choco
``up``/``started_at``, one health string per service (from
``web.api_status`` / ``_services_health``, ``data`` among them), and node
counts including ``maintenance``.  The detailed per-node dump lives at
``/api/nodes/status``; the registry at ``/api/nodes``; a group's sample
desired kotekan config at ``/api/config/<group>`` (bffs derives its feed
labels from the config's ``dish_inputs`` table there — the same table kotekan
indexes its bad-input mask with); the master PDB channel map plus its cross-
check at ``/api/pdb/map``; and the data-file scan at ``/api/files``
(``?refresh=1`` bypasses its cache).  ``/metrics`` renders the same snapshots
as hand-rolled Prometheus exposition text (no client library;
``choco.metrics``) and is
unauthenticated — Prometheus scrapes cross-host and can't do login sessions —
so it must stay aggregate-only: no node names, hosts, or configs in metric
labels.  Since 2026-11-03 it also carries the monitors' poll times and
counts, the sync loop's worker phases and queue, and each job's own numbers
read from its ``run.json`` / ``state.json`` (bffs's state file, the whole
flag history, is never read: its ``run.json`` has the counts), so the
Grafana side (chord-sysops ``grafana_stack``: job ``choco``, the CHOCO
dashboard, the ``Choco*`` alerts) can show a backlog, a bad-feed count or
the age of the newest file over time; the header strip only shows now.
Names follow the Prometheus conventions (``*_timestamp_seconds`` for unix
times, durations in seconds) and a value a file does not have is left out
rather than reported as zero, so an absent series means "not known".  Until
2026-11 ``/skymap.png`` and ``/skymap-night.png`` were open too, for the same
cross-host reason; they went with the skymap job.  Everything else requires login.  ``choco_start_time_seconds`` exists because, until 2026-12, a choco
restart re-engaged cluster-wide maintenance (alertable via ``changes()``).
A restart now keeps the modes ([sync.md](sync.md), "The modes across a
restart"); what needs a person afterwards is ``choco_nodes_held`` (a node
choco paused in place of restarting it) and ``choco_node_state_unsaved``.
