# F-engine gains, FPGA and PDB controls, the master PDB map

Design rationale moved out of CLAUDE.md (2026-09).  Historical: the
measurements and dates are from when each part was built.

## F-engine digital gains

the FPGA page also shows the *current gain archive*, read-only.  fpga_master
serves it at ``/get-current-gain-file`` as an HDF5 ``DigitalGainArchive``:
``gain_coeff`` [update_time, freq, input] complex64 in the file (8.4 MB; see
below for what is served) plus ``gain_exp`` / ``compute_time`` per input and
an ``index_map`` giving frequency centres in MHz and the correlator input
names.  The whole design turns on one observation: **an HDF5 dataset already
speaks the buffer-plot protocol** — a C-order array with named axes — so
``/api/fpga/gain-data?dataset=&len=`` returns exactly what ``/api/node-buffer-
data`` does (``len=0`` a descriptor, ``len>0`` leading bytes, the archive's
``update_id`` as ``X-Frame-Id``) and the entire plotting stack works on gains
with no client-side special case: dimension table, folds, index selection,
series picker, zoom, ticks, and a full-screen page at
``/service/fpga/plot?dataset=``.  What made that reuse possible was
generalising the panel from a node+buffer to a **source** (``{id, title, url,
page}``); a kotekan buffer and a gain dataset differ only there, and
``window.chocoPlot`` is the one small export that lets the card's dataset
selector point the panel somewhere new.  Two things are genuinely new:
**complex64** decoding, and a ``part`` selector for it outside N2 frames
(``mag | phase | real | imag | components``); changing ``part`` re-derives
from the bytes already in hand exactly as the ``bits`` selector does, and a
derived part drops the component dimension before the axes are composed.  The
gains themselves no longer exercise either: the archive's *format* is complex
(``DigitalGainArchive`` allows complex gains) but its *content* is real —
verified against the live file, every one of the 1,048,576 imaginary parts
exactly zero, and expected to stay so — so ``h5read`` applies one rule in one
place (``_as_served``, shared by ``manifest`` and ``data`` so the two cannot
disagree): a complex dataset whose imaginary part is identically zero is
served as its real part, float32 at half the bytes (4.2 MB per poll instead of
8.4), and the plotter sees a plain real dataset — no part selector, no re/im
dimension, no client code involved.  The manifest reads the values of complex
datasets to apply the rule (metadata alone for everything else); the check is
kept rather than stripping unconditionally because it costs one scan of an
array already in hand and turns the premise failing into the correct behaviour
— a dataset that does carry imaginary content is served complex as before and
the selector reappears.  ``gain_exp`` is deliberately **not** folded into
``gain_coeff``: the coefficients are raw fixed-point spanning five orders of
magnitude (hence ``log``), and inventing a scaling convention here would be
guessing.  **h5py runs in a subprocess** (``choco.h5read``, imported inside
``main()``): the import alone costs ~90 ms and the parse blocks, and this
process is a gevent hub — the same reason the timer jobs are separate
processes; the download is cooperative because ``monkey.patch_all()`` runs at
startup, so only the parse needed isolating.  ``fpga.GainArchive`` caches
the manifest and per-dataset bytes for 30 s behind a semaphore, so several
viewers cost one download, and the panel polls at 30 s rather than 5 s and
asks for the whole dataset since a byte prefix would cut the frequency axis in
half.  The card is a **lazily loaded partial** (``/partials/fpga-gains``,
``hx-trigger="load"``) because filling it means pulling 8.4 MB while the
page's first job is saying whether the F-engine is up — measured against the
live daemon, the page paints in 19 ms and the card follows in ~265 ms cold, 1
ms cached.  When a read fails the card keeps the last file and says so
(fpga_master is stopped for the whole of a gain session; on 2026-12-16 the
old gains were shown as the current ones).  An open card checks every 30 s
with the id it was rendered with and is replaced only when the gains, their
currency or frame0 changed, so the plot keeps its settings and the file is
not downloaded for nothing.  Dataset names are checked against the manifest before reaching
h5py, the same never-pass-the-caller's-string rule as the journalctl
allowlist.  There is **no write path**: nothing here applies or uploads gains.
The ``index_map`` also hands over a real MHz axis and per-input names, which
are *not* wired into the plot yet — real-unit axes need tick generation over a
non-integer axis and a zoom window that is not in indices, so for now they are
reported as text in the card.

## FPGA & PDB controls

the FPGA page (``fpga.html``) carries **Start/Stop controls**:
confirm-dialog forms POSTing to ``/service/fpga/<action>``, gated by the
``fpga_master.control`` config flag (default true), audit-logged with the
username.  ``/start`` POSTs ``{}`` so fpga_master reuses its launch config and
initializes in the background (it acknowledges before checking its state, so a
no-op "already started" only surfaces afterwards via ``start_result``);
``/stop`` must be a **GET** — wtl.rest serves argument-less endpoints for GET
only (POST gets a 405) — and blocks remotely, so ``FpgaMonitor.stop_master``
runs in a greenlet; both control wrappers parse the body through
``_wtl_result`` because wtl.rest reports handler exceptions as **HTTP 200 with
an ``{"error": ...}`` body** (a crashed remote stop would otherwise read as
success); the page's status block htmx-polls ``/partials/service-fpga`` every
10 s, whose ``poll_if_stale`` tightens the monitor cadence only while someone
is watching.  Every action lands in ``FpgaMonitor.actions`` (ephemeral,
newest-first, capped) rendered as the page's **Recent actions** table — an
async stop appears first as in-flight, then as its completion — while the
durable audit trail is the ``logger.warning`` line in choco's own journal.  A
restart assigns a new frame0 — the page warns about it.  The PDB page
(``power_analog.html``) renders a per-bus channel grid **drawn as the frame is
mounted** (2026-10; before that it was one row per chip with channels across,
which read nothing like the rack): sixteen boards in two rows of eight, each
board two chip columns, channels down.  The top row holds boards 15 down to 8
and is mounted the other way up, so it reads chip B then A left to right with
channel 0 at the top; the bottom row holds boards 0 to 7, chip A then B,
channel 7 at the top.  ``powerdb.frame_layout`` states that orientation once as
rows of board slots; a row is drawn only if one of its boards reported in, a
slot whose board did not is drawn empty so the columns stay where the hardware
is, and boards above 15 (no such frame today) get extra rows rather than being
dropped.  ``_pdb_buses`` indexes the monitor's flat chip rows as
``by_board[board][chip]`` for it.  That is the **bulkhead** layout, the
page's default; a switch between the summary facts and the grid
(``?layout=dish``, carried on
the 5 s poll and on every control post by ``hx-vals`` on ``#pdb-status``, and
validated against ``web_power.PDB_LAYOUTS`` — the name only picks a template
branch) shows the same channels as the **dishes stand in the field**:
rows A..H of eight dishes (columns 01..08), each dish its X and Y amplifier
channels named from the channel map, the RFI antennas a row of their own
(``pdbmap.dish_layout``, pure; ``powerdb.dish_grid`` joins in the live
states, with a channel the controller did not report drawn as an empty
dashed slot and a frame slot the map does not name drawn empty).  Labels
that parse as neither a dish nor an RFI antenna land in an ``other`` row,
and a dish the map names outside the frame is appended rather than dropped,
so a typo in the CSV shows up on the page instead of vanishing.  In that
layout each row carries **row power** buttons per polarization (``POST
/service/pdb/set-row`` with ``row``, ``pol``, ``state``): the row and pol
become channel addresses only through ``pdbmap.row_entries`` (a row the
layout lacks is a 400, a row with nothing mapped writes nothing), and
``PdbMonitor.set_channels`` folds the scattered channels into one OUT-byte
read-modify-write per chip touched with ``set_group``'s rules — chips already
right are not written, one fresh read confirms, a partial result is reported.
The two grid templates (``_pdb_grid_bulkhead.html``, ``_pdb_grid_dish.html``)
share the cell and bulk-button macros in ``_pdb_macros.html``.  The cells are
**toggle buttons** (``POST
/service/pdb/set`` → ``PdbMonitor.set_channel``), alongside **bulk power
buttons** (``POST /service/pdb/set-group`` → ``PdbMonitor.set_group``): per
chip at the foot of each chip column, and per SPI bus in the bus heading — a
per-board button was dropped
as redundant with the chip-level column (two clicks vs one), though
``set_group`` and its route still take a board-only scope, reachable directly
if a caller wants it.  All are gated by ``pdb.control`` and audit-logged.
Writes go **over htmx** (``hx-post`` → ``hx-swap="morph:innerHTML"`` into
``#pdb-status``), not as form POST + redirect, so the page never reloads and
never jumps to the top; the route branches on the ``HX-Request`` header,
returning ``_service_pdb_result.html`` (the grid plus an ``hx-swap-oob``
notice into ``#pdb-flash``, which lives *outside* the polled region so the
outcome survives the 5 s refresh) and falling back to the old flash-and-
redirect for a plain POST.  idiomorph rather than plain innerHTML matters
here: it keeps the cell ``<form>`` nodes (each carrying a stable ``id``) alive
across a poll swap, so a poll landing mid-toggle can't cancel the in-flight
write.  Confirmation is hooked into htmx's own ``htmx:confirm`` event (an
``onsubmit`` handler would fire too late): a single-channel toggle asks once
per browsing session (``sessionStorage`` ack, so bulk work isn't nagged),
while every ``data-confirm-always`` bulk write asks **every** time — a bus-
wide power-up is hundreds of amplifiers at once.  On the write side, power_db
has no per-channel endpoint, so a toggle is a read-modify-write of the chip's
whole OUT byte — the current byte is re-read immediately before the write and
confirmed by a fresh read after (other writers exist: power_db's own CLI),
with a mismatch reported as "state changed underneath us", never retried
silently.  ``set_group`` is the same operation with the whole byte as the
"modify" (0xFF / 0x00), one write per chip, skipping chips already correct and
verifying all of them in one readback; partial failures are reported with the
offending chips named, never silently retried.  The write side never depends
on the read decode, so a framing regression would surface as a loud verify
failure, not a wrong channel.

## The F-engine service

f-engine-tools' ``f-engine-service`` (crs-control, port 8080) holds the
crate's supply (a t0 PSU, through ``psucontrol``) and supervises fpga_master.
``fengine.FengineMonitor`` reads two of its endpoints, ``/fpga-master`` (the
supervisor's state, restart and power-cycle counts) and ``/psu/metrics`` (the
supply's own JSON; a 502 with the reason when the supply does not answer),
and the FPGA page's status block shows them.  The block is optional
(``fengine_service.host/port``).  The aim is that choco reaches the F-engine
only through this service, so the supply and fpga_master's port can be closed
to the rest of the network.

The service forwards fpga_master's GETs under their own names
(``/get-frame0-time``, ``/get-hw-map``, ``/get-monitoring-data``,
``/get-current-gain-file``), except ``/status`` and ``/config``, which are
``/fpga_master_status`` and ``/fpga_master_config``; it answers 503 with a
``detail`` when fpga_master does not (f-engine-tools 206786d).  So when the
block is set, ``FpgaMonitor`` and ``GainArchive`` take the service's address
(``via_service``) and ``fpga_master.host/port`` are unused.  Start and Stop
then mean the service's ``POST /fpga-master/start`` and ``/stop``: the
service launches the fpga_master process with its default config and ends
the process after fpga_master's own ``/stop``.  That is more than the old
buttons did (fpga_master stayed up, stopped), and it is what the service's
watchdog expects: a process it did not stop is one it restarts.

With the service, ``/fpga`` is a dashboard (``_fengine_dashboard.html``, in
the status block's 5 s poll so the buttons follow the state): the crate
supply and fpga_master side by side, each with its readings and its own
controls (a summary row above them said the same things twice and was
removed, user 2026-11-23).  The two are separate on purpose, and
ordered: Start is off unless the supply's output is on (the page disables
it and ``fpga_control`` refuses it after a fresh poll), because a start with
no boards fails and the watchdog answers a failure with restarts and then a
power cycle.  Stop is never gated by the supply.  The supply's Off and Power
cycle are disabled while fpga_master runs; the service refuses them too
(409) and choco never sends ``force``.  ``fengine_service.control: false``
removes the supply's buttons; ``fpga_master.control`` still governs Start
and Stop.  Below, the board table joins fpga_master's per-slot facts with
the service's ``/boards`` (address, bootloader, beacon age: a booted board
is heard whether or not fpga_master runs), and the service's gain session,
gain archives (read once a minute), other users of the crate and newest
events follow.  Each of these reads may fail without changing the
service's health.

**Progress.**  A start takes minutes and a supply switch is followed by the
boards' boot, so an answered request is not the end of an action.
``FengineMonitor.begin`` marks the action in flight and every poll compares
it with what was read: a start ends at the supervisor's ``running`` (or
``failed``, with its error), a stop at ``stopped``, supply on and a power
cycle when the output is on and every board the service hears has booted,
supply off when the output is off; each has a time limit (a start gets the
service's 600 s and a margin).  The page shows it as a strip with the
phase, the elapsed time and, for a start or stop, the tail of
fpga_master's log, and the end is what the action trail records.  While
one is in flight every control is off, on the page and in the routes
(``_fengine_busy``): one action at a time, so what the strip follows is the
only thing changing the crate.  The supply's and fpga_master's controls
are also off while a gain session is open, since the session holds the
boards.  The progress is choco's memory only; after a choco restart the
state words still tell the truth.

**The gain run.**  The service's gain session is five steps (open, capture,
compute, apply, approve), each a POST that answers at once while the work
runs in the service.  choco chains the first four
(``FengineMonitor.gain_chain``, in a greenlet): it opens with
``stop_fpga_master`` and sends each next step when the session shows the
last one finished, with the service's default targets.  The chain is
choco's and is lost if choco restarts, so it reads where to go from the
session's state alone: Continue takes a live session on from where it
stands, which is also how a failed step is tried again (an error from
before the chain is not the chain's failure).  At ``applied`` the page
shows the session's reports and plots (proxied, versioned by the session's
history so the browser keeps them) and the decision is a person's:
Approve writes the archive and starts fpga_master
(``restart_fpga_master``), and is refused, by the page and by the service,
when a capture had problems, where Approve anyway sends ``override`` after
a second confirmation; Reject discards the session, cancels a step in
progress, and leaves fpga_master stopped, so that going back to the old
gains is a visible act (user, 2026-11-23).  The run needs the supply on,
like Start, and ``fpga_master.control``.  The status block is morphed
(idiomorph), not replaced, so the plots are not reloaded by its poll.

## Master PDB channel map

the dish-input ↔ power-channel wiring lives in **one CSV**
(``<configs_dir>/pdb_map.csv``, overridable via ``pdb.map_file``), parsed by
``choco/pdbmap.py`` and held as a ``PdbMapFile`` on ``app.config`` that re-
reads on mtime/size change (same "edit the file, no restart" rule as the
kotekan configs).  It is the *master* table, deliberately not copied: its
``dish_input`` values label every grid cell on the PDB page (``● A1X`` rather
than ``on``), and it is served at ``GET /api/pdb/map`` — where
``jobs/bffs/sources/power.py`` now reads it from (explicit ``map:`` in the
bffs source config still overrides; with neither, the source abstains and
the run reports degraded — the bundled placeholder CSV it used to fall back
to named no real feed, 2026-10).  The label column is canonically
``dish_input`` with ``correlator_input`` / ``label`` accepted as aliases, and
``to_dict`` emits both names so either consumer works.  Parsing is row-at-a-
time resilient in the same spirit as ``Registry.reload``: ``#``-comments and
blank lines are stripped (the table is hand-maintained), and a bad address /
missing label / duplicate address is collected into ``errors`` with the
**original file line number** and skipped, so one typo costs one channel, not
the page.  ``cross_check`` compares the map against ``kotekan_dish_labels`` —
the ``dish_inputs`` table of a group's rendered config (``pdb.kotekan_group``,
else the first group), the same table kotekan indexes its bad-input mask with.
Only the 2026-08 per-dish layout is accepted (each dish named once, per-
element labels derived as label + X/Y; a pre-2026-08 per-element table is
refused with a migrate-this-config reason, since its element ordering was
wrong).  The two sides deliberately use different label sets:
``missing_in_map`` counts only **live** (``type: ArrayDish``) feeds — a
connected feed nobody can find the breaker for; ``unknown_to_kotekan`` checks
against **every** real-labeled dish, connected or not, so wiring recorded for
a not-yet-connected dish (the pathfinder's C/D rows, typed ``Fake`` with real
labels) is legitimate rather than stale; ``duplicate_labels`` (one feed
claimed by two channels) is map-internal.  Both the page and the API carry the
verdict, and bffs logs it; a disagreement is loud but never fatal, because a
label off the current element axis simply projects onto nothing — a stale row
leaves a feed unwatched, it cannot mis-flag one.  The cross-check renders
**once per page load**, outside the 5 s status poll, because it re-renders a
kotekan config.  The deployed CSV is **deployment data, not a repo artifact**
— there may be no upstream source for the wiring, so the deployed copy can be
the only authoritative record.  ``choco.sh install`` therefore gives it the
``config.yaml`` treatment, not the kotekan-config treatment:
``copy_repo_configs`` excludes it from every copy (including ``--overwrite-
configs``) and ``deploy_wiring_tables`` seeds it once, afterwards staging a
differing repo copy as ``pdb_map.csv.new`` rather than replacing it.  It must
be seeded *after* the configs block, since seeding first would make a fresh
install's configs dir look non-empty and turn the first install into an
overwrite prompt.  The sync loop's mtime scan ignores both files (it globs
only ``.yaml``/``.yml``/``.j2`` plus ``.updatable/*.json``), so a staged
``.new`` sitting in configs_dir is inert.
