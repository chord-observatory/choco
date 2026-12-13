# The data-file page

Design rationale moved out of CLAUDE.md (2026-09).  Historical: the
measurements and dates are from when each part was built.

## Data-file page

``/files`` answers "what has kotekan written to disk": for each configured
root (``vis_files.roots``, an explicit list of paths — no base-path guessing,
so a new data area is a deliberate config edit), every immediate subdirectory
with the **number, total size and newest mtime** of the ``.h5`` files sitting
directly in it, newest acquisition first.  The scan is **one level deep by
design**, which is a statement about the data rather than a shortcut: a root's
children are acquisitions and an acquisition's files sit directly inside it,
so the count means "files in this acquisition".  That deliberately excludes
kotekan's ``.partial`` staging subdirectory — a file still being written is
not part of the acquisition and counting it would report a directory one file
larger than it can be read as — and it means a root whose files nest deeper
(the archived ``old/`` layout) honestly reports zeros instead of silently
descending into a different shape.  Three implementation choices carry the
weight.  The walk runs in **gevent's threadpool**
(one thread per root so two mounts are walked at once, waited on for at most
``SCAN_TIMEOUT_S``; a root that misses it reports an error row, and its walk
keeps its one thread and is picked up by the next scan rather than joined by
a second walk, so a wedged mount cannot fill the pool): these roots are NFS, so ``stat`` is not the cheap local call
it looks like — 20k of them cost ~300 ms warm — and a wedged mount blocks for
as long as it likes, which *in the hub* would freeze the sync loop, the
monitors and every other request.  Measured: a direct scan lets a 5 ms
heartbeat greenlet tick **zero** times in 114 ms, the threadpooled one keeps
it ticking with a 5.7 ms worst stall.  It is the h5py-subprocess reasoning one
step down in weight — a blocking syscall to isolate, but no C extension, so a
thread suffices.  Every other NFS call from the web process (the badge probe
aside, which keeps its own one-in-flight guard) goes through
``datafiles.run_blocking``: threadpool, bounded wait, ``TimeoutError``.  The result is **cached** (``DataFileScan``, 30 s, serialised
behind a ``BoundedSemaphore`` exactly as ``GainArchive`` is) so several
viewers cost one walk, with an explicit Rescan button passing ``?refresh=1``.
And the table is a **lazily loaded partial** (``/partials/files``, ``hx-
trigger="load"``, no poll) for the same reason the FPGA gain card is —
measured against the live mount the page paints in 6 ms and the table follows
in 186 ms cold, 1 ms cached — with no timed refresh at all, since file counts
change on the timescale of an acquisition and a timer would keep touching the
mount for nobody.  Failures are collected the way ``Registry.reload`` collects
them: a missing or unreadable root costs that section (an error row, named),
an unreadable subdirectory costs that row, and a file that vanishes mid-scan
costs nothing at all — kotekan rotating a file out is not an error.
``/api/files`` serves the same scan as JSON in raw bytes and unix timestamps;
the page's ``filesize`` filter is display, not data.  The page is reached from
a **DATA badge** in the header strip (green up / red down, linking to
``/files``) rather than a dashboard button, which puts it alongside the other
services and makes a dead mount visible from every page instead of only the
one nobody opens when the filesystem is fine.  Since 2026-10-05 the badge
and the page also carry the **waterfall renderer**, the job that reads these
mounts: the tag shows the worse of the two halves (ui.md, the service-strip
bullet) and the page ends with the renderer's status, state file and
journal, so a mount problem and the renderer's reaction to it are read in
one place.  The mounts' health is a **separate,
deliberately tiny probe** (``DataFileScan.check_once``, its own 30 s greenlet
like the hardware monitors): one ``readdir`` per root, never a walk, because
the strip polls on every page.  A bare ``stat`` would not do — on NFS it is
routinely served from the attribute cache and keeps answering long after the
server has stopped — so the probe reads a single directory entry to force a
round trip while staying O(1).  Roots partly up read ``degraded`` (yellow)
rather than ``down``: the box is fine, one mount is not.  The wedged-mount
case is the one that shapes the code: a blocked NFS syscall cannot be
interrupted, so the probe runs in the threadpool and the *greenlet* gives up
after ``CHECK_TIMEOUT_S``, reporting ``down``; the thread stays stuck until
the mount recovers, and ``_probing`` is what stops each subsequent tick from
piling another blocked thread behind it — a stuck probe *is* the answer, so it
is reported without waiting again.

### Span and acquisition notes (2026-10)

Each row also shows the **span** of its files — the oldest and newest ``.h5``
mtime, in UTC — taken from the same ``scandir`` pass, so it costs nothing extra.
An mtime is when a file was last written, so the span starts one file (~200 s)
after the acquisition did; close enough to place a run in time.  The same pass
notices a ``README.md`` in the acquisition (written by the acqnotes job, ``jobs/acqnotes``) and
the row grows an info button.  The README is **not** read by the scan: the
button's popover fetches ``/files/notes/<root index>/<acq>`` on first open
(``hx-trigger="toggle once"``).  That route never turns the caller's string
into a path: the root is an index into the configured roots and the
acquisition must be a row the cached scan listed with notes; the read runs in
the threadpool with a 5 s timeout and a 256 KiB cap.  The Markdown is rendered
by ``datafiles.notes_html``, a deliberately small subset (headings, paragraphs,
``-`` lists, pipe tables, `code`, **bold**, *emphasis*) that escapes every line before
recognising anything, so a README can produce only those elements — a Markdown
library would be a new dependency and would pass raw HTML through by default.
The same overlay shows the root's ``timeline.yaml`` behind a Timeline button
in the root header: the acqnotes job copies the curated history
into the data root, because production choco runs from the installed package
and cannot see the repository.  ``/files/timeline/<root index>`` reads it the
same way (allowlisted by the scan, threadpool, timeout, size cap), parses it
with ``yaml.safe_load`` and renders one row per entry, oldest first, every
text field through the same escape-first inline formatter.  The overlay dims
the page through the popover's ``::backdrop`` and has an explicit close
button outside the swapped body, so the load cannot replace it.

### Archive listing (2026-10-31, polled since 2026-11-03)

The transfer host (alpenhorn, chord-sysops ``roles/kotekan_vis_transfer``)
pushes finished ``subset/`` acquisitions and merged baseband dumps to Fir
with rsync, without ``--delete``: a local copy can be removed once the
archive holds it, and the question is how to know that it does.  Not from
a record written at transfer time — that says a copy existed once — but
from the archive itself.  choco cannot ask Fir (the only key is
alpenhorn's, locked to Alliance's ``transfer_commands.sh``), so alpenhorn's
``kotekan-vis-verify`` socket answers for it: one request line per
connection.  The first version (2026-10-31) asked ``verify``, a dry-run
rsync over the local acquisitions, when the page opened and on a **Check
archive** button, and recorded nothing.  Since 2026-11-03 the request is
``list -l``: Alliance's forced command runs ``ls`` as well as rsync, so the
script lists what Fir holds, one line per file with its size and mtime,
over every acquisition and merged dump there — read from Fir alone, so it
also names what was deleted on site, which the dry run (local names in,
remote answer out) never could.  ``archive.ArchiveMonitor`` is a
``PolledMonitor`` like the header strip's: it asks every
``vis_files.archive.interval`` seconds (default 600; one ``ls -lR`` on
Lustre over tens of thousands of files takes seconds to a minute, which is
why the page never asks on its own — the policy is to poll the script and
show the latest listing with its age) and keeps the last listing that
arrived; a failed poll keeps it and the page says the latest poll failed.
An empty answer counts as a failure, not as an empty archive: a socket
whose service instance did not run (cs00 unmounted, say: the unit has
``RequiresMountsFor``) closes the connection with nothing said, and
reading that as "Fir holds nothing" would mark every acquisition *none*
at the worst moment.
The ``/files`` partial joins that listing to the cached scan by name:
``archive.join_root`` gives a row per directory on either side — the
scan's rows with ``archive.held``, how many of the directory's ``.h5``
files Fir has at the same size and whole-second mtime (rsync's quick
check, so *all N* means a transfer would send nothing; the scan now keeps
each file's size and mtime in ``h5`` for this), and for a directory only
Fir has a row shaped like the scan's with Fir's count, size and span,
marked *archive only* — sorted newest first together.  A directory still
here with no ``.h5`` left whose files Fir has is *archive only* too
(2026-11-23): the clean-up on site deletes an acquisition's data files and
keeps its ``README.md`` and ``acq_info.yaml``, so the row takes Fir's
count, size and span and keeps the scan's notes button, where it used to
read 0 files with no span and sort last.  The *archive only* rows are
folded under the root's table in a closed ``<details>`` (the user,
2026-11-23: the clean-up makes them most of the list), a second table
without the Transfer column, since its heading says it of every row; the
page loads the partial once, so an opened fold stays open until a
Rescan.  The root header
carries the summary (held in full, in part, not at all, only there), the
note line the listing's age.  Before the first listing arrives the cells
say ``?`` rather than *none*.  Only the root the archive mirrors gets the
column; ``full/`` is not transferred.

### Baseband dumps (2026-11-03)

``vis_files.baseband`` names the dumps' root (``/mnt/cs00/data/baseband``).
It is one more ``scan_root`` walk, kept apart in the result (``baseband``)
and at the end of the table, filtered to the ``<trigger>_merged``
directories (``acqtree.MERGED_NAME_RE``): the raw per-node dumps and the
odd loose file beside them are not the finished product.  Each dump's
``.h5`` parts are counted exactly as an acquisition's files, and the
archive's listing joins the same way (the transfer sends the merged dumps
to Fir too), so a dump can be *all N*, *archive only* or in between.  The
**Info** popover (``/files/baseband/<name>``, a name the cached scan
listed, never the caller's) shows what the first part file says about the
dump through the h5read subprocess — the dataset's attributes
(``fpga_seq_time_nsec``, ``seq_length_nsec``, ``coarse_freq``,
``num_dishes``, ``type``, ``merge_num_sources``…), which the manifest now
carries per dataset — as start, length, band (channel index ×
``COARSE_CHANNEL_MHZ``, 0.1953125 MHz, checked against the N² files'
``index_map/freq``), elements, sample layout, sources and the digital-gains
file, plus the stamped lines of ``merge.log`` (start and end with the host,
what was scanned, the merged shape; the progress lines are dropped).  The
directory read is a threadpool call with a timeout like the notes; the
subprocess is cooperative under the monkey-patching and its manifest is
cached by the part's path, mtime and size, so a dump is read once.

### Triggered dumps (2026-12-07)

kotekan's receiver (``BasebandWriter``, #1954) writes a triggered dump as
``baseband_raw_<event_id>/baseband_<event_id>_<freq_id>.data``, a file per
frequency of every node that took the trigger, under
``/mnt/cs00/data/baseband_raw``.  The Triggering page's list was the record
of what choco asked for; nothing showed what arrived (user, 2026-12-07).
``vis_files.baseband_raw`` names the root: one more ``scan_root`` walk,
filtered to those names (``acqtree.RAW_DUMP_NAME_RE`` and
``RAW_DUMP_FILE_RE``), probed by the badge with the other roots.  No
Transfer column: the transfer does not send the raw dumps.

``datafiles.join_triggers`` matches each directory to its trigger by
``event_id``.  The expected count is the nodes' own: each node's
``/baseband`` reply has an entry per frequency it will send, so the sum
over the replies is the number of files a complete dump has, and a
trigger whose nodes named files but whose directory never appeared is
listed with none (the 11-27 test events: cx47, on another build, named
928 files that never reached cs00).  *Arriving* is a newest file younger
than ``DUMP_ARRIVING_S`` (180 s: the receiver closes a file after 60 s
idle and the nodes send over 1 GbE for minutes).  A dump sent to the
nodes another way (the 12-04 test tool) has no trigger and no verdict.

A dump of the formed beams (a request with ``beamformed``, kotekan
#2022) is written by a second ``BasebandWriter`` under ``beams/triggered``
with the same directory names, and since 12-13 with ``frequencies_per_file``
above every ``freq_id``: one file per event.  ``vis_files.baseband_beams``
is that root, a second table on the page; ``join_triggers`` takes the
triggers of one kind for each, by the summary's ``beamformed``.  The
nodes' reply still has an entry per frequency, so it gives no file count:
a beam dump is *written* once its files are older than
``DUMP_ARRIVING_S``, and how much of each frequency is there is for the
reader (``choco.beamdump``).

The trigger record is not read for the page.  A forwarded line carries
every node's reply, about 90 kB per node, so a full event's line is
0.7 MB; ``TriggerLog`` already reads the whole file at start, and now
keeps a summary per forwarded event (``trigger.forward_summary``) from
that pass and from each new record, which the page joins in memory.

### Calibration gains (2026-12-03)

The nightly calibration (``jobs/calibration``) writes a directory a night,
``<acquisition>_<YYYYMMDD>``, under
``/mnt/cs00/data/kotekan_vis_files/calibration``, and nothing prunes it.
The transfer sends the gains to Fir as well, but not the whole night: of
4 GB a night nearly all is the ring map, which can be made again from the
visibilities, so only ``gain_*.h5`` and ``night.json`` go
(``acqtree.NIGHT_GAINS_RE`` here, ``night_filter`` in the transfer script;
change the two together).  ``vis_files.calibration`` names the directory.
It is one more ``scan_root`` walk, filtered to the nights' names
(``NIGHT_NAME_RE``) and counting only those files, so the archive's
listing joins by the same rule as everywhere else.  The page shows it as
one line, not a table (user, 2026-12-03: "one item for all the gains"): a
night is a few small files that either all arrived or did not, a row a
night would be a table of hundreds within a year, and the Gain calibration
page already shows the newest night.  The line counts the nights and says
how many Fir holds in full, in part and only there.  The listing names
nights only since the transfer host sends them; a choco from before this
refuses a listing with a night in it (``parse_listing`` allows only the
names it knows), so choco is deployed first.
