# The jobs pattern and the EOP merge policy

Design rationale moved out of CLAUDE.md (2026-09).  Historical: the
measurements and dates are from when each part was built.

## Jobs pattern

a "job" is a standalone script that pushes through choco's localhost JSON API
(auth is bypassed for localhost callers), keeps its state under the shared
``/var/lib/choco/<name>/`` namespace (``StateDirectory=choco/<name>``, so
systemd owns creation and ownership and exports the path to the job as
``$STATE_DIRECTORY``), and lives in its own ``jobs/<name>/`` directory (units and code together;
every unit's ``ExecStart`` is the one ``jobs/run-job.sh <name>/<script>.py
<config>``, which finds the venv), shipping as ``choco-<name>.service``
(oneshot) + ``choco-<name>.timer``, installed and enabled by the
``jobs/*/choco-*.{service,timer}`` glob in ``choco.sh install``.  Jobs share
an **exit-code convention**, read back by ``job_status`` via systemd's
``ExecMainStatus``: **0 = ok** (success or nothing-to-do), **2 = degraded** —
the job itself is fine but a dependency or input wasn't
(fpga_master/IERS/choco unreachable, no or stale N² data, the calibration
products out of reach); retries self-heal, badge yellow — and **1 =
failed** — a config error or bug that needs a human; badge red.  Rule of thumb
inside a job's ``main``: ``OSError`` (network, missing files) → 2,
``ValueError``/``yaml.YAMLError`` (config, consistency) → 1.  The plumbing
every job needs lives once, in ``choco.jobclient`` (2026-10; until then each
job carried its own copy, and the copies had drifted): ``Degraded`` and
``failure`` (the exit-code mapping, one log line), ``setup_logging``,
``single_run`` (the flock that keeps a hand run from racing the timer),
``refuse_retired``, ``atomic_output`` / ``write_json_atomic`` (hidden unique
temp file, mode 0644, optional fsync, rename), ``push_updatable`` and
``write_run`` (``run.json``: ``time``, ``status``, ``exit_code`` and the
job's facts, its why in ``reason``, ``error`` or ``degraded``, all three
shown on the badge).  Jobs
deliberately run as separate processes, not in-process greenlets: they do
blocking C-extension work (astropy IERS downloads, h5py reads of files kotekan
is writing) that would stall the gevent hub, and keeping them out of the choco
process means job deploys/crashes don't restart choco (until 2026-12 a choco
restart re-engaged cluster-wide maintenance mode).  In-process greenlets are reserved for
cheap UI-facing monitoring (``FpgaMonitor``, ``PdbMonitor``).  A header badge
+ detail page costs one entry in ``jobdetail.JOBS`` (the strip and the landing
table loop over the registry it builds) and, optionally, a summariser in
``jobdetail.JOB_DETAILS`` with its ``_detail_<name>.html`` partial, which
``_service_status.html`` includes by name.

**State paths are a convention (2026-10).**  Until then every job had a
``state_file`` (or ``state.path``, ``archive_dir``, ``lock_file``,
``output``) in its own YAML *and* a matching key in choco's config.yaml, and
the only thing the second copy ever did was drift — the bffs manual-flag
route grew a path cross-check purely to catch it.  Now ``choco.jobclient.job_state_dir(name)``
resolves a job's directory (``--state-dir`` > ``$STATE_DIRECTORY`` >
``/var/lib/choco/<name>``), the files inside have fixed names (``state.json``,
``run.json``, ``manual_overrides.yaml``, ``waterfall.lock``,
``gain_<tag>_<source>.h5``, the mapmaker's
``maps.npz`` / ``gains.npz`` / ``sky.png`` / ``daily.png`` / ``clean.png`` /
``clean.json``), and choco
reads them from its one ``state_dir`` root (``web._state_root``; the test
app and ``./choco.sh develop`` point it at a scratch directory).  The old
keys are refused on both sides with the fix named — choco's
``_RETIRED_KEYS``, each job's ``load_config`` — never read; there were no
deployments worth a migration shim.

**Per-run files (bffs, 2026-10).**  The exit code says *that* a run was
degraded; it cannot say which input was missing, and a state file that is
rewritten only on change cannot either.  bffs therefore keeps two files.
``state.json`` is what the flags *are* — bad list, element axis,
transitions — and changes only when the bad list does, so its mtime stays
"last change".  ``run.json`` beside it is rewritten on every non-dry run, whatever the outcome, with ``status`` /
``exit_code`` / ``error``, the ``degraded`` reasons, the N² file chosen (or
why none was), and one report per configured source.  Each source's
``mask()`` may return ``(mask, report)`` — ``sources.common.report``: ``ok``
or ``degraded``, a reason, ``n_measured`` (feeds it actually judged) and
free-form ``detail`` — and the core adds ``skipped`` entries for sources it
did not run and ``n_flagged`` for all.  ``n_measured`` is what tells "ran and
flagged nothing" from "had nothing to measure"; a run in which every source
is skipped or measured nothing still fails (``OSError``, exit 2) rather than
pass as all-good.  The web side reads the file in ``jobdetail._bffs_run_summary``
(its own guard: a malformed run file costs only the last-run block) and in
``web._run_reasons`` for the badge tooltip and landing table, only when
systemd's verdict is degraded or failed — the verdict stays systemd's; the
file supplies the words.

**The N² file is read by chunk (bffs, 2026-10-17).**  When the subset grew
to all 64 dishes the files went from 2.8 GB (48 elements, 1176 products) to
12 GB (128 elements, 8256 products) every 400 s, and ``vis`` is chunked
``(16 freq, every product, every time)``: 42 MB a chunk, bitshuffle on
disk.  HDF5 decompresses a chunk whole however little of it a read keeps,
so the power-outlier source's ``vis[:, diag, lo:hi]`` — 128 autocorrelations
over 16 rows — decompressed every chunk of ``vis`` and ``vis_weight``, 24
GB, and took 3.7 min on a 30 s timer over a link that delivers 36–59 MB/s
(measured with ``dd`` against the live file; kotekan writes 31 MB/s into
the same server).  Three changes brought a run under 5 s.  The reader takes
``blocks`` (8) chunk-aligned 16-channel blocks spread over the band
(``kotekan_io.channel_blocks``), 113 channels for 8 chunks, 3.5 s cold.  It
no longer reads ``vis_weight``: on the live files every delivered cell of an
unflagged input has a positive weight, so ``frames_added`` (0.5 MB) carries
the same validity, and the band mean is a plain mean over delivered cells.
And the verdict is cached per file beside ``run.json``
(``power_outlier.json``, keyed on path, mtime, size and the source's
parameters): a kotekan file is complete when it is renamed into the
acquisition and never changes, while the timer fires some 13 times before
the next one lands, so the same read repeated 13 times for one answer.  The
report's ``cached`` flag says which it was; a changed parameter or
``dish_types`` map is a miss.

The ``spectral-shape`` source (2026-10-26) reads more: 48 blocks over
320-1450 MHz, 2 GB and ~20 s a file, once per file through its history
file (``spectral_shape.json``).  A slope over 16 blocks varied by 0.05-0.09
for single feeds whenever a block landed in RFI that one feed saw more
than its partners (B03Y read -0.09 against -0.02 at 48 blocks); at 48 a
working feed's slope varies by ~0.003 between files, against the 0.04 the
instability test flags.

**Abstain, never flag for lack of data.**  Measured 2026-10-01 against the
state history: the stopped-acquisition tail file (20 rows, frames in 1 of
6145 channels) had twice flagged all 128 elements bad (09-19 02:30, 09-20
20:40 — for a day), because ``max_age`` does not trip on a just-written file
and ``min_valid_frac`` was measured against the whole band, so every feed
looked dead.  The same arithmetic would have flagged everything with four of
the eight X-engine nodes (each 2 GPUs × 384 of the 6144 channels) down.  The
rule now: the reader ends the window at the newest row holding any frame
(``Frame.tail_skipped``); power-outlier gates on ``band_coverage`` (the
fraction of (time, band-freq) cells delivered; ``min_coverage`` 0.25) and
measures ``min_valid_frac`` relative to the delivered cells; rfi leaves a
down or idle node's band unmeasured, ignores an instance whose gauges
(``/metrics`` timestamps on ``kotekan_rfi_sk_per_feed_valid_frac``) are
older than ``max_stale_s`` — the ``/sk`` EMAs freeze when frames stop — and
no longer raises when every endpoint fails: it abstains with
``n_measured`` 0 and lets the core decide whether the run as a whole measured
anything.  ``/api/nodes`` carries each node's live ``status`` for this.

The one deliberate exception is the power source's *absent* rule (2026-10):
a feed the master PDB table has no channel for is flagged ``not in PDB
table``, because the table is the inventory of what is wired, not a
measurement that failed — the E/F/G/H dishes before installation, which
kotekan already types as not live.  The guard is ``power.table_trusted``:
an operator's ``map:`` CSV, or choco's table when the cross-check found no
``unknown_to_kotekan`` rows (``missing_in_map`` counts only live feeds, so
unbuilt dishes do not trip it, while a renamed label would, and *that* is
the case where unmapped feeds must be left good and reported).  Sources may
put a per-feed reason in ``detail.feed_reasons``; the core lifts it into
``run.json`` and the state file's ``flag_reasons`` so the grid's hover text
reads ``power: not in PDB table`` rather than ``power``.

**The N² file is joined to the flag axis by label (2026-10-03).**  bffs had
read ``full/acq_*/*.h5`` and required the file's element axis to *equal*
the config's, position for position (a mismatch was exit 1).  ``full/`` is
written on demand and its newest file was 13 days old, so the
power-outlier source had been skipped as stale since 2026-09-20 while the
receiver wrote ``subset/`` continuously — compact ``DishInputs`` frames over
the 48 wired elements (16 dishes + 8 RFI antennas × 2 pol; the file's
``input_list`` attribute names their positions on the 128-element axis,
its ``index_map/label`` their names).  The source now judges the file's
own axis (``Frame.labels``) and projects onto the flag axis by name
(``sources.common.project``), the 80 feeds the file does not carry staying
good and counted (``n_in_file`` / ``n_not_in_file``, on the page as "48 of
128 elements in the file" — not ``degraded``: it is the file's design, not
a shortfall, the same way rfi measures 47 of 128 and reports ok).  The
positional check became ``bffs.file_axis_mismatch``: every file label must
be on the axis (both sides uniquified, so a full file with placeholders
still matches and a subset file with a duplicated label does not), and a
file that fails it is sidelined like a stale one — file sources skipped,
reason in ``run.json`` — rather than failing the run, since no index is
derived from the file any more.  Measured on the live tree: 6.8 s per run
(1.6 GB file, diagonal of 1176 products, newest 16 of 20 rows), three
feeds flagged (B04X hot, B04Y dead, RFIB1X hot) at the right indices.
``bffs.newest_file`` compares the matches' directories by mtime before
stat'ing files: a flat stat of ``subset/``'s 15,000 files cost 2.6 s per
30 s tick and grows ~400 files a day.  kotekan renames a file out of
``.partial/`` when complete, so the verdict lags the sky by up to one
file (~3.5 min); reading the partial file was not attempted.

**Dish types (2026-10-03, same day).**  With the subset files in use the
first dry run flagged B04X, B04Y and RFIB1X, and left C–H good — the
opposite of what an operator expects.  Two rules settle it, both reading
the kotekan config's ``dish_inputs`` ``type`` (``Missing`` / ``ArrayDish``
/ ``RFIDish``, kotekan's ``DishType``), which the core now derives per
element beside the labels (``bffs.config_axis`` over
``dishlabels.dish_table``, the one reader of that table; ``FlagAxis.types``) and hands to every source as ``dish_types``.  (1) A new
``dish-type`` source flags every element of a ``Missing`` dish, 80 of 128
today: a slot with no dish behind it is bad by construction, and since the
subset files do not carry those elements no data-driven source could ever
say so.  It duplicates kotekan's baseline mask on purpose — the bad list
should say what is a feed — and the power source's *absent* rule, which
stays for the case the PDB table and the config disagree.  (2)
power-outlier takes an ``eligible`` mask and leaves ``RFIDish`` elements out
of the median and the verdict (``exclude_types``): the RFI antennas are
receivers pointed at the horizon, so their power is no evidence about them
as feeds, and with 16 of the subset file's 48 elements they were a third
of the statistic.  Both rules abstain without a config (choco down, the
file's own axis), where ``dish_types`` is None.

## The calibration job (2026-12)

eigencal (2026-08 to 2026-12) fitted gains from each calibrator transit
itself.  It is retired: chord_pipeline's nightly calibration (RFI mask,
eigendecomposition with the short baselines filled, transit fit, flagging,
ring map) is the collaboration's calibration, and one set of gains is
enough.  ``jobs/calibration`` has what replaced it, in two halves on two
hosts.

``nightly.py`` runs on the calibration host (corrcal) in the pipeline's
venv, from a unit chord-sysops installs.  A night does not fit in memory in
one piece (about 0.26 GB a channel, 6278 channels), so it runs chord_pipeline's
tasks in frequency blocks, then one caput run for the band (the RFI mask and
everything after the decomposition work across frequency on small arrays)
and one for the ring map.  ``pipeline_tasks.py`` has the joints; the science
tasks and their parameters are the pipeline's.  On 64 channels the products
are bit-identical to the unchanged pipeline's (2026-12-03).  The
decomposition is made only within the hour angle EigenCalibration reads.

The decomposition is three quarters of a block's time, and kotekan has
already made one: EigenN2Iter's top two eigenpairs are in the files.
``nightly.decomposition: file`` uses them (``EigenFromFile``,
``eigenframe.py``).  Three things stand between the stored pairs and
EigenCalibration.  kotekan must mask the same short baselines as the
pipeline (``min_baseline_m``, kotekan #1984); without the mask the
autocorrelations set the off-source eigenvalue and nothing passes the
dynamic-range cut.  The stored vectors have the digital gains in them and
the pipeline divides those out of the visibilities; divided vectors are not
orthonormal, which EigenCalibration assumes, so the rank-2 matrix is
decomposed again (a 2 × 2 problem).  And kotekan's ``erms`` is a residual
RMS whose sign says whether the solve converged, where the pipeline's is
the spread of the eigenvalues past the signal; the task computes the
latter from the residual on the unmasked baselines, by trace and Frobenius
norm, and keeps kotekan's sign as the convergence flag.  The driver checks
the files before it trusts them and falls back to its own decomposition,
so the option is safe when not every node runs the mask.  It is the default
since the two were compared on two full nights (2026-12-04 and 2026-12-15):
the gains agree to 0.015 degrees and 0.15 % (median).  The cost, accepted, is
the channels from 300 to 308 MHz and lower weights; the figures are in the
job's README.

The files span 150 to 1600 MHz since 2026-11-12; the calibration stopped at
300 to 1500 until 2026-12-04.  At the top the sky ends at 1526 MHz: up to
there the first eigenvalue on Tau A is 20 to 100 times the off-source one,
and from 1526 to 1600 the two are equal (satellite downlinks; a block at
1550 MHz gives no gain with either decomposition).  The band stops there,
and those channels get gain 0, not an extrapolated gain: the interpolation
would hold the last channel's phase across 74 MHz and put the satellites in
the beams.  The
bottom is a different array: below 300 MHz only rows G and H see the sky
(kotekan's first eigenvector has all its power on them below 250 MHz), and
kotekan's decomposition, which has every row, converges on no sample there.
The pipeline's own does, with the other rows left out.  So the low band is
the same stages run a second time (``run_low_band``, in ``low/``) on 150 to
300 MHz with four settings changed (``stage_configs.low_band``; the README
lists them), rather than a wider band with per-channel exceptions: one
EigenCalibration cannot have two phase references or two thresholds, and
FlagAmplitude's medians across the band would cut the low gains, which are
ten times larger.  Its products stay apart (``low/``) because their phase
reference is another input; only the file for kotekan joins the two, where
a phase per channel does not matter.  It runs after the ring map and its
failure is recorded, not raised: the low band is marginal (the calibrator's
eigenvalue is 2.5 times the off-source one at 200 MHz, hence the threshold
of 2 there) and must not cost the night its gains.

The products go to ``<product_dir>/<acquisition>_<YYYYMMDD>/`` by a rename
from ``.partial/``, with ``night.json`` as the record that the night is
done; ``run.json`` and ``state.json`` in ``product_dir`` say how the last
run went and which night is the newest.  The script reaches neither choco
nor kotekan: only this host scripts choco.

``calibration.py`` is choco's job, on the choco host.  It copies the newest
night's gains into its state directory (choco reads local files, never the
mount: a wedged mount must stop this unit and not choco's requests), copies
the pipeline's run record into its own ``run.json`` (``nightly``) for the
page, and POSTs the gains to choco once.  It checks first that the F-engine
was not started again after the transit, that the digital gains are those
of the transit, and that the axes are the files'.  A start of the F-engine
moves the delays by whole ADC samples; a restart of kotekan does not
(measured 2026-12-04 on the same sidereal time of two nights), though recv
starts a new acquisition for it.  So the check compares the files'
``frame0_unix_ns`` (the F-engine's sample 0) at the transit and now, not
the acquisition names; until 2026-12-04 it compared the names, and one
node's restart held back a night's gains.  Files without the attribute
are held to the acquisition of the transit.  Gains that are not sent for one of those
reasons leave the run ``ok`` with the reason; the next night heals it.

**Withdrawn gains (2026-12-17, user: "no calibration is better than a bad
calibration").**  choco keeps what it last sent, so after a start of the
F-engine kotekan went on forming beams with the gains of before: three of
the first five triggered dumps were taken so.  Now the relay remembers what
it sent (``in_force``: the F-engine's start and the digital gains) and, when
the newest N2 file has others, sends ``gain: {}``, kotekan's own state
before its first gains.  Only a known difference counts; a file without the
attribute withdraws nothing.  Measured on dump 1186178348: with gain 1 and
``bb_voltage_scale`` 0.33 a beam is 0.07 to 0.17 counts rms against 3 to 16
with gains, so more than 99.6 % of its samples round to 0.  The beams are
blank and not merely uncalibrated, which nobody can mistake for data.  The
change is seen in the first finished N2 file after the start, about 15 to
30 minutes; a night's gains return 7 to 8 hours after the next transit.

The gains are in kotekan's frame: the pipeline's gains are for visibilities
with the normalised digital gains divided out, kotekan's visibilities carry
them, so the file holds ``gain / digital gain`` on the files' 7424 channels
and their element order.  An input without a solution has gain 0 and
weight 0: bufferGains takes any finite value and reads no weight, so 0 is
the one value that says "no gain".

The file has the measured gains (``gain_final``) and, in the band's
channels the night did not solve, the pipeline's interpolated ones
(``gain_interp``, which equals ``gain_final`` where that has a gain).
Until 2026-12-04 only the measured gains were sent.  kotekan's tracking
beams weight each channel by its gain, so a beam had power in the 43 % of
the band the 12-03 night solved and none in cx47's two streams, which had
no solution.  The interpolated set, sent by hand that day, gave the beam
6144 channels and its first pulsars (B0823+26, B0611+22, J0302+2252, Crab
giant pulses); on Tau A transits the filled channels reach the same
east-west coherence as measured ones (0.994–0.998), except in standing RFI
(619 MHz, 1181 MHz).  The cost is that the RFI channels the calibration
masks now carry power in a beam, so a search masks them itself.  A filled
gain's weight is the interpolation's, capped at the median measured weight
(the interpolation's own weights reach 1000 times that).  ``good_frac``
and ``relay.min_good_frac`` still count measured gains only: a night that
solved little is not sent, however much the interpolation fills.

## A job on another host (2026-11-30)

``choco.sh install --without-job <job>`` installs a job's code and removes
its units here, for a job whose unit runs on another host with
``--state-dir`` on the data mount (eigencal ran this way on corrcal for its
last days: a transit solve took 5.5 h on the choco VM).  No job uses it now;
the calibration job's remote half has its own script instead.

With no unit file (``LoadState`` ``not-found``) systemd has no verdict, so
``job_status`` takes it from the run file, which every job run rewrites:
``ok`` and ``skipped`` are healthy, ``degraded`` and ``failed`` as written,
and ``stale`` when the record is older than ``REMOTE_RUN_STALE_S`` (8 h:
longer than a transit solve, during which the file is not rewritten).
``stale`` covers both the job stopping there and the copy stopping here.
The journal stays on the other host (its syslog is in Loki).

## acqnotes: notes written into the data (2026-10)

The per-acquisition READMEs began (2026-10-09) as ``tools/acqnotes``, scripts
run by hand into a work directory and copied into ``subset/`` with sudo; by
10-12 seven acquisitions had none.  The job keeps the same scripts, each now a
``analyse(acq_dir)`` function, and adds only scheduling and write-out.  Three
choices differ from the other jobs.  (1) It writes *into* the acquisition
directories, not a sibling tree like the waterfall: ``/files`` finds the notes
there, and they are meant to travel with the data.  Those directories are
``nobody:nogroup`` 775 (kotekan's squashed root), so the unit runs as root,
which NFS squashes to the same ``nobody``; ``User=choco`` cannot write there.
It needs nothing from choco's API, so it does not ``Require`` choco.service.
(2) Measurements are incremental: ``index.json`` records the file count and
newest file each acquisition was measured at, so a run measures only new or
grown acquisitions, at most ``max_acqs_per_run`` (newest first, about 5-10
minutes of NFS reads each).  The newest acquisition is re-measured at most
every ``remeasure_hours``, and ``verify`` reuses its per-file records.  (3)
Rendering is cheap (seconds) and covers every acquisition, because a timeline
edit or a new neighbour can change any note, but a file is written only when
its text changed, ignoring the README's generation date.  A run with nothing
new therefore writes nothing to the data mount.  ``run.json`` and ``index.json``
(whose mtime is its "last measurement") feed the job's section of
``/files``; like the waterfall it has no badge of its own and rides in DATA.

The 10-10 acquisitions also showed why the scripts must not assume a file
length: kotekan went from 20 to 40 ten-second bins per file, and the
hard-coded 200 s halved every transit's coverage below the 0.6 gate, so no
source was found, and every file boundary was reported as a gap.  The bin
count now comes from the files' ``vis`` shape.

The 10-17 files (128 elements, 12 GB) showed the other assumption: that a
narrow read is cheap.  ``vis`` is chunked over every product, so the
metadata summary's read of the autocorrelations over the middle 3/4 of the
band at one time bin decompressed 288 chunks, 12 GB, for 128 numbers — on
five files per acquisition, every three hours for the live one.  Every
measurement now reads whole aligned chunks and as few as it needs
(``extract.chunk_blocks``): three for the autocorrelation medians, one per
band for the transit curves (which already sample every third file), one
near 600 MHz for the pol and zero-visibility checks; the summary went from
over 100 s a file to 12 s.

## pointing: the dish angle table into vars.yaml (2026-10-30)

Until 2026-10 the pointing was set by hand in four places (kotekan's
``dish_coelev_deg``, the mapmaker's ``pointing_dec_deg``, the skymap's
``dec``, the acqnotes timeline) and went stale each time the operators
moved dishes: the files recorded Cyg A for a week of Tau A.  The site
publishes the angles as CSV (one row per foundation, the full site A1–J20,
``Ant angle`` signed as kotekan signs ``dish_coelev_deg``), so one job reads
it and the others follow.  Three choices.  (1) kotekan does not query: the
value goes into the config choco already posts to ``/start``, through
``vars.yaml``, the Jinja context every node renders with (``telescope.j2``
renders ``{{ dish_coelev_deg }}``; the query that kotekan PR #1743 first
carried called back into choco from inside ``/start`` and was dropped).  A
pointing change is therefore a config change and a restart, which is right:
a new pointing is a new acquisition anyway (``json_hash`` changes).  (2) The
write pauses first: ``PUT /api/configs/<name>`` grew ``pause`` so a job can
do what a pull does, and the operator lifts maintenance when the dishes
have settled.  (3) The table is untrusted and the value must be right, so
the intake is a bounded fetch, strict ASCII, a fixed header, a pattern per
field, a sign/magnitude cross-check, the 64 foundations once each, and an
array value at least ``min_agree`` (56 of 64) dishes share; a table read
while the dishes move (two values, neither at 56) applies nothing, and E1
read 0.0 against 63 at −27.3 on the first fetch, so outliers are reported,
not applied.  Per-dish offsets (``coelev_disp_deg``) are not written: whether
fringestopping uses them has not been checked.

## tracking: beams on targets around transit (2026-12-01)

kotekan's 16 tracking beams (PR #1970: ``setBBBeams`` takes its beams from
the updatable block ``updatable_config/bb_tracking_beams``, a beam with
``active: false`` has zero phases and so zero power, and, since 12-11,
``sumBBBeamPower`` sends recv1 each beam on its own with the output the
block ``updatable_config/bb_beam_outputs`` gives it, in place of a
``bufferSwitch`` on ``bb_write_enabled`` for all beams; since 12-12 a
second ``sumBBBeamPower`` with the block ``updatable_config/bb_fixed_outputs``
sends the beams with a fixed pointing to a second port, so that recv1
writes them to ``beams/fixed`` and the windows to ``beams/tracking`` and
the two can be kept for different times) record a target
only around its transit: 16 beams written all day are 15.7 TB, a 20 minute
window per target about 220 GB.  The decisions, the user's on 12-01:

- **Targets and windows, not a timetable.**  The dishes are fixed, so a
  target's window is fixed in sidereal time and the whole day's plan
  follows from the list.  The page edits the list; nobody assigns beams.
- **More than 16 open together is refused at the edit**, not resolved by
  priority at run time.  Every window is an arc of the sidereal day and
  the arcs do not move against each other, so one sweep answers for every
  day (``occupancy``).  The sweep counts the minute's lead and a meeting
  shorter than a tick, so it can refuse a list that the minute-by-minute
  runs would have fitted; it never passes one they cannot.
- **Beams are given as windows open**, the lowest free one, and kept to
  the window's end.  A fixed daily colouring of arcs on a circle can need
  more colours than the largest overlap; giving beams in time order never
  does, at the price that a target's beam can differ from day to day.
  ``history.jsonl`` and kotekan's ``bb_pointing`` record say which it was.
- **One job period, one lead.**  The job runs on the minute and holds a
  beam from one period before its window (``TICK_S``), so the written
  span always covers the window; the cost is up to a minute of extra data
  at the start.
- **The gate is on the X-engines**, beside the beams, as the DTV products'
  ``dtv_write_enabled`` is: one group gets both endpoints, nothing crosses
  the 1 GbE link between windows, and recv1's config does not change.
- **The output is the row's, not the array's** (user, 12-11).  A fence of
  fixed pointings is written all the time at a slow cadence while the
  targets are written at 1.31 ms in their windows, so the cadence, the
  truncation and whether a beam is written are per row, and the job sends
  them with the beams.  The sum is made on the X-engines: averaging in
  recv1's writer would have every node send all 16 beams at 1.31 ms all
  the time (728 MB/s) to keep a fence that needs under 1 % of that.  The
  page gives the size per minute, since most windows are minutes; the
  size on disk is ``tracking.output_rate``'s estimate (the noise entropy
  of a truncated value and two bits) until files are measured.
- **CIRS in the job, arithmetic in the page.**  kotekan takes CIRS of
  date; astropy converts when a window opens (the position is then kept
  for the window, so the block does not change every run).  The web
  process must not import astropy, and the windows need only the transit
  time: IAU 1976 precession and mean sidereal time in the stdlib agree
  with astropy's CIRS transit to 3 s (checked 12-01 on seven positions,
  and in the job's suite).  J2000 positions sent as they are would be
  0.06 to 0.15° off on the sky (Tau A 0.065°, Vir A 0.15°: the pole has
  moved 0.15° since 2000), up to most of a beam at 1.6 GHz.  The CIRS
  right ascension itself differs little from the J2000 one because it is
  counted from the CIO, not from the equinox, which has moved 0.38°.
- **Not built:** a check that a target is inside the primary beam (the
  dishes point at Dec +22), proper motion, and a per-target record in the
  acquisition notes.

## orbits: satellite orbit elements kept as they were (2026-12-07)

The first use is a search for unintended emission from satellites with a
fence of fixed beams, and behind it nulling satellite emission: both need
to know where every object was at the time of the data.  The public
sources serve only each object's newest element set, so the sets have to
be collected as they come.  That search was dropped on 2026-12-15; the
archive stays because the positions can serve to mask data, and daily
fetches are enough for that (user).  Three choices.

(1) **Files, no database.**  A fetch is one gzipped CSV named by source
and fetch time; ``orbit_archive.elements_at`` reads the file fetched
before a time and the one after, and takes per object the epoch nearest
it.  Measured on the first fetches: 16,930 objects in ``active`` (0.9 MB
gzipped, read in 0.08 s), 11,176 in the Starlink supplemental set
(0.5 MB), 32,261 in SatChecker's all-objects set (1.8 MB), so about 3 MB a
day and 1.2 GB a year.  An index (SQLite was the first plan) would answer
nothing those two reads do not, and on NFS it would be one more thing to
lock and keep in step.  The CSV is kept as sent (CCSDS OMM columns), not
TLE text: catalogue numbers passed 99999 in 2026-07 (101,581 seen), which
the TLE format cannot carry.

(2) **Three sources, because none has everything.**  CelesTrak's
``active`` group is every operating satellite; its supplemental Starlink
set is fitted to SpaceX's own ephemerides (more accurate, and it follows
planned manoeuvres); neither has dead satellites, rocket bodies or
debris, which reflect ground transmitters.  The IAU CPS SatChecker
service has those (from Space-Track) and updates daily.  SatChecker also
keeps history back to 2019-07, so a gap in this archive can be filled
from it; the archive exists so that the operator sets are kept and
nothing depends on an outside service at analysis time.

(3) **The sources' limits shape the job.**  CelesTrak refreshes every
2 h, answers 403 to a repeat download of unchanged data, and firewalls an
address after 50 errors (301, 403, 404) in 2 h; the limits are per
address, and kvand's ``tle_refresh.py`` on the gnss VM fetches other
groups from the same service.  So: one request per source per
``min_interval_h`` (7 h under a daily timer, so that a late run does not
make the next one skip), counted from the attempt and
written to ``state.json`` before the request; no retry, no ``Restart=``,
no followed redirect; a dry run fetches nothing; the archive directory is
made before the request, so a fetch that could not be kept is not made.
A failed source is a degraded run and the next tick is the retry: a
missed fetch costs one snapshot, a block costs every download from the
site.

**Expiry (``keep_days``, 90 as deployed).**  The archive is small (1.2 GB
a year), but the raw beam power the elements are
matched with is not kept for long: only reduced products are, and each
records the element set it used (user, 2026-12-07).  So old files go:
those ``orbit_archive.fetches`` lists for a configured source, by the time
in the name, never a source's newest file (a source that stopped
answering keeps its last word), never anything else in the tree.  An
older day can be refilled from SatChecker.  Absent, nothing is removed.

The unit is not tied to ``choco.service`` (the other jobs are): it does
not talk to choco and must go on while choco is down.  A reply is
untrusted (bounded, a zip of exactly one member, the two key columns, a
floor on the row count) and nothing from it reaches a path or a command:
the file name is the configured source name and the clock.

## eventmap: the search's events by sidereal time (2026-12-09)

The user asked for the heat map of the incoherent search's candidates,
made by hand in 2026-11 (``~/tmp/frb-trigger/night1121/heat_lst.py``), to
be drawn every day on the incoherent beam page.  The job is that script
run on the candidate file twice a day (00:30 and 12:30 UTC, the user,
12-09: a run reads only the new lines, a few seconds): the same cells (3 min of sidereal time by
4 % in DM, 3–1500), the same weight (the sum of S/N, per day with data at
that sidereal time) and the same cut (``undispersed`` lines out).

**Why S/N, and not a heavier weight.**  The user asked whether weighting
by significance would bring out more.  Tested on the 11-23..11-30 week
(338 000 lines): for each catalogue pulsar in the beam, the maximum over
a window of 5 × 3 cells at its sidereal time and DM, against the 99th
percentile of the same window at the other sidereal times.  Count and
S/N score the same; S/N − 5.4 and S/N² raise the bright pulsars (Crab,
B1237+25: ×3–10) and lower B1919+21, whose events are many and faint; no
weight lifts any pulsar not already seen above the 99th percentile.  A
ratio to each DM row's level flattens the background's rise with DM but
makes the sparse low-DM rows noisy.  More days is what helps a faint
source, so the map stacks every day kept.

**Files a day, the offset a hint.**  The candidate file grows by about
27 MB (48 000 lines) a day; the compact form is 19 bytes an event, a
``.npy`` per UTC day.  A run reads from the byte offset in
``state.json`` to the last complete line.  If the file was replaced
(another inode) or cut short, the run reads from the start, and the merge
keeps each event once (``np.unique`` on the whole record), so a reread
never counts twice.  The first run (434 MB, 751 000 lines, 21 days) took
15 s and 0.44 GB on chord-gateway.

The pulsar labels are the 2026-11 study's list (seen in the stack, or
S400 ≥ 20 / S600 ≥ 15 mJy within 8° of the pointing) at hand-placed label
positions; the axes are fixed, so the positions stay right.  They mark
where to look, not what was detected.

## dumpplot: each triggered dump, dedispersed (2026-12-09)

The user asked for the plot made by hand of event 10106
(``~/tmp/dump10106/{reduce,plot2}.py``, the "hourglass") for every
trigger, some time after its data has arrived.  The job is those two
scripts; the reduction gives the same numbers file for file.

**When a dump is done.**  Nothing says so: the receiver closes a file
after 60 s without data and the nodes send over 1 GbE for minutes (10106:
the last file 7 min after the trigger).  The job waits until no file has
changed for ``settle_s`` (120 s; 300 until 2026-12-18, and still for a
dump with fewer files than the nodes named), whatever the count, so a dump that will
never be complete (a node on another build, 11-27) is still plotted, with
"n of m files" in its title.  No file after ``give_up_s`` is
``no_files``.  Each outcome is final: a failure is not retried every
5 min, on a host the web process shares.

**What it asks choco.**  The trigger's DM, start (at 400 MHz) and
length come from choco's trigger record through ``/api/triggers`` (the
loopback rule for jobs), not from the record file: ``trigger.summarize``
grew ``start_unix`` and ``dm_error`` for it.  The dump's directory name
is built from the integer ``event_id``; the files are those that match
``acqtree.RAW_DUMP_FILE_RE``.

**Cost.**  0.17 s of CPU a file on chord-gateway, 7424 files, and
16–24 GB over NFS at 40–90 MB/s from the choco VM: 10–15 min with two
processes, one dump a run, the timer counted from the end of a run.  The
plot of 10106 peaked at 1.8 GB.  The reduced power (190 MB) is not kept,
only the PNG.  Not yet run on the choco VM (2026-12-09).

**Rows G and H alone below 300 MHz (2026-12-16).**  The plot was the mean
of all 128 inputs at every frequency.  Only rows G and H see the sky below
300 MHz, and the digital gains bring every input to the same level, so
three quarters of that mean was the other rows' noise.  Measured on event
1186659368 (Tau A near transit): the mean correlation inside a group of
eight inputs at 150–300 MHz is 0.022–0.025 for rows G and H and 0.005, the
noise floor, for A–F.  Now those channels are the mean of rows G and H
(``LOW_INPUTS``), and the noise against the radiometer level counts the
inputs, or a quarter of the inputs would read as RFI.  Dead inputs inside
the rows in use are still in the mean.  A beam needs none of this: its
gains are 0 for the other rows there.  ``PLOT_VERSION`` draws the older
plots again.

**The digital gains beside a dump (2026-12-16, user).**  The F-engine
stores each gain set on cs00 and loads the newest at its start; the stored
file is byte for byte what fpga_master serves as current, so the job copies
the file instead of asking fpga_master, and the same rule serves old dumps
and one whose F-engine has stopped since.  "The newest set older than the
dump" agrees with the ``digital_gains/update_id`` of every N² acquisition
of December 2026.  The dump directories are uid 1002's, mode 755, so the
copy is a unit of its own that runs as that uid (``setpriv``, because the
account is not on the choco VM); dumpplot reports a dump left without.

## dumpfile: a raw dump as one file (2026-12-16)

The user asked for one HDF5 file of each dump, with the gains, for Fir.
Nothing was deleted at first ("just in case"); since 2026-12-17 (user)
dumpclean deletes the raw files, and it waits for Fir: until then the HDF5
file on cs00 would be the only copy.  It runs as the raw files' uid, with
the rest of the file system read-only to it.

**Whole, by the nodes' word.**  Each node's reply to a trigger has the
start and the length of every frequency it will send, and choco records
it.  A raw file is whole frames, so its size alone says whether it is
complete; a pass over 7424 sizes costs seconds, where reading every header
over NFS took more than 20 minutes.  The headers are checked during the
assembly, when the files are read anyway.  Of the first five dumps four
are whole; 1186178348 lacks the first one or two frames of the top channel
of all 16 streams.  The record is read from its file: ``/api/triggers``
has the replies as counts, and the job runs on the same host.

**Gaps are zeros** (user, 2026-12-16).  A dump that is not whole after
``give_up_s`` is assembled from the frames that came, each at the place
its header gives.  The first few files, all whole, were made before this
and have no ``samples_present`` and no ``missing``.  A frame off the
promised grid, out of order or of another event still fails the dump.
Reading code must look at ``samples_present``: a flagged sample is a byte 0
as well, so zeros alone do not tell the two apart.

**Not the archiver script.**  kotekan's ``baseband_archiver`` writes a
file per frequency, and when a frame is missing inside a file it cuts as
many samples off the end.

**The block.**  Time is relative to each channel's dedispersed start: on
one absolute axis the Crab's sweep (10 s for 0.11 s of data) makes a block
of 1.9 TB.  Only whole-sample shifts, so nothing is altered.  The padding
is what the DM error adds at other frequencies (dump 10106: 19.5 to 50.5
thousand samples) and it compresses away.  A padded or lost sample is a
byte 0, kotekan's own mark of a flagged one.  Zstd without a shuffle makes
4-bit noise 1.36 times smaller; bitshuffle gains nothing on it.

**The gains (2026-12-17, user).**  First the file took ``digital_gains.h5``
from the raw directory, where choco-dumpgains had copied it; that copy came
back while the raw files were being deleted, so ``rm`` failed.  Now the job
takes both kinds of gains itself and dumpgains serves the beam dumps only.
What ties gains to a dump is the F-engine's start (``frame0_unix_ns`` of
the N2 files = ``fpga0_ns`` of the raw frames), not the date.  What kotekan
was using is not what is stored: it keeps the last gains over a start of
the F-engine, and for three of the first five dumps those were of the run
before.  The Crab dumps are at the calibration's own transit, solved 7 to 8
hours later, so the job waits for it (user's choice, against a file within
the hour without those gains).  A skipped night ends the wait; a failed one
leaves no record and runs into ``calibration_wait_s`` (the slowest night so
far took 14.9 h).

**The labels** come from the N2 acquisition that was running, not from
today's config: rows G and H were re-cabled on 2026-12-15.

## EOP merge policy

``jobs/eop/eop_update.py::merge_tables`` is **append-only and no-overwrite**.
Stored entries are immutable: past and future values, once committed, are
never replaced (IERS refinements don't propagate to already-stored entries).
Fresh entries are added only when their ``t_inst_ns`` is strictly greater than
the latest surviving stored entry — gaps inside the stored range are preserved
(kotekan may be interpolating across them) and nothing is prepended before the
first stored entry. Truncation of entries older than ``intervals_before`` days
is **conditional**: only applied if the surviving stored entries still contain
at least one timestamp ``<= now`` *and* one ``>= now``. If truncation would
break that bracketing, it is skipped and the old entries are preserved. The
astropy/numpy machinery (frame0 read, IERS download, time math) is in
``compute_lower_cutoff_ns`` / ``compute_now_inst_ns`` / ``build_fresh_table``;
the policy itself (``merge_tables``) operates on plain integer timestamps so
it is unit-tested without astropy in ``tests/test_eop_update.py``.

## pulsardumps: voltages of a tracking beam on a pulsar (2026-12-18)

The user asked for dumps of the tracking beams on three pulsars, each a
"formed trigger" of its own beam: the Crab (18.405 ms), B1937+21
(4.454 ms) and B1957+20 (1.922 ms).  Decisions, and why:

- **A choco timer job, not a service.**  A request names the time it
  wants and kotekan's ring of beams holds 20 s, so the job has to act
  within seconds only; the millisecond part is arithmetic on the start
  time.  choco already had the request checks, the data budget, the
  record and the map of beam to target.
- **Not timed to the pulses, to begin with** (user: "start triggering on
  the requested dumps, and refine from there").  A dump is whole frames
  of 5.24 ms, 3.4 rotations of B1937+21, so every dump of a millisecond
  pulsar has pulses.  The Crab is where timing matters: 18.4 ms of a
  33.7 ms rotation catches the main pulse about half the time.  Centring
  is the next step: Jodrell's monthly ephemeris for the Crab, the nightly
  fold's phase for B1937+21 (HISTORY 12-17).
- **Its own limit** (user): ``max_scheduled_dumps`` of a target in 12 h,
  counted apart from ``max_beam_dumps``, so a night of the job's dumps
  cannot use up a telescope's trigger of the same target.
- **Apart from the telescopes' triggers everywhere else.**  Prometheus
  alerts on every forwarded and every refused trigger
  (``choco_baseband_triggers_total``); 300 dumps a night would be 300
  alerts, so the job's dumps have their own counter.  The record of a
  trigger holds every node's reply, 0.7 MB a line; the job's lines hold
  counts.  ``/triggers`` lists the newest 100 records, and dumpplot draws
  every forward, one in a run: the job's dumps are in neither list.
- **5 dumps a run, 3 s apart, all in the past.**  kotekan waits for the
  part of a span that is ahead of the ring, so a start 1 s ago is whole;
  the oldest start (13 s) has its highest frequency 15 s back, inside the
  20 s.  ``load_config`` refuses a spacing that reaches further.
- The data rate is accepted (user): about 16 GB a night for the Crab and
  3 GB for each of the other two, at the limit.

**Crab dumps timed to the pulses, and none without gains (2026-12-22).**
Of 100 untimed dumps 54–58 held the main pulse and 14–18 both it and the
interpulse, 13.7 ms later.  Both fit in 18.4 ms with 2.3 ms on each side.
The phase is our own: giant pulses in the dumps of 12-18 and 12-22 came at
0.923 and 0.919 of Jodrell's 15 OCT 26 ephemeris (their DM, 56.711, moves
the arrival at infinite frequency by +0.004).  That is 2.6 ms before its
prediction, and it drifts by about 0.035 ms a day, so the margin lasts
some weeks; then ``phase``, or the ephemeris, needs an update, by hand in
chord-sysops.  A glitch needs one at once.  The start stays in whole ms,
which the ``event_id`` holds.  The millisecond pulsars need no timing:
every dump spans whole rotations.  500 of the first 900 dumps were zeros,
taken after the calibration job had withdrawn the gains.

Not done: several dumps in one second are untested on the nodes (the job
stays at one in 3 s).  dumpgains looks at every dump directory in each
run; with hundreds more a night that scan grows.
