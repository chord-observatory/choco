# calibration

The nightly gain calibration of the pathfinder. The science is
[chord_pipeline](https://github.com/chord-observatory/chord_pipeline)'s
(A. Chakraborty's nightly configuration): an RFI mask from the system
sensitivity, gains from the eigendecomposition of the calibrator transit, and
a ring map. This directory has the code that runs it each night and sends the
gains to kotekan.

The job has two halves on two hosts.

| Script | Host | Runs in | Started by |
|---|---|---|---|
| `nightly.py` | calibration host (corrcal) | the pipeline's venv | chord-sysops' `calibration-nightly.timer` |
| `calibration.py` | choco host | choco's venv | `choco-calibration.timer` (every 10 minutes) |

Both read `/etc/choco/calibration.yaml` (see `calibration.example.yaml`).

## nightly.py

A night is one transit of the calibrator (Tau A) and 3.55 hours on each side
of it, from one acquisition. A run does these steps:

1. Find the newest complete night that has no products. If there is none,
   stop. The timer can thus tick frequently.
2. Run the pipeline on blocks of 64 frequency channels, four blocks at a time:
   load, system sensitivity, eigendecomposition. A full night does not fit in
   memory in one piece.
3. Run the band stage: RFI mask, gains, flagging, interpolation.
4. Run the ring map stage on the 54 ring-map channels.
5. Write the gains in kotekan's frame (`gain_kotekan_<name>.h5`).
6. Copy the products to `<product_dir>/<acquisition>_<YYYYMMDD>/`.

The products of a night are these files. `<name>` is
`<acquisition>_<YYYYMMDD>`.

| File | Contents |
|---|---|
| `rfimask_sens_mad_<name>.h5` | RFI mask (frequency, time) |
| `gain_flagged_<name>.h5` | measured gains after the amplitude flags |
| `gain_final_<name>.h5` | the same, with the HI absorption channels interpolated |
| `gain_interp_<name>.h5` | gains in every channel (interpolated across masked channels) |
| `ringmap_<name>.h5` | ring map of 54 channels |
| `gain_kotekan_<name>.h5` | the gains for the relay, in kotekan's frame: `gain_final`, and `gain_interp` in the channels where it has no gain |
| `inputmap_<name>.h5` | the inputs and their flags |
| `night.json` | the record of the run; its presence means the night is done |
| `logs/` | the caput configurations and logs of the stages |

The directory is built in `<product_dir>/.partial/` and renamed, so a reader
sees a complete night or no night. `<product_dir>/run.json` is the record of
the last run and `state.json` is the record of the newest night.

The products stay in `<product_dir>`, on the data mount: no job removes
them. The work directory (`nightly.work_dir`, local disk) holds only the
night that is in progress. A run removes the work directory of its night
when the products are in place.

A run that fails keeps its work directory, and the next run continues from
the blocks that are done. After three failed runs the night is left alone;
remove its work directory to try again. When the night is older than
`lookback_nights`, the timer does not run it again, and the next run
removes its work directory. To run one night again, remove its
product directory, then:

```bash
nightly.py -c /etc/choco/calibration.yaml --night 2026-12-02 -v
```

The pipeline's tasks and parameters are not changed. `pipeline_tasks.py` has
the tasks that join the stages, and `stage_configs.py` has the caput
configurations (the parameters are those of chord_pipeline's nightly
configuration: change them there first). The eigendecomposition is made only
within 20 degrees of hour angle, because EigenCalibration reads nothing
beyond that. On a test of 64 channels the RFI mask, the gains and the ring
map are bit-identical to those of the unchanged pipeline (2026-12-03).

### The decomposition in the files

kotekan's EigenN2Iter decomposes each sample in real time, and the N² files
keep the two largest eigenpairs. With `nightly.decomposition: file` the
blocks use these eigenpairs and do not decompose the visibilities again.
This removes about three quarters of the time of a block. The default is
`recompute`.

A night uses the decomposition in its files only if all of these are true.
If one is not, the night is decomposed again and the log gives the reason.

- The files have `eval`, `evec` and `erms`, with two or more eigenpairs.
- Each node's EigenN2Iter had the same `min_baseline_m`, and it is not less
  than the 15 m that the pipeline masks.
- The digital gains do not change in the night. The stored eigenvectors
  have the digital gains in them.

`night.json` records the decomposition that the night used. `eigenframe.py`
divides the digital gains out of the stored eigenpairs and calculates the
`erms` that EigenCalibration reads. This `erms` is the spread of the
eigenvalues after the first two; the pipeline's own is the spread after the
first four. On a test of 64 channels with a decomposition made as kotekan
makes it (15 m mask, rank 2), the same channels and inputs have gains. The
gains agree with those of `recompute` to 0.2 % in amplitude and 0.03 degrees
in phase, and the weights are 0.6 times as large (2026-12-03). Compare the
two on a night that kotekan recorded with the mask before you change the
default.

## calibration.py

The relay. A run does these steps:

1. Read `state.json` in the product directory. If the newest night is
   already sent, stop.
2. Copy `gain_kotekan_<name>.h5` to `/var/lib/choco/calibration/`. choco's
   page shows the newest copy.
3. Check the gains (see below).
4. POST the gains to choco (`POST /update/<group>`, endpoint
   `updatable_config/gains`). choco sends them to each kotekan node. kotekan
   records them in the N² files; it does not apply them.

The gains are not sent in these conditions. The run is `ok` and the page
gives the reason.

- The F-engine was started again after the transit. A start changes the
  delays, and the gains from before it are then incorrect. The job compares
  `frame0_unix_ns` of the N² file at the transit with that of the newest
  file. A restart of kotekan starts a new acquisition but does not change
  the delays, so it does not stop the gains. If a file does not have
  `frame0_unix_ns`, the gains are sent only to the acquisition of the
  transit.
- The digital gains of the F-engine changed after the transit.
- Less than `relay.min_good_frac` of the calibrated band has a measured
  gain. The interpolated gains do not count.
- `choco.url` is not set, or the run is a dry run (`-n`).

The run fails (exit code 1) if a gain is not finite or if the channels and
elements of the gains are not those of the N² files.

## The gains in kotekan's frame

The pipeline divides the normalised digital gains out of the visibilities
before it calibrates. kotekan's visibilities contain the digital gains.
Thus `gain_kotekan` is the pipeline's gain divided by the normalised digital
gain. It has all the 7424 channels and 128 elements of the N² files, in the
order of the files. The gains multiply the visibilities:
`V_cal[i, j] = g[i] * conj(g[j]) * V[i, j]`.

A gain of 0 with weight 0 means "no solution": a masked channel, a bad input,
or a channel outside the calibrated band (300 to 1500 MHz).

## Tests

```bash
cd jobs/calibration && ../../.venv/bin/pytest
```

The tests do not run the pipeline, which needs its own venv.
