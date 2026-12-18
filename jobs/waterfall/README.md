# waterfall

Per-acquisition upper-triangle visibility waterfalls, rendered from the
kotekan N² files under `/mnt/cs00/data/kotekan_vis_files/subset/` and
served through choco's `/files` page.

One PNG per correlation product per acquisition, which **grows** as
kotekan writes: each new source file appends its time samples as
scanlines. Nothing is recomputed and no written byte is rewritten.

```sh
../run-job.sh waterfall/waterfall.py /etc/choco/waterfall.yaml   # one pass
python waterfall.py -c waterfall.yaml -n          # what is pending
python waterfall.py -c waterfall.yaml --acq acq_20260723_232332_046022478
python waterfall.py -c waterfall.yaml --max-files 0 --level 4   # backfill
python waterfall.py -c waterfall.yaml --repalette    # recolour, no pixels touched
python waterfall.py -c waterfall.yaml --relabel      # re-read element labels
```

Element labels come from the source file's per-element `index_map/label`
(kotekan chord.2021.10+988 on: one entry per element of the file's own
axis, `B4p1`-style up to kotekan PR #1695 and `A01X`-style from then on,
both mapped to choco's `X`/`Y` names by `choco.dishlabels` against
`index_map/pol`); a file in any other label layout gets no labels rather
than a guess.  They are written once per acquisition; `--relabel`
re-derives them from any one remaining source file and rewrites nothing
else — the pass to run after a reader change, as for the first `A01X`
acquisitions (2026-10-01 to 10-03), which were rendered unlabelled.

## Why it is shaped this way

**Files are immutable once they appear.** kotekan writes into
`.partial/vis_<idx>.h5` and *renames* the finished file into the
acquisition directory — verified live, with the inode preserved across
the move. So the file list only ever grows, which is what makes the
whole pipeline append-only. `.partial` is never read.

**One sequential pass per file, priced in chunks.** `vis` is chunked
`(16 freq, every product, every time)` — 42 MB a chunk at 128 elements —
and a chunk decompresses whole. A product therefore costs nothing once
its chunk is open, and a chunk skipped is a chunk never read: the
reducer makes one pass over the chunks the acquisition's selection
names (`freq_stride`: one chunk in N) and never loops products.

**A selection per acquisition.** With 128 elements every product is 8256
images and a 2 GB buffer per file, and a contact sheet nobody can read.
`products` names what a new acquisition keeps — the autos, every
same-polarization cross with the reference elements, named pairs — and
the index records it (products by their inputs, channels by index), so
later files are matched to it by name and a config change shapes only
the next acquisition.

**The overview sees every product.** The pass opens each chunk whole, so
every product is in memory for nothing, and three small things are kept
from it (`reduce.OverviewSpec`) on a grid of cells, a chunk cut into
`overview_split` columns by a file cut into `overview_split` rows (2:
8 channels by half a file; acquisitions before 2026-10-27 have a cell
per chunk and file): per product the mean |V| over each cell
(`coarse.dat`; any product renders on request as a waterfall at cell
resolution), per element the mean over its partners of
|V_ab| / √(V_aa V_bb) per cell (`co_eNNNN.png`; a feed kotekan masked is
not a partner, in acquisitions started from 2026-11-14; neither is an
element that is not a dish of the array, an RFI antenna by
`index_map/type`, from 2026-12-18: it is left out of the array's coherence
below, its own image is its coherence with the array's feeds, and its
autocorrelation has a scale of its own), and per band the same
coherence as an element × element matrix, one frame per file (`matrix.dat`; the matrix page steps through them and a
click on a cell opens that product).  Coherence is an amplitude mean,
not a coherent sum — the sky rotates through the fringes of a long
baseline inside one file — and is drawn on a log scale from 1e-3 (one
chunk's noise floor) to 1.  The web renders cube slices with the stdlib;
no numpy reaches the web process.

**The masks are recorded beside the data.** Each file also gives one
line of `diag.jsonl` (`reduce.read_diag`, ~10 KB, 0.1 s): per element
and bin, how many X-engine streams masked it (from one chunk of
`flags`, since channel i is stream i mod 16; in an upchannelized file
it is stream (i // U) mod 16, with U from `index_map/freq_upchan_index`) among those that delivered;
per stream and bin, the RFI and packet-loss fractions, whether the RFI
mask was on, and the share of channels with no frame; how many feeds
each stream masked (a stream out of step missed or lagged a flag
update); and the file's gains update, fringestop state and kotekan
builds.  For a file that has just landed, the line also names the node
behind each stream: with a `choco:` block in the config, each started
node's kotekan `/metrics` is read once per run, its
`kotekan_N2accumulate_frac_valid_fpga_ticks` gauges name the channels
it accumulates, and stream = channel mod 16 (the `skipped_frames`
gauges are not read: their `freq_id` is the index within the frame).
Two nodes accumulating one stream are both named, `a/b`.  The web
joins the lines to the files by index, so a file without one is a gap.

**The array's coherence** (`co_array.png`) is each cell's median over
the elements' `co_eNNNN.png`, appended with them.  An acquisition
started before it existed has it rebuilt from those images at the start
of the next run.  `co_array_full.png` is the same per channel and bin:
the pass already has each element's mean over its partners at every
channel and bin before it averages them into cells, so the median there
costs about 10 ms a chunk (4 s a file).  The acquisition page shows the
cell image; a click opens the full one.

**The visibility triangles** (`co_matrix.png`) are one n_el × n_el
image: below the diagonal `matrix.dat` averaged linearly over every band
and file, above it the latest file averaged over the bands.  Its palette
is equalized over the pairs (the diagonal left out), as the waterfalls'
are over their pixels: on the log scale from 1e-3 half the pairs sit in
a fifth of a decade (0.06-0.10 on `acq_20261023_142451`).  It is
rewritten after each run that appends (and at the start of a run when
behind).  The
running sums and the rows they cover are in `matrix_mean.npz`, so a run
reads only the new rows; sums ahead of the commit are rebuilt.

**Time is thinned in whole files.** A chunk spans every bin of its file,
so skipping bins saves nothing; `file_stride` folds one file in N and
halves the link at 2.

**Rows are time.** Frequency-major compresses ~10% better and cannot be
appended to at all. Appending costs 2.5% (crosses) to 15% (autos) over an
ideal monolithic encode, and still beats one file per source file.

**The equalization lives in the palette.** Histogram-equalizing the
*pixels* costs ~15% (it is maximum-entropy by construction) and, worse,
goes stale while the acquisition is still growing. Instead the pixels
hold a linear log stretch and the 256-entry `PLTE` carries the
equalization, re-derived from an accumulated index histogram and
rewritten in place in constant time. Measured against true equalization:
ΔE mean 0.7–1.5, about the just-noticeable-difference threshold.
The autocorrelations of one polarization share one scale and one
palette (`scale_groups` in the index), so their levels compare.

**The gains are divided out** (`divide_gains`, on by default; fixed per
acquisition, recorded as `gains: "divided"` in the index). The F-engine
sets its digital gains to bring every input to the same level, a dead one
included, so |V| as written hides the bandpass and the dead feeds. Each
file carries the gains it was taken with (`/digital_gains`, kotekan's
copy of the F-engine's archive), and `reduce.gain_weights` places each
element on its board from the file's `config_json` (`dish_inputs`,
`crs_board_remap`). The pixels and `coarse.dat` are then |V_ab| /
|g_a g_b| per channel: the power at the ADCs, apart from where the
F-engine's 4-bit requantization clips. A gain update is then no step.
The coherence and the matrix use |V| as written; the gains cancel there.
A file of a divided acquisition without usable gains is skipped (its rows
would sit on another scale). About 7 s of numpy per 128-element file.
Acquisitions started before this keep the gains in.

**An upchannelized file has its filter shape divided out too** (fixed per
acquisition, recorded as `fine_shape` in the index). Such a file resolves
the inside of each F-engine channel, so every coarse channel shows its
filter's response: at 8 fine channels the levels are 0.57, 0.76, 0.94, 1,
1, 0.94, 0.76, 0.57 (measured 2026-12-17), a stripe every 8 channels.
`reduce.fine_shape` measures the shape on the autocorrelations of the
acquisition's first file, and the pixels and `coarse.dat` are divided by
it. This is for the display: the edge channels still hold power that the
neighbouring coarse channel aliased in. An acquisition started before
this keeps its stripes; remove its image directory to draw it again.

**Newest acquisition first, capped work per run.** A full backfill is
~24 h; the live acquisition must never wait behind it.

## Layout

```
<waterfalls_dir>/<root>/<acq>/
    index.json      the commit record — shape, scale, per-image state
    freq.npy        frequency axis, written once
    times.bin       int64 per scanline, appended
    counts.npy      (n_prod, 256) index histogram, drives the equalization
    thumbs.dat      (n_files, n_prod, n_bins) uint8, appended
    coarse.dat      (n_rows, n_prod_file, n_chunk) uint8, the overview, appended
                    (rows_per_file rows a file)
    matrix.dat      (n_files, n_band, n_el, n_el) uint8, appended
    diag.jsonl      one JSON line per file: masks and delivery, appended
    co_array.png    the array's coherence, rows_per_file scanlines a file
    co_array_full.png  the same per channel and bin
    co_matrix.png   matrix.dat over the bands: below the diagonal the mean of every file
                    (matrix_mean.npz its sums), above it the latest file
    coarse_times.bin, coarse_freq.npy, coarse_scale.npy, palette.bin
    e0000/wf_e0000xe0000.png    th_e0000xe0000.png    co_e0000.png
```

Element indices are zero-padded to four digits and sharded by the first
input, so a lexical sort is a numeric sort and no directory holds more
entries than there are elements.

The tree is a **sibling of the data, not a subdirectory of each
acquisition**: the acquisition directories are owned by the NFS-squashed
writer and are not writable by anyone else. It contains only relative
paths, so it can be moved or copied wholesale with the data.

## Removal of old images

`keep_cross_days` removes the cross products' images of an acquisition
that ended that many days ago, and `keep_days` removes its whole image
directory (`expire.py`; both off by default, 30 and 90 on site). The age
counts from the last scanline, or from the last change of the source
directory if that is later: the job can be behind on an acquisition that
still records. Autocorrelations, coherence images and the
overview stay until `keep_days`, so every pair can still be opened at cell
resolution where there is an overview.

Only the image tree is written. A config whose image tree overlaps a source
root is refused, and a file of a kind the job does not write is left and
reported. The job folds nothing more into a trimmed acquisition (`trimmed`
in the index) and does not start one older than `keep_days`, so removed
images do not come back while their source files are on disk. A run stops
after about 5000 files. `-n` lists what would go.

## Crash safety

`index.json` is the commit point and the only authority on what is done.
It records the byte length of the last completed write for every
append-only file, and is written *after* every other write. A run that
died partway through therefore leaves files that are too long, never too
short; each append seeks to the recorded offset, truncates, and redoes
its work. There is no repair pass, and re-running is always safe.

## Cost

Measured on choco.site against live files, 32 elements / 528 products:

| | |
|---|---|
| per source file | 36.7 MB across 528 images |
| read + write per file | ~4.5 s + ~3.3 s |
| peak RSS | ~200 MB (the index buffer is `n_prod × n_time × n_freq`) |
| whole `subset` archive | ~200 GB in ~16,000 files, 8.1% of the source |

Storage is O(N²) in element count when every product is kept: 100
elements is ~358 MB per source file and ~157 GB per observing day.

Measured 2026-10-17 on the 128-element files (12 GB, 8256 products,
40 bins) with the example config's selection (254 products, one chunk
in four):

| | |
|---|---|
| one chunk in four, no overview | 96 chunks, ~2 GB on the wire, 40–60 s |
| every chunk with the overview | 385 chunks, ~8 GB on the wire, 171 s + 21 s for the scale |
| index buffer | 62 MB (254 × 40 × 6145) |
| the overview per file | 3.2 MB coarse + 128 KB matrix + 128 scanlines |
| peak RSS | ~0.5 GB |

`max_files_per_run` bounds the work, not the size.  A root can have a
smaller limit of its own (`max_files` in its `roots:` entry): the
upchannelized files are 5.6 GB each and take about 2 min a file
(measured 2026-12-17), and without a limit their backlog takes the run
from the roots before it.

## Files

- `wfpng.py` — the append-only palette PNG: encode, append, in-place
  palette swap, a strict verifying decoder, quantization, equalization.
- `reduce.py` — one file to scanlines: axes, value scale, the streaming
  quantizer, thumbnail rows, the mask and delivery record.
- `store.py` — the per-acquisition store and its commit discipline.
- `expire.py` — the removal of old images.
- `waterfall.py` — the job: discovery, budget, state file, exit codes.
