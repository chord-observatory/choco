"""caput tasks that let chord_pipeline's nightly calibration run in frequency blocks.

chord_pipeline's own tasks do the science, unchanged.  A night does not fit in
memory in one piece, so the job runs it in three kinds of caput run:

1. one per frequency block: load, system sensitivity, eigendecomposition
   (made here, or kotekan's from the files: :class:`EigenFromFile`);
2. one for the band: RFI mask from the sensitivity, then gains from the
   decompositions;
3. one for the ring map's channels.

The tasks here are the joints: cut a timestream to the samples the
calibration reads (:class:`SelectNearTransit`), carry what the telescope
model needs across runs (:class:`SaveHeader`, :class:`TelescopeFromHeaders`),
keep the sensitivity of a block with impossible powers (:class:`SystemSensitivity`),
join the blocks along frequency (:class:`ConcatFreq`), and mask the
decompositions after the fact (:class:`MaskEigen`).

This module runs in the pipeline's venv, never in choco's.
"""

from __future__ import annotations

import glob
import pickle

import fluxcat
import numpy as np
from caput import config
from caput.containers import ContainerPrototype, copy_datasets_filter, empty_like
from caput.pipeline import tasklib
from caput.pipeline.exceptions import PipelineStopIteration
from chord_pipeline.analysis.rfi import ComputeSystemSensitivity
from chord_pipeline.core import container as ccontainers
from chord_pipeline.core.telescope import CHORDPathfinder
from chord_util import rfi as crfi
from draco.core import io
from draco.util import tools

import eigenframe


def _array(dset):
    """The whole of a dataset as a writable numpy array (one MPI rank)."""
    arr = dset[:]
    return getattr(arr, "local_array", arr)


def _hour_angle(telescope, source, times):
    """Hour angle of `source` in radians, as EigenCalibration computes it."""
    body = fluxcat.FluxCatalog[source].skyfield
    ttrans = telescope.transit_times(body, times[0])[0]
    ra = telescope.unix_to_lsa(times)
    src_ra, _ = telescope.object_coords(body, date=ttrans, deg=True)
    return np.radians(((ra - src_ra + 180.0) % 360.0) - 180.0)


class SystemSensitivity(ComputeSystemSensitivity):
    """ComputeSystemSensitivity, with no NaN where the autocorrelations are negative.

    The N2 correlator's result is wrong, and can be a negative power, when a
    voltage sample is -8.  The radiometric noise is then the root of a
    negative number, and caput does not save a container with a NaN: the
    block would have no sensitivity file.  Such a sample gets a radiometric
    noise of 0, which RFISensitivityMask takes as missing and masks.
    """

    def process(self, data):
        with np.errstate(invalid="ignore"):
            metrics = super().process(data)
        radiometer = _array(metrics.radiometer)
        bad = np.isnan(radiometer)
        if np.any(bad):
            radiometer[bad] = 0.0
            self.log.warning(
                f"{int(bad.sum())} samples in {int(np.any(bad, axis=(1, 2)).sum())} channels "
                "have negative autocorrelations; they will be masked."
            )
        return metrics


class SelectNearTransit(tasklib.base.ContainerTask):
    """Cut a timestream to the samples within an hour angle of a source.

    EigenCalibration reads nothing beyond its `max_hour_angle`, so the
    decomposition of the other samples is work nobody uses.  The output is a
    copy; the input is not changed.

    Attributes
    ----------
    source : str
        Name of the source in fluxcat's catalogue.
    max_hour_angle : float
        Keep the samples with ``|HA| <= max_hour_angle``, in degrees.  Must
        not be less than EigenCalibration's.
    skip_static : bool
        Zero the weights of the channels of the CHORD static mask, so that
        PerformEigenDecomp skips them.  RFISensitivityMask masks these
        channels whatever the data say, and MaskEigen checks that it did.
    """

    source = config.Property(proptype=str)
    max_hour_angle = config.Property(proptype=float)
    skip_static = config.Property(proptype=bool, default=True)

    def setup(self, telescope):
        self.telescope = io.get_telescope(telescope)

    def process(self, data):
        ha = _hour_angle(self.telescope, self.source, data.time)
        near = np.flatnonzero(np.abs(ha) <= np.radians(self.max_hour_angle))
        if near.size == 0:
            raise RuntimeError(f"No sample within {self.max_hour_angle} deg of {self.source}.")
        self.log.info(f"Keeping {near.size} of {ha.size} time samples.")
        # One transit: the samples are consecutive
        if near[-1] - near[0] + 1 != near.size:
            raise RuntimeError(f"The timestream holds more than one transit of {self.source}.")
        near = slice(int(near[0]), int(near[-1]) + 1)

        data.redistribute("freq")
        out = empty_like(data, time=data.index_map["time"][near])
        for name in data.datasets:
            if name not in out.datasets:
                out.add_dataset(name)
        out.redistribute("freq")
        copy_datasets_filter(data, out, "time", near, copy_without_selection=True)

        if self.skip_static:
            static = crfi.frequency_mask(data.freq, timestamp=data.time[0])
            _array(out.weight)[static] = 0.0
            self.log.info(f"{int(static.sum())} of {static.size} channels are in the static mask.")
        return out


class EigenFromFile(tasklib.base.ContainerTask):
    """Make PerformEigenDecomp's output from the decomposition in the files.

    kotekan's EigenN2Iter decomposes each sample in real time and the files
    keep its top eigenpairs, of the visibilities with the F-engine's digital
    gains in them.  This task moves them to the pipeline's frame, where the
    gains are divided out (see eigenframe.py).

    ``erms`` is PerformEigenDecomp's, the standard deviation of the
    eigenvalues that are not signal, from the residual of the visibilities
    on the baselines EigenN2Iter did not mask.  It is 0 for a sample whose
    solve did not converge (kotekan's ``erms`` is not positive), so that
    EigenCalibration leaves the sample out of the fit; the eigenpairs of the
    last iteration are kept, for its off-source eigenvalue.

    Attributes
    ----------
    min_baseline : float
        EigenN2Iter's `min_baseline_m` when the files were written: it masked
        the baselines shorter than this, in metres (0: none, not even the
        autocorrelations).
    """

    min_baseline = config.Property(proptype=float)

    def setup(self, telescope):
        self.telescope = io.get_telescope(telescope)

    def process(self, data):
        ninput = data.input.size
        if data.prod.size != ninput * (ninput + 1) // 2:
            raise RuntimeError("Must provide visibilities in upper triangle format.")
        for name in ("eval", "evec", "erms"):
            if name not in data.datasets:
                raise RuntimeError(f"The files have no real-time decomposition ({name}).")

        data.redistribute("freq")
        vis, weight = _array(data.vis), _array(data.weight)
        f_evec, f_eval = _array(data.datasets["evec"]), _array(data.datasets["eval"])
        f_erms = _array(data.datasets["erms"])
        nfreq, nev = f_evec.shape[:2]

        tindex = np.array(
            tools.find_inputs(self.telescope.input_index, data.input, require_match=True)
        )
        good = self.telescope.feedmask[(tindex, tindex)]
        gain = np.ones((nfreq, ninput), dtype=np.complex64)
        if data.attrs.get("digital_gains_applied", False):
            gain = _array(data.datasets["digital_gain"])

        prod = data.prod
        input_a, input_b = np.array(prod["input_a"]), np.array(prod["input_b"])
        index_auto = np.flatnonzero(input_a == input_b)
        stack = np.zeros(ninput, dtype=[("prod", "<u4"), ("conjugate", "u1")])
        stack["prod"][:] = np.arange(ninput)
        out = ccontainers.TimeEigenDecomp(
            prod=prod[index_auto],
            stack=stack,
            ev=np.arange(nev, dtype=int),
            axes_from=data,
            attrs_from=data,
            distributed=data.distributed,
            comm=data.comm,
        )
        out.redistribute("freq")
        for dset in out.datasets.values():
            dset[:] = 0
        _array(out.vis)[:] = vis[:, index_auto]
        _array(out.weight)[:] = weight[:, index_auto]
        evec, evalue, erms = (_array(out.datasets[n]) for n in ("evec", "eval", "erms"))

        position = self.telescope.feedpositions[tindex]
        dist = np.sqrt(np.sum((position[input_a] - position[input_b]) ** 2, axis=-1))
        unmasked = dist >= self.min_baseline

        # A sample kotekan could not decompose has erms -FLT_MAX
        solve = (f_erms > -1e30) & np.any(f_eval > 0, axis=1) & np.any(weight > 0, axis=1)
        nconv = 0
        for ff in range(nfreq):
            tt = np.flatnonzero(solve[ff])
            if tt.size == 0:
                continue
            # Inputs of the stored decomposition that the pipeline also takes
            use = (
                np.any(f_evec[ff][:, :, tt] != 0, axis=0)
                & (good & (gain[ff] != 0))[:, np.newaxis]
            )
            vec, lam, U = eigenframe.to_pipeline_frame(
                f_evec[ff][:, :, tt], f_eval[ff][:, tt], gain[ff], use
            )
            evec[ff][:, :, tt] = vec
            evalue[ff][:, tt] = lam
            converged = f_erms[ff][tt] > 0
            erms[ff][tt] = np.where(
                converged,
                eigenframe.residual_erms(vis[ff][:, tt], U, use, input_a, input_b, unmasked),
                0.0,
            )
            nconv += int(converged.sum())

        self.log.info(
            f"{int(solve.sum())} of {solve.size} samples have a decomposition in the files; "
            f"{nconv} of them converged."
        )
        return out


class SaveHeader(tasklib.base.MPILoggedTask):
    """Write what :meth:`CHORDPathfinder.from_data` reads from a timestream,
    and the digital gains.

    Attributes
    ----------
    path : str
        File to write.
    """

    path = config.Property(proptype=str)

    def next(self, data):
        info = data["input_info"]
        header = {
            "freq": np.array(data.index_map["freq"]),
            "input": np.array(data.index_map["input"]),
            "feed_positions_m": np.array(info["feed_positions_m"][:]),
            "pol": np.array(info["pol"][:]),
            "attrs": dict(data.attrs),
        }
        # The F-engine gains the loader divided out, for the gains in kotekan's frame
        if "digital_gain" in data.datasets:
            header["digital_gain"] = np.array(_array(data.datasets["digital_gain"]))
        with open(self.path, "wb") as fh:
            pickle.dump(header, fh)


class _HeaderData:
    """The parts of a timestream that :meth:`CHORDPathfinder.from_data` reads."""

    def __init__(self, headers):
        first = headers[0]
        self.index_map = {
            "freq": np.concatenate([h["freq"] for h in headers]),
            "input": first["input"],
        }
        self.attrs = first["attrs"]
        self._groups = {
            "input_info": {"feed_positions_m": first["feed_positions_m"], "pol": first["pol"]}
        }

    def __getitem__(self, name):
        return self._groups[name]


class TelescopeFromHeaders(tasklib.base.MPILoggedTask):
    """Make the telescope of the night from the blocks' headers and the input map.

    Attributes
    ----------
    headers : str
        Glob of the files :class:`SaveHeader` wrote; their sorted order is
        the order of the blocks in frequency.
    channels : list of int, optional
        Give the telescope only these channels of the band.  CollateProducts
        wants every channel of the telescope in its timestream.
    telescope_config : dict
        As for chord_pipeline's TelescopeFromData.
    """

    headers = config.Property(proptype=str)
    # None (every channel) can be given in so many words
    channels = config.Property(
        proptype=lambda value: None if value is None else [int(c) for c in value], default=None)
    telescope_config = config.Property(proptype=dict, default={})

    _done = False

    def next(self, inputmap):
        if self._done:
            return None
        self._done = True
        headers = []
        for path in sorted(glob.glob(self.headers)):
            with open(path, "rb") as fh:
                headers.append(pickle.load(fh))
        if not headers:
            raise RuntimeError(f"No header matches {self.headers}.")
        data = _HeaderData(headers)
        if self.channels is not None:
            data.index_map["freq"] = data.index_map["freq"][list(self.channels)]
        tel = CHORDPathfinder.from_data(data, inputmap, **dict(self.telescope_config))
        self.log.info(f"Telescope from {len(headers)} headers: {len(tel.frequencies)} channels.")
        return tel


class ConcatFreq(tasklib.base.ContainerTask):
    """Join containers of adjacent frequency blocks into one.

    Attributes
    ----------
    files : str
        Glob of the blocks' files; their sorted order is the order in
        frequency.  Every dataset with a frequency axis is joined along it;
        the others, and the attributes, are those of the first block.
    """

    files = config.Property(proptype=str)

    _done = False

    def process(self):
        if self._done:
            raise PipelineStopIteration
        self._done = True

        paths = sorted(glob.glob(self.files))
        if not paths:
            raise RuntimeError(f"No file matches {self.files}.")

        first = ContainerPrototype.from_file(paths[0], distributed=False)
        freq_maps = [first.index_map["freq"]]
        for path in paths[1:]:
            block = ContainerPrototype.from_file(path, distributed=False, ondisk=True)
            freq_maps.append(np.array(block.index_map["freq"]))
            block.close()
        freq = np.concatenate(freq_maps)
        if np.unique(freq["centre"]).size != freq.size:
            raise RuntimeError(f"The blocks of {self.files} repeat a channel.")

        out = type(first)(
            axes_from=first, attrs_from=first, freq=freq, distributed=True, comm=self.comm
        )
        for name in first.datasets:
            if name not in out.datasets:
                out.add_dataset(name)
        out.redistribute("freq")

        start = 0
        for ii, path in enumerate(paths):
            block = first if ii == 0 else ContainerPrototype.from_file(path, distributed=False)
            stop = start + block.index_map["freq"].size
            for name, dset in block.datasets.items():
                axes = list(dset.attrs["axis"])
                if "freq" in axes:
                    sel = [slice(None)] * len(axes)
                    sel[axes.index("freq")] = slice(start, stop)
                    _array(out.datasets[name])[tuple(sel)] = dset[:]
                elif ii == 0:
                    _array(out.datasets[name])[:] = dset[:]
            start = stop
        self.log.info(f"Joined {len(paths)} blocks of {self.files}: {freq.size} channels.")
        return out


class MaskEigen(tasklib.base.ContainerTask):
    """Leave a masked sample's decomposition as PerformEigenDecomp would have.

    chord_pipeline masks the timestream and then decomposes it, which skips
    the masked samples and leaves their eigenvalues, eigenvectors and weights
    at zero.  Here the decomposition ran before the mask existed, so the same
    samples are set to zero afterwards.
    """

    def process(self, eigen, rfimask):
        if not np.array_equal(eigen.freq, rfimask.freq):
            raise RuntimeError("The decomposition and the mask have different channels.")
        index = np.searchsorted(rfimask.time, eigen.time)
        if index.max() >= rfimask.time.size or not np.array_equal(
            rfimask.time[index], eigen.time
        ):
            raise RuntimeError("The decomposition has samples the mask does not.")
        mask = _array(rfimask.mask)[:, index]

        # A channel SelectNearTransit skipped must be one the mask covers
        evec = _array(eigen.datasets["evec"])
        weight = _array(eigen.weight)
        undone = ~mask & ~np.any(evec[:, 0] != 0, axis=1) & np.any(weight > 0, axis=1)
        if np.any(undone):
            raise RuntimeError(
                f"{int(undone.sum())} samples in {int(np.any(undone, axis=1).sum())} channels "
                "are not masked but have no decomposition."
            )

        evals = _array(eigen.datasets["eval"])
        evals[np.broadcast_to(mask[:, np.newaxis, :], evals.shape)] = 0.0
        _array(eigen.datasets["erms"])[mask] = 0.0
        evec[np.broadcast_to(mask[:, np.newaxis, np.newaxis, :], evec.shape)] = 0.0
        weight[np.broadcast_to(mask[:, np.newaxis, :], weight.shape)] = 0.0
        self.log.info(f"{100.0 * mask.mean():.1f} % of the decomposed samples are masked.")
        return eigen
