"""The caput configs of the three kinds of run (see pipeline_tasks.py).

The science parameters are those of chord_pipeline's nightly config
(A. Chakraborty, 2026-12): change them there first, then here.  Stdlib only.
"""

from __future__ import annotations

# Channels of the ring map: 50 clean ones across the band and 4 at the HI line
RINGMAP_FREQS = [
    300.1953, 326.3672, 342.9688, 355.4688, 390.2344, 408.9844, 428.7109, 449.2188,
    469.9219, 487.5, 506.0547, 537.3047, 559.7656, 578.125, 595.8984, 616.7969,
    653.125, 663.6719, 685.7422, 709.9609, 716.7969, 756.25, 771.4844, 792.9688,
    814.2578, 823.8281, 857.2266, 868.75, 900.0, 928.3203, 942.7734, 964.2578,
    985.7422, 1007.0312, 1025.1953, 1050.0, 1071.2891, 1104.2969, 1114.2578,
    1128.5156, 1315.2344, 1328.5156, 1349.8047, 1371.2891, 1392.7734, 1414.0625,
    1420.1172, 1420.3125, 1420.5078, 1420.7031,
    1435.5469, 1457.0312, 1478.3203, 1499.8047,
]  # fmt: skip

#: The calibrated band, MHz.  The files span more since 2026-11-12.
FREQ_RANGE = (300.0, 1500.0)

_HEAD = """\
pipeline:
  logging:
    root: INFO
  tasks:
    - type: caput.pipeline.tasklib.base.SetMPILogging
      params:
        level_rank0: INFO
        level_all: WARNING
"""

_QUERY = """\
    - type: chord_pipeline.core.dataquery.QueryAcquisitions
      out: files
      params:
        acquisition: {acquisition}
        night: '{night}'
        source: {source}
        source_window: {source_window}
        data_root: {data_root}
"""

_BLOCK = """\
    - type: chord_pipeline.core.io.LoadCorrDataFiles
      requires: files
      out: tstream
      params:
        {load_datasets}
        freq_range: [{freq_lo}, {freq_hi}]
        channel_range: [{start}, {stop}]

    - type: chord_pipeline.core.dataquery.QueryInputs
      in: tstream
      out: inputmap
      params:
        save: {save_inputmap}
        output_name: inputmap.h5

    - type: chord_pipeline.core.telescope.TelescopeFromData
      in: [tstream, inputmap]
      out: tel

    - type: pipeline_tasks.SaveHeader
      in: tstream
      params:
        path: header_{block:04d}.pkl

    - type: chord_pipeline.analysis.inputs.SelectGoodInputs
      in: [tstream, inputmap]
      out: tstream_good
      params:
        input_type: dish

    - type: chord_pipeline.analysis.rfi.ComputeSystemSensitivity
      requires: tel
      in: tstream_good
      out: sens
      params:
        exclude_intradish: true
        save: true
        output_name: sens_{block:04d}.h5
"""

#: Baselines shorter than this, in metres (cross-talk, diffuse emission), are
#: masked in the decomposition and filled by its low-rank model.
MIN_BASELINE = 15.0

_NEAR = """\
    - type: pipeline_tasks.SelectNearTransit
      requires: tel
      in: tstream
      out: tstream_near
      params:
        source: {source}
        max_hour_angle: {max_hour_angle}
"""

_EIGEN_RECOMPUTE = """\
    - type: chord_pipeline.analysis.calibration.PerformEigenDecomp
      requires: tel
      in: tstream_near
      out: eigen
      params:
        mask_type: baseline
        mask_threshold: {min_baseline}
        nev: 8
        rank: 4
        niter: 10
        max_ev_rms: 4
        save: true
        output_name: eigen_{block:04d}.h5
"""

# kotekan's decomposition, from the files
_EIGEN_FILE = """\
    - type: pipeline_tasks.EigenFromFile
      requires: tel
      in: tstream_near
      out: eigen
      params:
        min_baseline: {min_baseline}
        save: true
        output_name: eigen_{block:04d}.h5
"""

_RINGMAP_SELECT = """\
    - type: draco.analysis.transform.SelectFreq
      in: tstream
      out: tstream_ringmap
      params:
        channel_index: {channels}
        save: true
        output_name: rm_{block:04d}.h5
"""

_TELESCOPE = """\
    - type: caput.pipeline.tasklib.io.LoadFilesFromParams
      out: inputmap
      params:
        files: [inputmap.h5]
        distributed: false

    - type: pipeline_tasks.TelescopeFromHeaders
      in: inputmap
      out: tel
      params:
        headers: 'header_*.pkl'
        channels: {channels}
"""

_BAND = """\
    - type: pipeline_tasks.ConcatFreq
      out: sens
      params:
        files: 'sens_*.h5'

    - type: chord_pipeline.analysis.rfi.RFISensitivityMask
      in: sens
      out: rfimask
      params:
        mask_type: mad
        include_pol: [XX, YY]
        nsigma_1d: 5.0
        quantile_1d: 0.15
        win_f_1d: 383
        nsigma: 5.0
        niter: 5
        rho: 1.5
        base_size: [75, 91]
        mad_size: [201, 31]
        max_m: 8
        frac_lost_max: 0.1
        # Galactic HI: flagged along time only
        protect_bands: [[1419.0, 1422.0]]
        protect_window: 31
        protect_mad_window: 181
        protect_nsigma: 5.0
        protect_broadband_frac: 0.5
        protect_broadband_width: 5.0
        save: true
        output_name: rfimask_sens_mad_{name}.h5

    - type: pipeline_tasks.ConcatFreq
      out: eigen_unmasked
      params:
        files: 'eigen_*.h5'

    - type: pipeline_tasks.MaskEigen
      in: [eigen_unmasked, rfimask]
      out: eigen

    - type: chord_pipeline.analysis.calibration.EigenCalibration
      requires: tel
      in: eigen
      out: response
      params:
        source: {source}
        eigen_ref: 0
        phase_ref: [64, 0]       # A01Y, A01X
        med_phase_ref: false
        neigen: 2
        window: 0.75
        dyn_rng_threshold: 3.0
        max_hour_angle: {max_hour_angle}

    - type: chord_pipeline.analysis.calibration.TransitFit
      requires: tel
      in: response
      out: fit
      params:
        model: poly_log_amp_poly_phase
        nsigma: 1.0
        absolute_sigma: true
        poly_type: standard
        poly_deg_amp: 5
        poly_deg_phi: 5
        niter: 5
        moving_window: false

    - type: chord_pipeline.analysis.calibration.GainFromTransitFit
      in: fit
      out: gain
      params:
        evaluate: transit
        chisq_per_dof_threshold: 10.0
        alpha: 0.32

    # Gains before interpolation
    - type: chord_pipeline.analysis.calibration.FlagAmplitude
      requires: tel
      in: gain
      out: gain_flagged
      params:
        min_amp_scale_factor: 0.05
        max_amp_scale_factor: 20.0
        nsigma_outlier: 10.0
        nsigma_med_outlier: 10.0
        window_med_outlier: 24
        threshold_good_freq: 0.70
        threshold_good_input: 0.80
        save: true
        output_name: gain_flagged_{name}.h5

    # The calibrator is absorbed by Galactic HI in 1-3 channels near 1420.4 MHz
    - type: chord_pipeline.analysis.calibration.InterpolateCalibratorAbsorption
      in: gain_flagged
      out: gain_final
      params:
        interp_scale: 30.0
        save: true
        output_name: gain_final_{name}.h5

    # Gains in every channel.  Measured gains are unchanged.
    - type: chord_pipeline.analysis.calibration.InterpolateGainFullBand
      in: gain_final
      out: gain_interp
      params:
        interp_scale: 30.0
        save: true
        output_name: gain_interp_{name}.h5
"""

_RINGMAP = """\
    - type: pipeline_tasks.ConcatFreq
      out: tstream
      params:
        files: 'rm_*.h5'

    - type: caput.pipeline.tasklib.io.LoadFilesFromParams
      out: rfimask_band
      params:
        files: [rfimask_sens_mad_{name}.h5]

    - type: draco.analysis.transform.SelectFreq
      in: rfimask_band
      out: rfimask
      params:
        channel_index: {channels}

    - type: caput.pipeline.tasklib.io.LoadFilesFromParams
      out: gain_band
      params:
        files: [gain_final_{name}.h5]

    - type: draco.analysis.transform.SelectFreq
      in: gain_band
      out: gain_final
      params:
        channel_index: {channels}

    # In place: zeroes the weights of the masked samples
    - type: draco.analysis.flagging.ApplyTimeFreqMask
      in: [tstream, rfimask]
      out: tstream_masked

    # Channels without a measured gain (other than the HI channels) get weight 0
    - type: draco.analysis.calibration.ApplyGain
      in: [tstream_masked, gain_final]
      out: tstream_cal
      params:
        inverse: false
        update_weight: true

    - type: draco.analysis.transform.CollateProducts
      requires: tel
      in: tstream_cal
      out: tstream_redavg
      params:
        weight: natural

    - type: draco.analysis.ringmapmaker.RingMapMaker
      requires: tel
      in: tstream_redavg
      out: ringmap
      params:
        npix: 1024
        span: 1.0
        weight: triangular
        weight_ew: natural
        single_beam: true
        save: true
        compression: false
        output_name: ringmap_{name}.h5
"""


def block_config(night: dict, block: int, start: int, stop: int, ringmap_channels: list[int],
                 *, max_hour_angle: float = 20.0, file_min_baseline: float | None = None) -> str:
    """Config of the run of channels [start, stop) of the band.

    *night* holds `acquisition`, `night`, `source`, `source_window` and
    `data_root`; *ringmap_channels* are the ring map's channels in this
    block, counted from *start*.  With *file_min_baseline* the
    decomposition is kotekan's, from the files, which masked the baselines
    shorter than that; without it the block makes its own.
    """
    from_file = file_min_baseline is not None
    text = _HEAD + _QUERY.format(**night) + _BLOCK.format(
        load_datasets="exclude_datasets: " + ("[]" if from_file else "[eval, evec, erms]"),
        freq_lo=FREQ_RANGE[0], freq_hi=FREQ_RANGE[1], start=start, stop=stop,
        block=block, save_inputmap="true" if block == 0 else "false",
    ) + _NEAR.format(source=night["source"], max_hour_angle=max_hour_angle)
    if from_file:
        text += _EIGEN_FILE.format(min_baseline=float(file_min_baseline), block=block)
    else:
        text += _EIGEN_RECOMPUTE.format(min_baseline=MIN_BASELINE, block=block)
    if ringmap_channels:
        text += _RINGMAP_SELECT.format(channels=list(ringmap_channels), block=block)
    return text


def band_config(night: dict, name: str, *, max_hour_angle: float = 20.0) -> str:
    """Config of the run that makes the RFI mask and the gains of the band."""
    return _HEAD + _TELESCOPE.format(channels="null") + _BAND.format(
        name=name, source=night["source"], max_hour_angle=max_hour_angle)


def ringmap_config(name: str, channels: list[int]) -> str:
    """Config of the ring map run; *channels* are the ring map's in the band."""
    channels = list(channels)
    return (_HEAD + _TELESCOPE.format(channels=channels)
            + _RINGMAP.format(name=name, channels=channels))
