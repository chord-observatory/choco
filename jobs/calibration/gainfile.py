"""The gains of a night in kotekan's frame: the file the nightly run writes
and the relay sends.

kotekan's visibilities carry the F-engine's digital gains; the pipeline's
gains are for visibilities with those divided out.  The file holds
``pipeline gain / normalised digital gain``, for every channel and element of
the N² files, in the files' order.  It has the measured gain where the night
solved one and the pipeline's interpolated gain in the band's other channels
(``fill``), so a beam formed with it has the whole band.  An input without a
solution, and a channel outside the band, has gain 0 and weight 0: no gain,
a mask.  A weight is the inverse variance of the gain it is stored with; that
of a filled gain is capped (``fill``), so it does not tell a filled gain from
a measured one.  ``good_frac`` is the measured fraction of the band, ``filled_frac``
the fraction with a gain.

The gains hold until the F-engine is started again (a start moves the
delays) and for one set of digital gains; the file names the acquisition
and the transit, from which the relay finds the F-engine's start, and the
digital gains.

numpy and h5py only: this module runs in the pipeline's venv and in choco's.
"""

from __future__ import annotations

import h5py
import numpy as np

#: The night's gains in kotekan's frame, in its product directory.
NAME = "gain_kotekan_{name}.h5"


def digital_gain_key(fh: h5py.File) -> str:
    """Which set of digital gains an N² file was taken with ("" if it
    records none): the gain archive, the update and its time."""
    if "digital_gains" not in fh:
        return ""
    dg = fh["digital_gains"]
    upd = int(dg.attrs.get("selected_update_idx", 0))

    def text(value):
        return value.decode() if isinstance(value, bytes) else str(value)

    return "|".join((text(dg.attrs.get("acquisition_name", "")), text(dg["update_id"][upd]),
                     repr(float(dg["index_map/update_time"][upd]))))


def fill(gain, weight, interp_gain, interp_weight):
    """The gains the relay sends: the measured gain where there is one, the
    pipeline's interpolated gain elsewhere.  Returns the gains and their
    weights, (band channel, input).

    A filled gain takes the interpolation's weight, but no more than the
    median measured weight: it is not better known than a measured gain
    (the interpolation's weights reach 1000 times that).
    """
    gain = np.asarray(gain, dtype=np.complex128)
    weight = np.asarray(weight, dtype=np.float64)
    interp_gain = np.asarray(interp_gain, dtype=np.complex128)
    interp_weight = np.asarray(interp_weight, dtype=np.float64)
    measured = (weight > 0) & np.isfinite(gain) & (gain != 0)
    cap = float(np.median(weight[measured])) if measured.any() else 0.0
    return (np.where(measured, gain, interp_gain),
            np.where(measured, weight, np.minimum(interp_weight, cap)))


def to_kotekan_frame(gain, weight, digital_gain, band, num_freq, input_list, num_elements):
    """Gains and weights on the files' axes from the pipeline's.

    *gain* and *weight* are (band channel, input), and a pair is kept where
    its weight is above 0 and its gain is finite and not 0; *digital_gain* is the
    normalised set the loader divided out, or None; *band* is the file
    channel of each band channel; *input_list* is the file element of each
    input.  Everything else is 0.  A weight is an inverse variance, so that
    of ``gain / digital_gain`` is ``weight * |digital_gain|**2``.
    """
    gain = np.asarray(gain, dtype=np.complex128)
    weight = np.asarray(weight, dtype=np.float64)
    divisor = (np.ones_like(gain) if digital_gain is None
               else np.asarray(digital_gain, dtype=np.complex128))
    good = (weight > 0) & np.isfinite(gain) & (gain != 0) & np.isfinite(divisor) & (divisor != 0)
    solved = np.zeros_like(gain)
    solved[good] = gain[good] / divisor[good]

    out_gain = np.zeros((num_freq, num_elements), dtype=np.complex64)
    out_weight = np.zeros((num_freq, num_elements), dtype=np.float32)
    rows = np.asarray(band)[:, np.newaxis]
    cols = np.asarray(input_list)[np.newaxis, :]
    out_gain[rows, cols] = solved
    out_weight[rows, cols] = np.where(good, weight * np.abs(divisor) ** 2, 0.0)
    return out_gain, out_weight


def write(path, *, gain, weight, freq, labels, attrs: dict) -> None:
    """Write the file.  *freq* is the files' ``index_map/freq`` (centre and
    width, MHz); *attrs* must name ``name``, ``acquisition``,
    ``transit_time``, ``source``, ``digital_gain_key`` and ``good_frac`` (the
    solved fraction of the calibrated band)."""
    with h5py.File(path, "w") as fh:
        for key, value in attrs.items():
            fh.attrs[key] = value
        fh.create_dataset("gain", data=gain)
        fh.create_dataset("weight", data=weight)
        fh.create_dataset("index_map/freq", data=freq)
        fh.create_dataset("index_map/input", data=np.array(labels, dtype="S64"))


def read(path) -> dict:
    """The file as a dict: its datasets (``freq`` for ``index_map/freq``,
    ``labels`` as str) and attributes."""
    with h5py.File(path, "r") as fh:
        out = {key: (value.decode() if isinstance(value, bytes) else value)
               for key, value in fh.attrs.items()}
        out["gain"] = fh["gain"][:]
        out["weight"] = fh["weight"][:]
        out["freq"] = fh["index_map/freq"][:]
        out["labels"] = [label.decode() for label in fh["index_map/input"][:]]
    return out
