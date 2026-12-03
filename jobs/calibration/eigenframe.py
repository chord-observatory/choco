"""kotekan's real-time eigenpairs in the pipeline's frame.

kotekan's EigenN2Iter decomposes each sample of the visibilities as
correlated, with the F-engine's digital gains in them, and the N² files keep
the top eigenpairs.  The pipeline divides the digital gains out of the
visibilities before anything else.  With ``g`` the digital gains and
``sum(l v v^H)`` the stored pairs, the same low-rank matrix in the pipeline's
frame is ``sum(l (v / g) (v / g)^H)``.  The vectors ``v / g`` are not
orthonormal, and chord_pipeline's EigenCalibration takes them as such, so the
low-rank matrix is decomposed again; that is an eigenproblem of the size of
the number of pairs.

The arithmetic of one frequency channel, numpy only: the caput task that
uses it is pipeline_tasks.EigenFromFile.
"""

from __future__ import annotations

import numpy as np


def _invert(x):
    """1 / x, and 0 where x is 0."""
    x = np.asarray(x)
    return np.where(x != 0, 1.0, 0.0) / np.where(x != 0, x, 1.0)


def to_pipeline_frame(evec, evalue, gain, use):
    """The stored eigenpairs of one channel with the digital gains divided out.

    *evec* is [ev, input, time], *evalue* [ev, time], *gain* [input] (the
    digital gains the loader divided out of the visibilities); *use*
    [input, time] says which inputs take part.  Returns the eigenvectors
    [ev, input, time] and eigenvalues [ev, time] of the low-rank matrix in
    the pipeline's frame, largest first, and its factor ``U`` [time, input,
    ev], with ``U U^H`` the matrix.
    """
    # Columns of U: the vectors times the root of their eigenvalues
    U = np.moveaxis(np.asarray(evec, dtype=np.complex128), -1, 0).swapaxes(1, 2)
    U = U * np.sqrt(np.clip(evalue, 0.0, None)).T[:, np.newaxis, :]
    U = U * (_invert(gain)[:, np.newaxis] * use).T[:, :, np.newaxis]
    lam, W = np.linalg.eigh(np.matmul(U.conj().swapaxes(1, 2), U))
    lam, W = np.clip(lam[:, ::-1], 0.0, None), W[:, :, ::-1]
    vec = np.matmul(U, W) * _invert(np.sqrt(lam))[:, np.newaxis, :]
    return np.moveaxis(vec, 0, -1).swapaxes(0, 1), lam.T, U


def residual_erms(vis, U, use, input_a, input_b, unmasked):
    """The standard deviation of the eigenvalues that are not in ``U U^H``.

    *vis* is [prod, time], the upper triangle with products (*input_a*,
    *input_b*); *unmasked* [prod] marks the products the decomposition did not
    mask and fill.  The filled matrix less ``U U^H`` is zero on the masked
    products and the residual on the others, and the eigenvalues of a
    Hermitian matrix have its trace as their sum and its squared Frobenius
    norm as their sum of squares.  Returns [time].
    """
    nuse = use.sum(axis=0)
    sumsq = np.zeros(U.shape[0])
    trace = np.zeros(U.shape[0])
    is_auto = input_a == input_b
    for sel, twice in ((np.flatnonzero(unmasked & ~is_auto), 2.0),
                       (np.flatnonzero(unmasked & is_auto), 1.0)):
        ia, ib = input_a[sel], input_b[sel]
        model = np.einsum("tpe,tpe->pt", U[:, ia, :], U[:, ib, :].conj())
        res = (vis[sel] - model) * (use[ia] & use[ib])
        sumsq += twice * np.sum(np.abs(res) ** 2, axis=0)
        if twice == 1.0:
            trace = np.sum(res.real, axis=0)
    mean = trace * _invert(nuse)
    return np.sqrt(np.clip(sumsq * _invert(nuse) - mean**2, 0.0, None))
