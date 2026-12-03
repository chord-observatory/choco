"""kotekan's stored eigenpairs in the pipeline's frame: the arithmetic of
eigenframe.py against matrices made here."""

import numpy as np

import eigenframe


def night(seed=1, ninput=12, ntime=3):
    """Visibility matrices of rank 2 plus noise in the pipeline's frame
    [time, input, input], digital gains [input], and the top two eigenpairs of
    the matrices with the gains in them, as the files keep them."""
    rng = np.random.default_rng(seed)

    def cplx(*shape):
        return rng.normal(size=shape) + 1j * rng.normal(size=shape)

    signal = cplx(ntime, ninput, 2)
    noise = cplx(ntime, ninput, ninput)
    matrix = signal @ signal.conj().swapaxes(1, 2) + 0.05 * (noise + noise.conj().swapaxes(1, 2))
    gain = rng.uniform(0.5, 2.0, ninput) * np.exp(2j * np.pi * rng.uniform(size=ninput))
    with_gains = matrix * gain[:, np.newaxis] * gain.conj()[np.newaxis, :]
    evalue, evec = np.linalg.eigh(with_gains)
    # [ev, input, time] and [ev, time], largest first
    return matrix, gain, evec[:, :, :-3:-1].transpose(2, 1, 0), evalue[:, :-3:-1].T


def test_to_pipeline_frame():
    matrix, gain, evec, evalue = night()
    ninput, ntime = gain.size, evalue.shape[1]
    use = np.ones((ninput, ntime), dtype=bool)
    use[3] = False                      # an input the pipeline leaves out
    use[5, 1] = False

    vec, lam, U = eigenframe.to_pipeline_frame(evec, evalue, gain, use)
    assert vec.shape == evec.shape and lam.shape == evalue.shape and U.shape == (ntime, ninput, 2)
    for tt in range(ntime):
        # The stored low-rank matrix with the gains divided out, on the inputs in use
        stored = (evec[:, :, tt].T * evalue[:, tt]) @ evec[:, :, tt].conj()
        expect = stored / gain[:, np.newaxis] / gain.conj()[np.newaxis, :]
        expect = expect * np.outer(use[:, tt], use[:, tt])
        assert np.allclose(U[tt] @ U[tt].conj().T, expect)
        v = vec[:, :, tt].T
        assert np.allclose((v * lam[:, tt]) @ v.conj().T, expect)
        assert np.allclose(v.conj().T @ v, np.eye(2))          # orthonormal, as eigh's
        assert lam[0, tt] >= lam[1, tt] > 0
        assert not vec[:, ~use[:, tt], tt].any()
    # The signal is of rank 2 and the gains are a change of basis: the pairs
    # are close to those of the matrix itself
    top = np.linalg.eigvalsh(matrix[0] * np.outer(use[:, 0], use[:, 0]))[:-3:-1]
    assert np.allclose(lam[:, 0], top, rtol=0.05)

    # A sample without a decomposition gives zeros, not NaN
    evalue[:, 2] = 0.0
    vec, lam, _ = eigenframe.to_pipeline_frame(evec, evalue, gain, use)
    assert not vec[:, :, 2].any() and not lam[:, 2].any() and np.isfinite(vec).all()


def test_residual_erms_is_the_spread_of_the_other_eigenvalues():
    matrix, gain, evec, evalue = night(seed=2)
    ninput, ntime = gain.size, evalue.shape[1]
    use = np.ones((ninput, ntime), dtype=bool)
    use[7] = False
    input_a, input_b = np.triu_indices(ninput)
    vis = matrix[:, input_a, input_b].T                 # [prod, time]
    # The decomposition masked the autocorrelations and a few short baselines
    unmasked = (input_a != input_b) & (input_b - input_a != 2)
    unmasked[0] = True                                  # and kept one autocorrelation

    _, _, U = eigenframe.to_pipeline_frame(evec, evalue, gain, use)
    erms = eigenframe.residual_erms(vis, U, use, input_a, input_b, unmasked)
    for tt in range(ntime):
        residual = np.zeros((ninput, ninput), dtype=complex)
        keep = unmasked & use[input_a, tt] & use[input_b, tt]
        model = U[tt] @ U[tt].conj().T
        residual[input_a[keep], input_b[keep]] = (vis[:, tt] - model[input_a, input_b])[keep]
        residual = residual + np.triu(residual, 1).conj().T
        others = np.linalg.eigvalsh(residual[np.ix_(use[:, tt], use[:, tt])])
        assert np.isclose(erms[tt], np.std(others))
    assert erms.min() > 0
