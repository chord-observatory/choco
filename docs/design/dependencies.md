# Dependency policy

Design rationale moved out of CLAUDE.md (2026-09).

Dependencies are deliberately minimal: core = flask (plus jinja2, declared
explicitly because `state.py` imports it directly for config rendering),
gevent, pyyaml (requests until 2026-12, below); the scientific stack (astropy,
numpy, h5py, hdf5plugin, matplotlib) lives in the `[jobs]` extra because
nothing in the web process imports it — the timer jobs do, and so does
`choco.h5read`, which the FPGA page's gain card runs as a *subprocess*
precisely so that stays true (`choco.sh` installs `.[jobs]`, dev venvs
`.[dev,jobs]`).  The self-signed TLS fallback shells out to the `openssl` CLI
instead of depending on `cryptography`.  Production installs are **pinned and
hash-locked**: `requirements.lock` (regenerate with `./choco.sh lock`, review
the diff, commit) is what `choco.sh install` feeds pip under `--require-
hashes` — each pin carries the sha256 of every artifact PyPI serves for that
version (fetched from PyPI's JSON API by `cmd_lock` itself, no pip-tools
dependency), so a substituted or tampered file is refused even at the right
version; choco itself installs `--no-deps` on top, and the dev venv installs
the same lock first for parity.  `pip` itself is in the lock (it is the tool
doing the hash verification), and every venv is created with `--upgrade-deps`
so the OS-seeded pip is replaced immediately.  `./choco.sh audit` checks every
pin against the latest PyPI release and the OSV vulnerability database (read-
only, stdlib-only, exits 1 on a known advisory — cron-able); the vendored
browser assets in `choco/static/` are outside the lock and are audited by hand
against OSV's npm ecosystem.  Before adding a dependency, check the feature
isn't a few lines of stdlib or an existing dep away.  **ldap3 was dropped
2026-10-08** (with pyasn1, its only dependency; the lock went from 37
pins to 35): its last stable release was 2.9.1 in 2021, only release
candidates since, and it calls pyasn1's ``tagMap``/``typeMap``, deprecated
and warned about on every test run, so the pyasn1 release that removes
them would have broken login on a routine lock bump.  choco used one
simple bind of it, then ``choco/ldapbind.py`` -- itself removed
2026-10 with choco's own login (auth.md).  **Flask-Login
was dropped 2026-10-16** (one pin; the lock is at 34): kept on the ldap3
review as pure Python with a small API, but its last release is 2023-10,
and choco used only ``login_user`` / ``logout_user`` / ``current_user`` /
``login_required`` and the unauthorized reply -- ~40 lines in
``choco/auth.py`` on Flask's signed session and ``werkzeug.local.LocalProxy``,
the session key ``_user_id`` unchanged.  Reviewed then and kept: requests
(urllib3 is where most advisories land, but the vendored
``jobs/eop/eop_utils.py`` imports requests, so the five pins stay for the
EOP job whatever the web process uses).  Dropped 2026-12 all the same:
``choco/http.py`` is ``urllib`` (the requests choco makes are GETs and
JSON POSTs to five services; the helper is about 100 lines, tested
against a local server in ``tests/test_http.py``, and the suites register
replies with ``tests/fakehttp.py`` in place of the ``responses`` package),
and the EOP job reads frame0 through ``jobclient.get_json``.  The cost is
a local patch of the vendored file, to carry across an update from
upstream: its two ``import requests`` lines sit inside the two functions
that send (``make_rest_get_request``, ``make_rest_post_request``), so the
module loads without the package.  That took requests, urllib3, certifi,
charset-normalizer and idna out of the lock.  What changed in behaviour:
TLS is checked against the system's CA store, not certifi's bundle (only
the GitHub pull makes a verified request), and a reply with no charset
reads as UTF-8, not ISO-8859-1.  Audited 2026-09: the
lock's 37 pins (35 since ldap3 went) were 20 for the web process (six declared, the rest their
closure), 16 for the jobs extra, plus pip; nothing declared is unused (a
never-imported `pytest-mock` was dropped from `[dev]` then).  The one fat
entry is ``hdf5plugin`` — 181 MB installed, eleven native HDF5 filters all
mapped into the process on import, of which kotekan's files (``subset/`` and
``full/`` alike) use exactly one, bitshuffle (id 32008) — and it stays because
both alternatives were measured against a live file on the choco host and
failed: the PyPI ``bitshuffle`` wheel dies with SIGILL there (the host is a
QEMU virtual CPU with SSE4.2 and no AVX; hdf5plugin's build dispatches on CPU
features, that wheel does not), and Ubuntu's ``bitshuffle`` package ships a
plugin linked against ``libhdf5_serial.so.103``, which would load a second
HDF5 library into a process already running the 2.0 that the h5py wheel
bundles.  Building hdf5plugin from sdist with ``HDF5PLUGIN_STRIP`` would trim
it to the one filter at the cost of a compiler on the install host; not done.

**The venv is the lock (2026-10-18).**  Audited again: every pin clean
on OSV, pillow one major behind (13.0.0, two days old, matplotlib's
alone; left).  But the production venv held 18 packages the lock no
longer named — ldap3, Flask-Login, Flask-SocketIO and their closures,
WTForms, watchdog, cryptography — because ``pip install -r`` adds and
never removes, and ``audit`` read only the lock.  Nothing imported them,
but three carried advisories (cryptography 46.0.6 five, python-engineio
and python-socketio denial-of-service), which is what an unused package
in a venv eventually looks like.  Install now uninstalls whatever the
lock does not name (choco, pip, setuptools and wheel excepted) and
``audit`` lists such leftovers with their advisories, exiting non-zero
on one, so the gap shows up before the next install rather than never.

**Vendored files (2026-12-17).**  What choco carries a copy of, where it
came from, and how to tell the copy is the one named: ``sha256sum`` the
file.  An update replaces the file whole and this row.

| File | From | Version | sha256 |
|---|---|---|---|
| ``choco/static/htmx.min.js`` | htmx (bigskysoftware/htmx) | 2.0.4 | ``e209dda5c8235479f3166defc7750e1dbcd5a5c1808b7792fc2e6733768fb447`` |
| ``choco/static/idiomorph-ext.min.js`` | idiomorph (bigskysoftware/idiomorph), the htmx extension build | not recorded: the file carries no version; vendored 2026-07-16 | ``a6437e55b1b6a07bc421f0d230266a39399b6826c6ed19e0ed9c63b707444a5f`` |
| ``choco/static/pico.min.css`` | Pico CSS (picocss/pico) | 2.1.1 | ``fbc9a63fc9fc9f72d12fd7fc9806e11fa9f77ae4f9cad146b27003a1119ba3db`` |
| ``choco/static/fonts/*.woff2`` | IBM Plex Sans and Mono, latin subset (``OFL.txt`` beside them) | not recorded; vendored 2026-10-04 | |
| ``jobs/eop/eop_utils.py`` | kotekan ``tools/earth_orientation/eop_utils.py`` | as of kotekan 8baa9e46f (2026-03-30); upstream reformatted it on 2026-11-15 (a612b8490), nothing else | local patch: the two ``import requests`` lines (above) |

Sortable 1.15.2 was vendored until 2026-12-17: the node editor's arrows
replaced its one use.

