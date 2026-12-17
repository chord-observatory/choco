"""The dumpclean job: which raw dumps are deleted."""

import json
import os
import time

import pytest

import dumpclean
import dumpfile


@pytest.fixture
def site(tmp_path, monkeypatch):
    cfg = dumpfile.load_config(None) | {
        "dump_root": str(tmp_path / "raw"), "out_root": str(tmp_path / "out"),
        "dumpfile_state": str(tmp_path / "files.json"),
        "dumpplot_state": str(tmp_path / "plots.json")}
    raw = tmp_path / "raw" / "baseband_raw_7"
    raw.mkdir(parents=True)
    (raw / "baseband_7_2000.data").write_bytes(b"x")
    out = tmp_path / "out" / "baseband_7.h5"
    out.parent.mkdir()
    out.write_bytes(b"12345")
    os.utime(out, (1000.7, 1000.7))

    class S:
        pass
    s = S()
    s.cfg, s.raw, s.out, s.asked = cfg, raw, out, 0
    s.files = {"7": {"status": "assembled", "bytes": 5, "assembled": time.time() + 60}}
    s.plots = {"7": {"status": "plotted"}}
    s.fir = {"baseband_7.h5": (5, 1000)}

    def held(cfg):
        s.asked += 1
        return s.fir
    monkeypatch.setattr(dumpclean, "on_fir", held)

    def run(**kw):
        (tmp_path / "files.json").write_text(json.dumps({"events": s.files}))
        (tmp_path / "plots.json").write_text(json.dumps({"events": s.plots}))
        return dumpclean.run(cfg, **kw)
    s.run = run
    return s


def test_a_dump_that_fir_holds_goes(site):
    other = site.raw.parent / "notes"
    other.mkdir()
    assert site.run(dry_run=True) == ["baseband_raw_7"] and site.raw.exists()
    assert site.run() == ["baseband_raw_7"]
    assert not site.raw.exists() and site.out.exists() and other.exists()
    assert site.run() == [] and site.asked == 2             # nothing to ask about


@pytest.mark.parametrize("change", [
    lambda s: s.files.clear(),
    lambda s: s.files["7"].update(status="assembling"),
    lambda s: s.files["7"].update(bytes=6),
    lambda s: s.out.unlink(),
    lambda s: s.plots["7"].update(status="failed"),
    lambda s: s.plots["7"].update(version=0),
    lambda s: s.files["7"].update(assembled=time.time() - 60, write_s=1, verify_s=1),
    lambda s: s.files["7"].pop("assembled"),
    lambda s: s.fir.clear(),
    lambda s: s.fir.update({"baseband_7.h5": (4, 1000)}),
    lambda s: s.fir.update({"baseband_7.h5": (5, 999)}),
])
def test_any_doubt_keeps_it(site, change):
    change(site)
    assert site.run() == [] and (site.raw / "baseband_7_2000.data").exists()


def test_fir_unreachable_deletes_nothing(site, monkeypatch, tmp_path):
    monkeypatch.undo()
    cfg = site.cfg | {"archive_host": "127.0.0.1", "archive_port": 1}
    (tmp_path / "files.json").write_text(json.dumps({"events": site.files}))
    (tmp_path / "plots.json").write_text(json.dumps({"events": site.plots}))
    with pytest.raises(dumpclean.Degraded):
        dumpclean.run(cfg)
    assert site.raw.exists()
