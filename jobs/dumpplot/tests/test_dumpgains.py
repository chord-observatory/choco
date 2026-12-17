"""The dumpgains job: which gain set goes into which dump directory."""

import numpy as np
import pytest

import dumpgains
from choco.beamdump import HDR
from choco.observatory import SAMPLE_S

T0 = 1796662132.0           # 2026-12-07 16:48:52 UTC


@pytest.fixture
def setup(tmp_path):
    cfg = {key: str(tmp_path / key) for key in dumpgains.DEFAULTS}
    for root in cfg:
        (tmp_path / root).mkdir()
    for stamp, content in (("20261030T153323", "old"), ("20261207T164800", "new"),
                           ("20261207T164900", "later"), ("20261207T164830", None)):
        d = tmp_path / "gain_root" / f"{stamp}Z_chord_pathfinder_digitalgain"
        d.mkdir()
        if content:
            (d / dumpgains.GAIN_NAME).write_text(content)

    def dump(event_id=7, start=T0, root="beam_root"):
        d = tmp_path / root / f"baseband_raw_{event_id}"
        d.mkdir()
        h = np.zeros(1, HDR)
        h["event_id"], h["time0_fpga"], h["time0_ctime"] = event_id, 1000, start - 10
        h["event_start_fpga"] = 1000 + round(10 / SAMPLE_S)
        (d / f"baseband_{event_id}_2000.data").write_bytes(h.tobytes() + bytes(100))
        return d
    return cfg, dump


def test_the_newest_set_before_the_dump(setup, tmp_path):
    cfg, dump = setup
    (tmp_path / "dump_root").mkdir()
    new, old, raw = dump(), dump(event_id=8, start=T0 - 86400), dump(9, root="dump_root")
    assert dumpgains.run(cfg, dry_run=True) == 0
    assert not (new / "digital_gains.h5").exists()
    assert dumpgains.run(cfg) == 0
    assert (new / "digital_gains.h5").read_text() == "new"
    assert (old / "digital_gains.h5").read_text() == "old"
    assert not (raw / "digital_gains.h5").exists()         # dumpfile puts them in its file
    assert sorted(p.name for p in new.iterdir()) == ["baseband_7_2000.data", "digital_gains.h5"]


def test_a_copy_is_never_replaced(setup):
    cfg, dump = setup
    d = dump()
    (d / "digital_gains.h5").write_text("kept")
    assert dumpgains.run(cfg) == 0
    assert (d / "digital_gains.h5").read_text() == "kept"


def test_a_dump_with_no_frame_yet_waits(setup):
    cfg, dump = setup
    d = dump()
    (d / "baseband_7_2000.data").write_bytes(bytes(500))
    assert dumpgains.run(cfg) == 0
    assert not (d / "digital_gains.h5").exists()


def test_one_bad_dump_does_not_stop_the_others(setup):
    cfg, dump = setup
    early, d = dump(event_id=1, start=T0 - 10 ** 8), dump()
    assert dumpgains.run(cfg) == 2
    assert not (early / "digital_gains.h5").exists() and (d / "digital_gains.h5").exists()
