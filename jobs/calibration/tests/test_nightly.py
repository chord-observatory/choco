"""The nightly driver's own logic: which night, the blocks, the publish, the
gains in kotekan's frame.  The pipeline's tasks are not run here (they need
the pipeline's venv); pipeline_tasks.py is checked against a run of the
unchanged pipeline on the calibration host."""

import datetime
import json
import sys
import types

import numpy as np
import pytest
import yaml

import gainfile
import nightly
import stage_configs

UTC = datetime.timezone.utc
ACQ = "acq_20261201_185850_379246440"


def test_to_kotekan_frame():
    gain = np.array([[2 + 0j, 4j, 6], [8, 10, 12]])
    weight = np.array([[1.0, 2.0, 0.0], [1.0, 1.0, 1.0]])
    digital = np.array([[2.0, 2j, 1.0], [0.0, 5.0, np.nan]])
    k_gain, k_weight = gainfile.to_kotekan_frame(
        gain, weight, digital, band=[3, 4], num_freq=6, input_list=[2, 0, 1], num_elements=4)
    assert k_gain.shape == (6, 4) and k_gain.dtype == np.complex64
    # file element = input_list[input]; gain / digital gain
    assert np.allclose(k_gain[3], [2, 0, 1, 0])        # the third input has weight 0
    assert np.allclose(k_gain[4], [2, 0, 0, 0])        # digital gain 0 and NaN: no gain
    # the weight of gain / digital gain: weight * |digital gain|^2
    assert np.array_equal(k_weight[3], [8, 0, 4, 0]) and np.array_equal(k_weight[4], [25, 0, 0, 0])
    # outside the band, and the element no input maps to: 0
    assert not k_gain[[0, 1, 2, 5]].any() and not k_weight[:, 3].any()
    assert np.isfinite(k_gain).all()

    plain, plain_weight = gainfile.to_kotekan_frame(gain, weight, None, [0, 1], 2, [0, 1, 2], 3)
    assert np.allclose(plain, [[2, 4j, 0], [8, 10, 12]])
    assert np.array_equal(plain_weight, weight)


def test_fill_keeps_measured_gains_and_caps_the_weight_of_the_rest():
    gain = np.array([[2 + 1j, 0, np.nan], [3, 5, 7]])
    weight = np.array([[1.0, 0.0, 2.0], [3.0, 0.0, 5.0]])
    interp = np.array([[9, 4j, 6], [9, 8, 9]], dtype=complex)
    interp_weight = np.array([[9.0, 0.5, 1000.0], [9.0, 0.0, 9.0]])
    filled, filled_weight = gainfile.fill(gain, weight, interp, interp_weight)
    # measured: (0,0), (1,0), (1,2); the median measured weight is 3
    assert np.allclose(filled, [[2 + 1j, 4j, 6], [3, 8, 7]])
    assert np.array_equal(filled_weight, [[1.0, 0.5, 3.0], [3.0, 0.0, 5.0]])
    # a filled pair without an interpolated weight gets no gain in kotekan's frame
    k_gain, k_weight = gainfile.to_kotekan_frame(filled, filled_weight, None, [0, 1], 2,
                                                 [0, 1, 2], 3)
    assert np.allclose(k_gain, [[2 + 1j, 4j, 6], [3, 0, 7]]) and k_weight[1, 1] == 0

    nothing, no_weight = gainfile.fill(np.zeros((1, 2)), np.zeros((1, 2)), interp[:1, :2],
                                       interp_weight[:1, :2])
    assert not no_weight.any()


def test_stage_configs_are_caput_configs():
    night = {"acquisition": ACQ, "night": "2026-12-02", "source": "TAU_A",
             "source_window": 3.55, "data_root": "/data"}
    block = yaml.safe_load(stage_configs.block_config(night, 3, 192, 256, [5, 60]))
    tasks = {t["type"].rsplit(".", 1)[-1]: t for t in block["pipeline"]["tasks"]}
    assert tasks["QueryAcquisitions"]["params"]["night"] == "2026-12-02"
    assert tasks["LoadCorrDataFiles"]["params"]["channel_range"] == [192, 256]
    assert tasks["LoadCorrDataFiles"]["params"]["exclude_datasets"] == ["eval", "evec", "erms"]
    assert tasks["QueryInputs"]["params"]["save"] is False
    assert tasks["QueryInputs"]["params"]["use_feedmask"] is False
    # chord_pipeline's own task leaves no file when a power is negative
    assert tasks["SystemSensitivity"]["type"] == "pipeline_tasks.SystemSensitivity"
    assert tasks["SystemSensitivity"]["params"]["output_name"] == "sens_0003.h5"
    assert tasks["PerformEigenDecomp"]["params"]["output_name"] == "eigen_0003.h5"
    assert tasks["SelectFreq"]["params"] == {"channel_index": [5, 60], "save": True,
                                             "output_name": "rm_0003.h5"}
    # With the files' decomposition: the same block, eval, evec and erms loaded
    block = yaml.safe_load(stage_configs.block_config(night, 3, 192, 256, [], file_min_baseline=15))
    tasks = {t["type"].rsplit(".", 1)[-1]: t for t in block["pipeline"]["tasks"]}
    assert tasks["LoadCorrDataFiles"]["params"]["exclude_datasets"] == []
    assert "PerformEigenDecomp" not in tasks
    assert tasks["EigenFromFile"]["params"] == {"min_baseline": 15.0, "save": True,
                                                "output_name": "eigen_0003.h5"}

    first = yaml.safe_load(stage_configs.block_config(night, 0, 0, 64, []))
    types_ = [t["type"].rsplit(".", 1)[-1] for t in first["pipeline"]["tasks"]]
    assert "SelectFreq" not in types_
    assert first["pipeline"]["tasks"][3]["params"]["save"] is True      # the input map

    band = yaml.safe_load(stage_configs.band_config(night, "n"))
    assert band["pipeline"]["tasks"][2]["params"] == {"headers": "header_*.pkl", "channels": None}
    assert band["pipeline"]["tasks"][-1]["params"]["output_name"] == "gain_interp_n.h5"
    tasks = {t["type"].rsplit(".", 1)[-1]: t.get("params") for t in band["pipeline"]["tasks"]}
    assert tasks["EigenCalibration"]["phase_ref"] == [64, 0]
    assert tasks["EigenCalibration"]["dyn_rng_threshold"] == 3.0
    assert tasks["FlagAmplitude"]["threshold_good_freq"] == 0.7
    ring = yaml.safe_load(stage_configs.ringmap_config("n", [1, 135]))
    assert ring["pipeline"]["tasks"][2]["params"]["channels"] == [1, 135]
    assert ring["pipeline"]["tasks"][-1]["params"]["output_name"] == "ringmap_n.h5"


def test_low_band_configs():
    night = {"acquisition": ACQ, "night": "2026-12-02", "source": "TAU_A",
             "source_window": 3.55, "data_root": "/data"}
    labels = [f"{row}0{col}{pol}" for pol in "XY" for row in "AGH" for col in (1, 2)]
    good = [label != "G01X" for label in labels]
    low = stage_configs.low_band(labels, good)
    # Rows G and H less the bad input; the first good input of Y and of X
    assert low["bad_inputs"] == ["A01X", "A02X", "G01X", "A01Y", "A02Y"]
    assert low["phase_ref"].startswith("[8, 3] ") and low["phase_ref"].endswith("# G01Y, G02X")
    assert low["threshold_good_freq"] == pytest.approx(0.70 * 7 / 12, abs=1e-4)

    block = yaml.safe_load(stage_configs.block_config(night, 1, 64, 128, [], low=low))
    tasks = {t["type"].rsplit(".", 1)[-1]: t.get("params") for t in block["pipeline"]["tasks"]}
    assert tasks["LoadCorrDataFiles"]["freq_range"] == list(stage_configs.LOW_FREQ_RANGE)
    assert tasks["LoadCorrDataFiles"]["channel_range"] == [64, 128]
    assert tasks["TelescopeFromData"] == {"telescope_config": {"bad_inputs": low["bad_inputs"]}}
    assert "PerformEigenDecomp" in tasks

    band = yaml.safe_load(stage_configs.band_config(night, "n", low=low))
    tasks = {t["type"].rsplit(".", 1)[-1]: t.get("params") for t in band["pipeline"]["tasks"]}
    assert tasks["TelescopeFromHeaders"]["telescope_config"] == {"bad_inputs": low["bad_inputs"]}
    assert tasks["EigenCalibration"]["phase_ref"] == [8, 3]
    assert tasks["EigenCalibration"]["dyn_rng_threshold"] == 2.0
    assert tasks["FlagAmplitude"]["threshold_good_freq"] == low["threshold_good_freq"]

    # The two bands share no channel of the files
    assert stage_configs.LOW_FREQ_RANGE[1] < stage_configs.FREQ_RANGE[0]
    with pytest.raises(ValueError, match="no good input"):
        stage_configs.low_band(labels, [not label.endswith("Y") for label in labels])


def test_load_config(tmp_path):
    path = tmp_path / "c.yaml"
    path.write_text("source: CYG_A\nnightly:\n  workers: 2\nrelay:\n  min_good_frac: 0.3\n")
    cfg = nightly.load_config(path)
    assert cfg["source"] == "CYG_A" and cfg["nightly"]["workers"] == 2
    assert cfg["nightly"]["low_band"] is True
    assert cfg["nightly"]["block_channels"] == 64 and cfg["source_window"] == 3.55
    path.write_text("nightly:\n  worker: 2\n")
    with pytest.raises(ValueError, match="nightly: unknown key"):
        nightly.load_config(path)
    assert cfg["nightly"]["decomposition"] == "file"
    path.write_text("nightly:\n  decomposition: kotekan\n")
    with pytest.raises(ValueError, match="nightly.decomposition"):
        nightly.load_config(path)


def n2_file(path, masks=(15.0, 15.0), pairs=2, gains_at=100.0, decomposition=True):
    """An N² file as far as file_decomposition reads it: one sender's config
    for each of *masks* (None: an EigenN2Iter without the key)."""
    import h5py

    with h5py.File(path, "w") as fh:
        if decomposition:
            fh["eval"] = np.zeros((4, pairs, 3), dtype=np.float32)
            fh["evec"] = np.zeros((4, pairs, 6, 3), dtype=np.complex64)
            fh["erms"] = np.zeros((4, 3), dtype=np.float32)
        senders = []
        for mask in masks:
            stage = {"kotekan_stage": "EigenN2Iter", "num_ev": 2}
            if mask is not None:
                stage["min_baseline_m"] = mask
            senders.append(json.dumps({"n2": {"eigencalc": stage, "other": {"kotekan_stage": "x"}}}))
        fh.create_dataset("config_json", data=senders + [""], dtype=h5py.string_dtype())
        dg = fh.create_group("digital_gains")
        dg["update_id"] = [b"gains_a"]
        dg["index_map/update_time"] = [gains_at]
    return str(path)


def test_file_decomposition(tmp_path):
    first, last = n2_file(tmp_path / "a.h5"), n2_file(tmp_path / "b.h5")
    assert nightly.file_decomposition([first, last]) == (15.0, "")
    assert nightly.file_decomposition([n2_file(tmp_path / "c.h5", masks=(20, 20.0))]) == (20.0, "")

    def why_not(*files, **kwargs):
        mask, reason = nightly.file_decomposition(
            [n2_file(tmp_path / "x.h5", **kwargs), *files])
        assert mask is None
        return reason

    assert why_not(decomposition=False) == "the files have no decomposition"
    assert why_not(pairs=1) == "the files keep fewer than two eigenpairs"
    # A sender on a build without the mask, or with a shorter one
    assert why_not(masks=(15.0, None)) == "EigenN2Iter's min_baseline_m is [0.0, 15.0]"
    assert "under 10 m" in why_not(masks=(10.0,))
    assert "not in the files" in why_not(masks=())
    assert why_not(n2_file(tmp_path / "y.h5", gains_at=200.0)) == \
        "the digital gains change in the night"


def test_run_night_decomposes_as_configured(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    found = {"acquisition": ACQ, "transit": at("2026-12-02T09:00"), "files": ["f"],
             "before": 3.55, "after": 3.55}
    monkeypatch.setattr(nightly, "band_channels",
                        lambda path, freq_range=None: {"band": np.arange(128), "ring": [1, 100]})
    answer = {"file": (None, "the files have no decomposition")}
    monkeypatch.setattr(nightly, "file_decomposition", lambda files: answer["file"])
    ran = []

    def run_blocks(work, blocks, workers):
        ran.append(sorted(p.name for p in work.glob("block_*.done")))
        raise RuntimeError("stop here")

    monkeypatch.setattr(nightly, "run_blocks", run_blocks)
    work = tmp_path / "work" / "n"

    def eigen_task():
        with pytest.raises(RuntimeError, match="stop here"):
            nightly.run_night(cfg, found, "n")
        tasks = yaml.safe_load((work / "block_0001.yaml").read_text())["pipeline"]["tasks"]
        return [t for t in tasks if "Eigen" in t["type"]][0]

    assert eigen_task()["type"].endswith("PerformEigenDecomp")
    (work / "block_0000.done").touch()
    # `file` without a usable decomposition in the files is the same run
    cfg["nightly"]["decomposition"] = "file"
    assert eigen_task()["type"].endswith("PerformEigenDecomp")
    assert ran[-1] == ["block_0000.done"]
    # With one, the blocks of the earlier attempt are not kept
    answer["file"] = (15.0, "")
    task = eigen_task()
    assert task["type"].endswith("EigenFromFile") and task["params"]["min_baseline"] == 15.0
    assert ran[-1] == [] and (work / "decomposition").read_text() == "file"


@pytest.fixture
def query(monkeypatch):
    """A stand-in for chord_pipeline's data query: a transit at 09:00 UTC
    every day, held by ACQ with the window `hours` gives."""
    hours = {"before": 3.55, "after": 3.55}

    def source_transit(source, after):
        return after + 9 * 3600.0

    def find_transit(source, acquisition, night, window, data_root):
        if night == "2026-11-30":
            raise RuntimeError("No acquisition holds the transit")
        day0 = datetime.datetime.fromisoformat(night).replace(tzinfo=UTC).timestamp()
        return {"acquisition": ACQ, "transit": day0 + 9 * 3600.0, "files": ["f"], **hours}

    module = types.ModuleType("chord_pipeline.core.dataquery")
    module.source_transit, module.find_transit = source_transit, find_transit
    module.to_date = lambda night: datetime.date.fromisoformat(night)
    for name in ("chord_pipeline", "chord_pipeline.core"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(sys.modules, "chord_pipeline.core.dataquery", module)
    return hours


def at(text):
    return datetime.datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp()


def config(tmp_path):
    cfg = {**nightly.DEFAULTS, "product_dir": str(tmp_path / "products"),
           "nightly": {**nightly.DEFAULTS["nightly"], "work_dir": str(tmp_path / "work"),
                       "decomposition": "recompute"}}   # the nights' files are only names here
    return cfg


def test_pick_night(tmp_path, query):
    cfg = config(tmp_path)
    products = tmp_path / "products"
    # 12-03's window ends 12:33 UTC and settles at 13:03; before that the
    # newest complete night is 12-02
    found, name = nightly.pick_night(cfg, at("2026-12-03T12:50"))
    assert name == ACQ + "_20261202" and found["files"] == ["f"]
    found, name = nightly.pick_night(cfg, at("2026-12-03T13:10"))
    assert name == ACQ + "_20261203"

    # done nights are passed over, and the lookback ends
    for night in ("20261203", "20261202", "20261201"):
        (products / f"{ACQ}_{night}").mkdir(parents=True)
        (products / f"{ACQ}_{night}" / "night.json").write_text("{}")
    found, why = nightly.pick_night(cfg, at("2026-12-03T13:10"))
    assert found is None and why == f"{ACQ}_20261203 is done"
    # ... but a named night is looked at whatever its age; no acquisition, no night
    found, name = nightly.pick_night(cfg, at("2026-12-03T13:10"), only="2026-11-29")
    assert name == ACQ + "_20261129"
    found, why = nightly.pick_night(cfg, at("2026-12-03T13:10"), only="2026-11-30")
    assert found is None and why == "no complete night yet"


def test_pick_night_leaves_a_cut_window_and_a_failing_night(tmp_path, query):
    cfg = config(tmp_path)
    now = at("2026-12-03T13:10")
    work = tmp_path / "work" / f"{ACQ}_20261203"
    work.mkdir(parents=True)
    nightly.attempts_path(work).write_text("3")
    found, name = nightly.pick_night(cfg, now)
    assert name == ACQ + "_20261202"                    # 12-03 failed three times

    query["after"] = 0.4
    found, why = nightly.pick_night(cfg, now)
    assert found is None
    record = json.loads((tmp_path / "products" / f"{ACQ}_20261202" / "night.json").read_text())
    assert record["status"] == "skipped" and "0.40 h after" in record["reason"]


def test_clean_work_removes_only_nights_behind_the_lookback(tmp_path):
    cfg = config(tmp_path)
    work = tmp_path / "work"
    for name in (f"{ACQ}_20261130", f"{ACQ}_20261201", f"{ACQ}_20261129", "acq_x_notadate"):
        (work / name).mkdir(parents=True)
        (work / name / "eigen_0000.h5").write_text("x")
    (work / "lock").write_text("")
    # On 12-03 the timer still looks at 12-01, 12-02 and 12-03
    nightly.clean_work(cfg, at("2026-12-03T13:10"), keep=f"{ACQ}_20261129")
    assert sorted(p.name for p in work.iterdir()) == [
        f"{ACQ}_20261129", f"{ACQ}_20261201", "acq_x_notadate", "lock"]
    nightly.clean_work(cfg, at("2026-12-03T13:10"))
    assert not (work / f"{ACQ}_20261129").exists()


def test_a_night_run_late_does_not_replace_a_newer_one(tmp_path, query, monkeypatch):
    path = tmp_path / "c.yaml"
    path.write_text(yaml.safe_dump({
        "data_root": str(tmp_path), "product_dir": str(tmp_path / "products"),
        "nightly": {"work_dir": str(tmp_path / "work")}}))
    (tmp_path / "work").mkdir()

    def run_night(cfg, found, name):
        return {"name": name, "transit_time": found["transit"], "seconds": 1.0, "good_frac": 0.5}

    monkeypatch.setattr(nightly, "run_night", run_night)
    state = tmp_path / "products" / "state.json"
    assert nightly.main(["-c", str(path), "--night", "2026-12-02"]) == 0
    assert json.loads(state.read_text())["name"] == ACQ + "_20261202"
    assert nightly.main(["-c", str(path), "--night", "2026-12-01"]) == 0
    assert json.loads(state.read_text())["name"] == ACQ + "_20261202"
    run = json.loads((tmp_path / "products" / "run.json").read_text())
    assert run["status"] == "ok" and run["night"] == ACQ + "_20261201"


def fake_caput(monkeypatch, fail=(), drop=(), once=()):
    """`caput-pipeline run block_NNNN.yaml` that writes a block's files.  It
    fails for the blocks of *fail*, for those of *once* the first time only,
    and leaves out the sens file of those of *drop*."""
    code = f"""
import pathlib, sys
b = sys.argv[1][6:10]
seen = pathlib.Path("seen_" + b)
first = not seen.exists()
seen.touch()
if b in {tuple(fail)!r} or (first and b in {tuple(once)!r}):
    sys.exit("ValueError: bad " + sys.argv[1])
for name in ("sens_%s.h5", "eigen_%s.h5", "header_%s.pkl", "rm_%s.h5"):
    if not (name.startswith("sens") and b in {tuple(drop)!r}):
        pathlib.Path(name % b).touch()
"""
    monkeypatch.setattr(nightly, "caput_cmd", lambda: [sys.executable, "-c", code])
    monkeypatch.setattr(nightly.time, "sleep", lambda s: None)


def test_a_failed_block_is_left_out_and_the_others_run(tmp_path, monkeypatch):
    # 2 fails, 5 ends well without its sens file (caput and a NaN), 7 fails once
    fake_caput(monkeypatch, fail=("0002",), drop=("0005",), once=("0007",))
    failed = nightly.run_blocks(tmp_path, list(range(12)), workers=3)
    assert list(failed) == [2, 5]
    assert "ValueError: bad block_0002" in failed[2] and "made no sens_0005.h5" in failed[5]
    # The band's run joins what it finds: nothing of a failed block may be left
    for b in range(12):
        there = [p.exists() for p in nightly.block_products(tmp_path, b)]
        there += [(tmp_path / name).exists() for name in (f"rm_{b:04d}.h5", f"block_{b:04d}.done")]
        assert there == [b not in failed] * 5

    # The next run makes only those again
    for path in tmp_path.glob("seen_*"):
        path.unlink()
    fake_caput(monkeypatch)
    assert nightly.run_blocks(tmp_path, list(range(12)), workers=3) == {}
    assert sorted(p.name for p in tmp_path.glob("seen_*")) == ["seen_0002", "seen_0005"]


def test_a_done_block_without_its_files_runs_again(tmp_path, monkeypatch):
    fake_caput(monkeypatch)
    (tmp_path / "block_0000.done").touch()
    assert nightly.run_blocks(tmp_path, [0], workers=1) == {}
    assert (tmp_path / "sens_0000.h5").exists()


def test_too_many_failed_blocks_stop_the_night(tmp_path, monkeypatch):
    fake_caput(monkeypatch, fail=("0001", "0002", "0003"))
    with pytest.raises(RuntimeError, match="of 8 blocks failed; block 1 failed"):
        nightly.run_blocks(tmp_path, list(range(8)), workers=1)


def test_without_blocks():
    freq = np.zeros(20, dtype=[("centre", "f8"), ("width", "f8")])
    freq["centre"] = 300.0 + np.arange(20)
    axes = {"freq": freq, "band": np.arange(5, 15)}
    out, record = nightly.without_blocks(axes, {1: "why", 2: "last"}, 4)   # blocks of 4, 4, 2
    assert out["band"].tolist() == [5, 6, 7, 8] and out["whole_band"].size == 10
    assert [r["mhz"] for r in record] == [[309.0, 312.0], [313.0, 314.0]]
    assert nightly.missing_text(record) == "309-312 MHz, 313-314 MHz"
    same, record = nightly.without_blocks(axes, {}, 4)
    assert np.array_equal(same["band"], axes["band"]) and record == []


def test_publish_is_all_or_nothing(tmp_path):
    work, products = tmp_path / "work", tmp_path / "products"
    work.mkdir()
    names = [p.format(name="n") for p in nightly.PRODUCTS + (gainfile.NAME,)]
    for name in names[1:] + ["inputmap.h5", "band.log", "band.yaml"]:
        (work / name).write_text(name)
    with pytest.raises(FileNotFoundError):
        nightly.publish(work, products, "n", {"name": "n"})
    assert not (products / "n").exists()

    (work / names[0]).write_text("mask")
    nightly.publish(work, products, "n", {"name": "n", "status": "ok"})
    assert sorted(p.name for p in (products / "n").iterdir()) == sorted(
        names + ["inputmap_n.h5", "logs", "night.json"])
    assert sorted(p.name for p in (products / "n" / "logs").iterdir()) == ["band.log", "band.yaml"]
    assert not (products / ".partial" / "n").exists()

    # The low band: its products when it has them, its logs also when it failed
    low = work / "low"
    low.mkdir()
    low_names = [p.format(name="n") for p in nightly.LOW_PRODUCTS]
    for name in low_names + ["band.log"]:
        (low / name).write_text(name)
    nightly.publish(work, products, "n", {"name": "n", "low_band": {"status": "failed"}})
    assert not (products / "n" / "low").exists()
    assert [p.name for p in (products / "n" / "logs" / "low").iterdir()] == ["band.log"]
    nightly.publish(work, products, "n", {"name": "n", "low_band": {"status": "ok"}})
    assert sorted(p.name for p in (products / "n" / "low").iterdir()) == sorted(low_names)

    # A night without a ring map
    (work / "ringmap_n.h5").unlink()
    nightly.publish(work, products, "n", {"name": "n", "ringmap": {"status": "failed"}})
    assert (products / "n" / "gain_kotekan_n.h5").exists()
    assert not (products / "n" / "ringmap_n.h5").exists()


def gain_part(work, name, freq, channels, gain, weight, interp, interp_weight):
    """The files frame_gains reads of one band: *channels* of *freq*."""
    import pickle

    import h5py

    work.mkdir(parents=True, exist_ok=True)
    with open(work / "header_0000.pkl", "wb") as fh:
        pickle.dump({"freq": freq[channels]}, fh)
    for kind, g, w in (("final", gain, weight), ("interp", interp, interp_weight)):
        with h5py.File(work / f"gain_{kind}_{name}.h5", "w") as fh:
            fh["index_map/freq"] = freq[channels]
            fh["gain"] = np.asarray(g, dtype=np.complex128)
            fh["weight"] = np.asarray(w, dtype=np.float64)


def test_the_low_band_joins_the_gains_in_kotekans_frame(tmp_path):
    import h5py

    freq = np.zeros(6, dtype=[("centre", "f8"), ("width", "f8")])
    freq["centre"] = 150.0 + np.arange(6)
    work = tmp_path / "work"
    axes = {"freq": freq, "band": np.array([3, 4, 5]), "labels": ["A01X", "G01X"],
            "input_list": np.array([0, 1]), "num_elements": 2, "digital_gain_key": ""}
    low_axes = {**axes, "band": np.array([0, 1, 2])}
    # The band: both inputs, one channel filled.  The low band: G01X alone
    gain_part(work, "n", freq, axes["band"], [[2, 3], [0, 0], [4, 5]], [[1, 1], [0, 0], [1, 1]],
              [[2, 3], [7, 8], [4, 5]], [[9, 9], [9, 9], [9, 9]])
    gain_part(work / "low", "n", freq, low_axes["band"], [[0, 6j], [0, 0], [0, 0]],
              [[0, 2], [0, 0], [0, 0]], [[0, 6j], [0, 5j], [0, 0]], [[0, 2], [0, 1], [0, 0]])
    last = tmp_path / "last.h5"
    h5py.File(last, "w").close()
    found = {"acquisition": ACQ, "transit": 1.0, "files": [str(last)]}

    facts = nightly.write_kotekan_gains(work, "n", found, axes, "TAU_A")
    alone = gainfile.read(work / gainfile.NAME.format(name="n"))
    assert not alone["gain"][:3].any() and "low_channels" not in facts

    facts = nightly.write_kotekan_gains(work, "n", found, axes, "TAU_A", low_axes)
    both = gainfile.read(work / gainfile.NAME.format(name="n"))
    assert np.array_equal(both["gain"][3:], alone["gain"][3:])
    assert np.allclose(both["gain"][:3], [[0, 6j], [0, 5j], [0, 0]])
    assert np.array_equal(both["weight"][:3], [[0, 2], [0, 1], [0, 0]])
    # A failed block's channels have no gain and count against the fractions
    short, _ = nightly.without_blocks(axes, {1: "why"}, 2)
    gain_part(tmp_path / "short", "n", freq, short["band"], [[2, 3], [0, 0]], [[1, 1], [0, 0]],
              [[2, 3], [7, 8]], [[9, 9], [9, 9]])
    part = nightly.write_kotekan_gains(tmp_path / "short", "n", found, short, "TAU_A")
    gains = gainfile.read(tmp_path / "short" / gainfile.NAME.format(name="n"))
    assert np.array_equal(gains["gain"][3:5], alone["gain"][3:5]) and not gains["gain"][5].any()
    assert part["good_frac"] == pytest.approx(2 / 6)
    assert part["filled_frac"] == pytest.approx(4 / 6)
    # The fractions are the band's, as without the low band
    assert facts["good_frac"] == pytest.approx(4 / 6) and facts["filled_frac"] == 1.0
    assert facts["low_channels"] == 1 and facts["low_inputs"] == 1

    with pytest.raises(RuntimeError, match="share a channel"):
        nightly.write_kotekan_gains(work, "n", found, axes, "TAU_A",
                                    {**low_axes, "band": np.array([2, 3, 4])})


def test_a_night_keeps_its_gains_when_the_low_band_fails(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    found = {"acquisition": ACQ, "transit": at("2026-12-02T09:00"), "files": ["f"],
             "before": 3.55, "after": 3.55}
    monkeypatch.setattr(nightly, "band_channels",
                        lambda path, freq_range=None: {"band": np.arange(128), "ring": [1]})
    (tmp_path / "work" / "n").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(nightly, "run_blocks", lambda work, blocks, workers: (
        work.mkdir(exist_ok=True), (work / "inputmap.h5").touch(), {})[-1])
    monkeypatch.setattr(nightly, "run_stage", lambda work, stage, threads: None)
    seen = {}

    def write_kotekan_gains(work, name, found, axes, source, low_axes=None):
        seen["low_axes"] = low_axes
        return {"good_frac": 0.5}

    monkeypatch.setattr(nightly, "write_kotekan_gains", write_kotekan_gains)
    monkeypatch.setattr(nightly, "publish",
                        lambda work, product_dir, name, record: seen.update(record=record))
    low = {"answer": RuntimeError("block 3 failed (1): no sample")}

    def run_low_band(work, name, night, first_file, ncfg):
        if isinstance(low["answer"], Exception):
            raise low["answer"]
        return low["answer"]

    monkeypatch.setattr(nightly, "run_low_band", run_low_band)
    record = nightly.run_night(cfg, found, "n")
    assert record["status"] == "ok" and seen["low_axes"] is None
    assert record["low_band"] == {"status": "failed", "reason": "block 3 failed (1): no sample"}

    low["answer"] = {"band": np.arange(768)}
    record = nightly.run_night(cfg, found, "n")
    assert seen["low_axes"] is low["answer"]
    assert record["low_band"]["status"] == "ok" and record["low_band"]["channels"] == 768

    cfg["nightly"]["low_band"] = False
    low["answer"] = AssertionError("not run")
    record = nightly.run_night(cfg, found, "n")
    assert record["low_band"] is None and record["ringmap"] == {"status": "ok"}


def test_a_night_keeps_its_gains_when_the_ring_map_fails(tmp_path, monkeypatch):
    cfg = config(tmp_path)
    cfg["nightly"]["low_band"] = False
    found = {"acquisition": ACQ, "transit": at("2026-12-02T09:00"), "files": ["f"],
             "before": 3.55, "after": 3.55}
    monkeypatch.setattr(nightly, "band_channels",
                        lambda path, freq_range=None: {"band": np.arange(128), "ring": [1]})
    (tmp_path / "work" / "n").mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(nightly, "run_blocks", lambda work, blocks, workers: (
        work.mkdir(exist_ok=True), (work / "inputmap.h5").touch(), {})[-1])
    fail = {"ringmap": RuntimeError("ringmap failed (1): MemoryError")}

    def run_stage(work, stage, threads):
        if stage in fail:
            raise fail[stage]

    monkeypatch.setattr(nightly, "run_stage", run_stage)
    monkeypatch.setattr(nightly, "write_kotekan_gains",
                        lambda work, name, found, axes, source, low_axes=None: {})
    seen = {}
    monkeypatch.setattr(nightly, "publish",
                        lambda work, product_dir, name, record: seen.update(record=record))
    record = nightly.run_night(cfg, found, "n")
    assert record["status"] == "ok" and seen["record"] is record
    assert record["ringmap"] == {"status": "failed", "reason": "ringmap failed (1): MemoryError"}

    # The band stage is not optional
    fail["band"] = RuntimeError("band failed (1)")
    with pytest.raises(RuntimeError, match="band failed"):
        nightly.run_night(cfg, found, "n")
