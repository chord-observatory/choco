"""The relay: which gains go to kotekan, what is sent, what is kept."""

import base64
import json

import h5py
import numpy as np
import pytest
import yaml

import calibration
import gainfile

ACQ = "acq_20261201_185850_379246440"
NAME = ACQ + "_20261202"
NFREQ, NELEM = 12, 4
FREQ = np.zeros(NFREQ, dtype=[("centre", "<f8"), ("width", "<f8")])
FREQ["width"] = 0.1953125
FREQ["centre"] = (768 + np.arange(NFREQ)) * 0.1953125
LABELS = ["A01X", "A02X", "A01Y", "A02Y"]
KEY = "20261030T153323Z_gain|digitalgain_1|1793374403.5"


def n2_file(path, update_id=b"digitalgain_1", frame0=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    with h5py.File(path, "w") as fh:
        if frame0 is not None:
            fh.attrs["frame0_unix_ns"] = np.int64(frame0)
        fh.create_dataset("index_map/freq", data=FREQ)
        fh.create_dataset("index_map/label", data=np.array(LABELS, dtype="S8"))
        dg = fh.create_group("digital_gains")
        dg.attrs["acquisition_name"] = "20261030T153323Z_gain"
        dg.attrs["selected_update_idx"] = 0
        dg.create_dataset("update_id", data=np.array([update_id]))
        dg.create_dataset("index_map/update_time", data=np.array([1793374403.5]))


@pytest.fixture
def site(tmp_path):
    """A product directory with one night and a data root that records its
    acquisition; returns the config path and the pieces."""
    products, data = tmp_path / "products", tmp_path / "data"
    gain = (np.arange(NFREQ * NELEM).reshape(NFREQ, NELEM) + 1j).astype(np.complex64)
    weight = np.ones((NFREQ, NELEM), dtype=np.float32)
    gain[:2] = 0
    weight[:2] = 0
    (products / NAME).mkdir(parents=True)
    gainfile.write(products / NAME / gainfile.NAME.format(name=NAME), gain=gain, weight=weight,
                   freq=FREQ, labels=LABELS, attrs={
                       "name": NAME, "acquisition": ACQ, "transit_time": 1796201386.5,
                       "source": "TAU_A", "digital_gain_key": KEY, "good_frac": 0.8})
    (products / "state.json").write_text(json.dumps({
        "name": NAME, "status": "ok", "transit_time": 1796201386.5, "good_frac": 0.8,
        "n_calibrated": 4, "n_elements": 4}))
    (products / "run.json").write_text(json.dumps({"time": 5.0, "status": "ok", "night": NAME}))
    n2_file(data / ACQ / "vis_0001009501_20261202T_050852_770174770.h5")
    cfg = tmp_path / "calibration.yaml"
    cfg.write_text(yaml.safe_dump({
        "data_root": str(data), "product_dir": str(products),
        "choco": {"url": "https://localhost:5000", "group": "cx"}}))
    return {"cfg": str(cfg), "products": products, "data": data, "gain": gain,
            "state": tmp_path / "state"}


@pytest.fixture
def pushed(monkeypatch):
    calls = []
    monkeypatch.setattr(calibration, "push_updatable",
                        lambda url, group, endpoint, values, timeout: calls.append(
                            (url, group, endpoint, values)))
    return calls


def run_record(site):
    return json.loads((site["state"] / "run.json").read_text())


def records(site):
    return run_record(site), json.loads((site["state"] / "state.json").read_text())


def test_sends_the_newest_night_once(site, pushed):
    assert calibration.main(["-c", site["cfg"]]) == 0
    (url, group, endpoint, payload), = pushed
    assert (url, group, endpoint) == ("https://localhost:5000", "cx", "updatable_config/gains")
    assert set(payload) == {"update_id", "start_time", "transition_interval", "freq_id", "gain",
                            "weight"}
    assert payload["update_id"] == "calibration_" + NAME
    assert payload["freq_id"] == list(range(768, 768 + NFREQ))
    assert payload["gain"]["shape"] == [NFREQ, NELEM] and payload["gain"]["dtype"] == "complex64"
    sent = np.frombuffer(base64.b64decode(payload["gain"]["data"]), dtype=np.complex64)
    assert np.array_equal(sent.reshape(NFREQ, NELEM), site["gain"])

    run, state = records(site)
    assert run["status"] == "ok" and run["reason"].startswith("sent calibration_")
    assert run["nightly"] == {"time": 5.0, "status": "ok", "night": NAME}
    assert state["sent"] is True and state["name"] == NAME and state["good_frac"] == 0.8
    assert (site["state"] / gainfile.NAME.format(name=NAME)).exists()

    assert calibration.main(["-c", site["cfg"]]) == 0
    assert len(pushed) == 1
    assert records(site)[0]["status"] == "skipped"


def test_another_acquisition_is_not_sent(site, pushed):
    n2_file(site["data"] / "acq_20261202_221041_770116603" / "vis_0001009700_x.h5")
    assert calibration.main(["-c", site["cfg"]]) == 0
    run, state = records(site)
    assert not pushed and state["sent"] is False
    assert "kotekan records acq_20261202_221041_770116603" in run["reason"]
    # the reason is found again on the next run, the state is not rewritten
    updated = state["updated"]
    assert calibration.main(["-c", site["cfg"]]) == 0
    assert records(site)[1]["updated"] == updated


TRANSIT_FILE = "vis_0001009501_20261202T_050852_770174770.h5"
LATER_ACQ = "acq_20261202_221041_770116603"
LATER_FILE = "vis_0001009700_20261202T_221041_770116603.h5"
FRAME0 = 1796334003000003890


def test_a_kotekan_restart_does_not_stop_the_gains(site, pushed):
    # a new acquisition from the same start of the F-engine
    n2_file(site["data"] / ACQ / TRANSIT_FILE, frame0=FRAME0)
    n2_file(site["data"] / LATER_ACQ / LATER_FILE, frame0=FRAME0)
    assert calibration.main(["-c", site["cfg"]]) == 0
    assert len(pushed) == 1 and records(site)[1]["sent"] is True


def test_an_fengine_start_stops_the_gains(site, pushed):
    n2_file(site["data"] / ACQ / TRANSIT_FILE, frame0=FRAME0)
    n2_file(site["data"] / LATER_ACQ / LATER_FILE, frame0=FRAME0 + 3600 * 10**9)
    assert calibration.main(["-c", site["cfg"]]) == 0
    assert not pushed and "F-engine was started again" in records(site)[0]["reason"]


def test_an_fengine_start_inside_the_acquisition_stops_the_gains(site, pushed):
    n2_file(site["data"] / ACQ / TRANSIT_FILE, frame0=FRAME0)
    n2_file(site["data"] / ACQ / "vis_0001009502_20261202T_100000_000000000.h5",
            frame0=FRAME0 + 3600 * 10**9)
    assert calibration.main(["-c", site["cfg"]]) == 0
    assert not pushed and "F-engine was started again" in records(site)[0]["reason"]


RESTART = FRAME0 + 3600 * 10**9


def sent_then(site, pushed, **later):
    """A night sent, then a file of another F-engine start or gain set."""
    n2_file(site["data"] / ACQ / TRANSIT_FILE, frame0=FRAME0)
    assert calibration.main(["-c", site["cfg"]]) == 0 and len(pushed) == 1
    assert calibration.main(["-c", site["cfg"]]) == 0 and len(pushed) == 1      # they hold
    n2_file(site["data"] / LATER_ACQ / LATER_FILE, **later)


@pytest.mark.parametrize("later, why", [
    ({"frame0": RESTART}, "the F-engine was started again"),
    ({"frame0": FRAME0, "update_id": b"digitalgain_2"}, "the digital gains changed"),
])
def test_sent_gains_that_expire_are_withdrawn_once(site, pushed, later, why):
    sent_then(site, pushed, **later)
    assert calibration.main(["-c", site["cfg"], "-n"]) == 0 and len(pushed) == 1
    assert calibration.main(["-c", site["cfg"]]) == 0
    payload = pushed[1][3]
    assert set(payload) == set(pushed[0][3]) and payload["gain"] == {}
    assert payload["update_id"].startswith("no_calibration_")
    run, state = records(site)
    assert why in run["reason"] and state["withdrawn"]["why"] == why and not state["sent"]
    assert calibration.main(["-c", site["cfg"]]) == 0
    assert len(pushed) == 2 and records(site)[0]["reason"].startswith("not sent")


def test_gains_of_a_state_from_before_are_withdrawn(site, pushed):
    sent_then(site, pushed, frame0=RESTART)
    path = site["state"] / "state.json"
    state = json.loads(path.read_text())
    del state["in_force"], state["withdrawn"]
    path.write_text(json.dumps(state))
    assert calibration.main(["-c", site["cfg"]]) == 0 and pushed[1][3]["gain"] == {}


def test_an_unknown_start_withdraws_nothing(site, pushed):
    sent_then(site, pushed)                         # the file has no frame0_unix_ns
    assert calibration.main(["-c", site["cfg"]]) == 0 and len(pushed) == 1


def test_a_night_held_back_does_not_hide_older_gains(site, pushed):
    """The gains kotekan has are still watched when a newer night came and
    was not sent."""
    sent_then(site, pushed, frame0=FRAME0)
    night = ACQ + "_20261203"
    (site["products"] / night).mkdir()
    with h5py.File(site["products"] / NAME / gainfile.NAME.format(name=NAME)) as src, h5py.File(
            site["products"] / night / gainfile.NAME.format(name=night), "w") as dst:
        dst.attrs.update(src.attrs)
        dst.attrs.update(name=night, good_frac=0.01)
        for key in src:
            src.copy(key, dst)
    (site["products"] / "state.json").write_text(json.dumps({"name": night}))
    assert calibration.main(["-c", site["cfg"]]) == 0 and len(pushed) == 1
    n2_file(site["data"] / LATER_ACQ / "vis_0001009701_20261203T_221041_770116603.h5",
            frame0=RESTART)
    assert calibration.main(["-c", site["cfg"]]) == 0
    assert pushed[1][3]["gain"] == {} and records(site)[1]["withdrawn"]["name"] == NAME


def test_the_transit_file_is_the_last_that_starts_before_it(site):
    acq = site["data"] / ACQ
    n2_file(acq / "vis_0001009400_20261201T_190000_000000000.h5", frame0=1)
    n2_file(acq / TRANSIT_FILE, frame0=2)
    n2_file(acq / "vis_0001009502_20261202T_100000_000000000.h5", frame0=3)
    found = calibration.transit_file(str(site["data"]), ACQ, 1796201386.5)
    assert found.endswith(TRANSIT_FILE) and calibration.fengine_start(found) == 2


def test_changed_digital_gains_are_not_sent(site, pushed):
    n2_file(site["data"] / ACQ / "vis_0001009502_later.h5", update_id=b"digitalgain_2")
    assert calibration.main(["-c", site["cfg"]]) == 0
    assert not pushed
    assert "digital gains changed" in records(site)[0]["reason"]


def test_too_little_of_the_band_is_not_sent(site, pushed):
    cfg = yaml.safe_load(open(site["cfg"]))
    cfg["relay"] = {"min_good_frac": 0.9}
    open(site["cfg"], "w").write(yaml.safe_dump(cfg))
    assert calibration.main(["-c", site["cfg"]]) == 0
    assert not pushed
    assert "80 % of the band has a solution" in records(site)[0]["reason"]


def test_dry_run_and_no_url_send_nothing(site, pushed):
    assert calibration.main(["-c", site["cfg"], "-n"]) == 0
    assert not pushed and records(site)[0]["reason"] == "not sent: dry run"


def test_gains_that_are_not_finite_fail(site, pushed):
    path = site["products"] / NAME / gainfile.NAME.format(name=NAME)
    with h5py.File(path, "r+") as fh:
        fh["gain"][3, 1] = np.nan
    assert calibration.main(["-c", site["cfg"]]) == 1
    assert not pushed and "not finite" in run_record(site)["reason"]


def test_gains_on_other_axes_fail(site, pushed):
    with h5py.File(site["data"] / ACQ / "vis_0001009502_later.h5", "w") as fh:
        fh.create_dataset("index_map/freq", data=FREQ[:-1])
        fh.create_dataset("index_map/label", data=np.array(LABELS, dtype="S8"))
    assert calibration.main(["-c", site["cfg"]]) == 1
    assert not pushed and "channels, elements" in run_record(site)["reason"]


def test_no_night_yet_and_no_products(site, pushed, tmp_path):
    (site["products"] / "state.json").unlink()
    assert calibration.main(["-c", site["cfg"]]) == 0
    assert run_record(site)["reason"] == "no night calibrated yet"
    cfg = yaml.safe_load(open(site["cfg"]))
    cfg["product_dir"] = str(tmp_path / "nowhere")
    open(site["cfg"], "w").write(yaml.safe_dump(cfg))
    assert calibration.main(["-c", site["cfg"]]) == 2
    assert not pushed


def test_old_copies_are_pruned(site, pushed):
    site["state"].mkdir()
    for night in range(10, 16):
        (site["state"] / f"gain_kotekan_acq_202611{night}_000000_000000000_202611{night}.h5"
         ).write_bytes(b"x")
    cfg = yaml.safe_load(open(site["cfg"]))
    cfg["relay"] = {"keep_archives": 3}
    open(site["cfg"], "w").write(yaml.safe_dump(cfg))
    assert calibration.main(["-c", site["cfg"]]) == 0
    kept = sorted(p.name for p in site["state"].glob("gain_*.h5"))
    assert len(kept) == 3 and kept[-1] == gainfile.NAME.format(name=NAME)


def test_config_errors(tmp_path):
    cfg = tmp_path / "c.yaml"
    cfg.write_text("choco:\n  url: https://localhost:5000\n")
    assert calibration.main(["-c", str(cfg)]) == 1          # url without group
    cfg.write_text("relay:\n  min_good: 0.5\n")
    assert calibration.main(["-c", str(cfg)]) == 1          # unknown key
