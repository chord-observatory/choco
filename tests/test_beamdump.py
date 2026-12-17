"""choco.beamdump: a triggered dump of kotekan's baseband beams (jobs only)."""
import pytest

np = pytest.importorskip("numpy")

from choco import beamdump  # noqa: E402
from choco.observatory import SAMPLE_S  # noqa: E402

S = beamdump.SAMPLES
SEQ0 = 1_000_000


def sample(seq, beam, pol, c):
    return ((3 * seq + 7 * beam + 13 * pol + 5 * c) % 200 - 100).astype(np.int8)


def frame(seq, valid_to, beam, freq_id=2048, event_id=7, num_elements=4, start=SEQ0,
          end=SEQ0 + 3 * S):
    """One frame as BasebandWriter appends it: the metadata, then int8
    [P][T][C] with 0 past valid_to."""
    h = np.zeros(1, beamdump.HDR)
    h["event_id"], h["freq_id"] = event_id, freq_id
    h["event_start_fpga"], h["event_end_fpga"] = start, end
    h["time0_fpga"], h["time0_ctime"] = SEQ0, 1.8e9
    h["frame_fpga_seq"], h["valid_to"] = seq, valid_to
    h["num_elements"], h["beam_plus_one"] = num_elements, beam + 1
    data = np.zeros((2, S, 2), np.int8)
    t = seq + np.arange(valid_to)
    for pol in range(2):
        for c in range(2):
            data[pol, :valid_to, c] = sample(t, beam, pol, c)
    return h.tobytes() + data.tobytes()


def test_read_frequency_puts_the_beams_on_one_sample_axis(tmp_path):
    """The beams' frames are interleaved; a beam that lost its middle
    frame to the ring has the samples marked not valid."""
    path = tmp_path / "baseband_7_2048.data"
    path.write_bytes(
        frame(SEQ0 + 10, S - 10, 0) + frame(SEQ0 + 10, S - 10, 2)
        + frame(SEQ0 + S, S, 0)                                 # beam 2 has no second frame
        + frame(SEQ0 + 2 * S, 100, 2) + frame(SEQ0 + 2 * S, 100, 0))
    opened = beamdump.open_file(path)
    assert (opened["event_id"], opened["freq_ids"]) == (7, [2048])
    dump = beamdump.read_frequency(opened, 2048)
    assert (dump["freq_id"], dump["event_id"], dump["beams"]) == (2048, 7, [0, 2])
    assert dump["freq_mhz"] == 400.0
    assert dump["seq0"] == SEQ0 + 10
    assert dump["t0_unix"] == pytest.approx(1.8e9 + 10 * SAMPLE_S)
    nt = 2 * S + 100 - 10
    assert dump["voltage"].shape == (2, 2, nt) and dump["valid"].shape == (2, nt)
    assert dump["valid"][0].all()
    gap = slice(S - 10, 2 * S - 10)
    assert not dump["valid"][1, gap].any() and dump["valid"][1].sum() == nt - S
    assert not dump["voltage"][1, :, gap].any()
    t = SEQ0 + 10 + np.arange(nt)
    for row, beam in enumerate(dump["beams"]):
        ok = dump["valid"][row]
        for pol in range(2):
            want = sample(t, beam, pol, 0) + 1j * sample(t, beam, pol, 1)
            assert np.array_equal(dump["voltage"][row, pol, ok], want[ok])

    summary = beamdump.summarize(dump)
    assert summary[0]["complete"] == pytest.approx(nt / (3 * S))
    assert summary[2]["complete"] == pytest.approx((nt - S) / (3 * S))
    assert summary[0]["clipped"] == 0.0 and summary[0]["rms"][0] > 0


def test_a_file_of_a_block_of_frequencies_is_read_by_frequency(tmp_path):
    """With the writer's frequencies_per_file the frames of several
    frequencies are in one file, in the order they arrived."""
    path = tmp_path / "baseband_7_0.data"
    path.write_bytes(
        frame(SEQ0, S, 0, freq_id=900) + frame(SEQ0 + 5, S - 5, 1, freq_id=2048)
        + frame(SEQ0 + S, 50, 1, freq_id=2048) + frame(SEQ0 + S, 70, 0, freq_id=900)
        + b"\0" * 100)                                         # a frame not whole yet
    opened = beamdump.open_file(path)
    assert opened["freq_ids"] == [900, 2048]
    for freq_id, beam, seq0, nt in ((900, 0, SEQ0, S + 70), (2048, 1, SEQ0 + 5, S + 45)):
        dump = beamdump.read_frequency(opened, freq_id)
        assert (dump["freq_id"], dump["beams"], dump["seq0"]) == (freq_id, [beam], seq0)
        assert dump["valid"].shape == (1, nt) and dump["valid"].all()
        t = seq0 + np.arange(nt)
        for pol in range(2):
            want = sample(t, beam, pol, 0) + 1j * sample(t, beam, pol, 1)
            assert np.array_equal(dump["voltage"][0, pol], want)
    with pytest.raises(ValueError, match="no frame of freq_id 901"):
        beamdump.read_frequency(opened, 901)


def test_a_file_being_written_is_read_without_its_holes(tmp_path):
    """Over NFS a file being written can show a frame of zeros before a
    frame written after it; the lock file says the file is not done."""
    path = tmp_path / "baseband_7_0.data"
    hole = bytes(beamdump.FRAME.itemsize)
    path.write_bytes(frame(SEQ0, S, 0) + hole + frame(SEQ0 + 2 * S, S, 0))
    beamdump.lock_file(path).write_text("1234\n")
    assert beamdump.lock_file(path).name == ".baseband_7_0.lock"
    opened = beamdump.open_file(path)
    assert not opened["complete"] and opened["freq_ids"] == [2048]
    dump = beamdump.read_frequency(opened, 2048)
    assert dump["valid"].shape == (1, 3 * S) and dump["valid"].sum() == 2 * S
    assert not dump["valid"][0, S:2 * S].any()
    t = SEQ0 + 2 * S + np.arange(S)
    want = sample(t, 0, 0, 0) + 1j * sample(t, 0, 0, 1)
    assert np.array_equal(dump["voltage"][0, 0, 2 * S:], want)
    beamdump.lock_file(path).unlink()
    assert beamdump.open_file(path)["complete"]


def test_open_file_refuses_what_is_not_a_beam_dump(tmp_path):
    path = tmp_path / "baseband_7_2048.data"
    path.write_bytes(b"\0" * 100)
    with pytest.raises(ValueError, match="no frame written"):
        beamdump.open_file(path)
    # A raw dump's frame: num_elements inputs, no beam.
    path.write_bytes(frame(SEQ0, S, -1, num_elements=128))
    with pytest.raises(ValueError, match="not a dump of beams"):
        beamdump.open_file(path)
    path.write_bytes(frame(SEQ0, S, 0) + frame(SEQ0 + S, S, 0, event_id=8))
    with pytest.raises(ValueError, match="more than one event_id"):
        beamdump.open_file(path)


def test_main_lists_a_dump(tmp_path, capsys):
    d = tmp_path / "baseband_raw_7"
    d.mkdir()
    (d / "baseband_7_2048.data").write_bytes(
        frame(SEQ0, S, 1) + frame(SEQ0 + S, S, 1) + frame(SEQ0, S, 1, freq_id=2050))
    (d / "baseband_7_2049.data").write_bytes(b"\0" * 10)
    (d / "notes.txt").write_text("not a dump file")
    assert beamdump.main([str(d)]) == 2                 # one file cannot be read
    out = capsys.readouterr().out
    assert "2 files" in out and "freq_id 2048 (400.00 MHz)" in out
    assert "beam  1:  66.7 % there" in out and "no frame written" in out
    assert "freq_id 2050 (400.39 MHz)" in out and "beam  1:  33.3 % there" in out
    assert beamdump.main([str(tmp_path / "baseband_raw_7" / "..")]) == 2    # no dump files
