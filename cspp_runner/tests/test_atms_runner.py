"""ATMS processing and publication tests; no CSPP or Posttroll services required."""

import os
import queue
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from posttroll.message import Message

from cspp_runner.atms_rdr2sdr_runner import (
    AtmsSdrRunner,
    CsppAtmsProcessor,
    _fix_orbit_number,
    get_filelist_from_collection,
    prepare_posttroll_message,
)
from cspp_runner.config import read_config


PATTERNS = [
    (
        f"{prefix}_{{platform_shortname}}_d{{start_time:%Y%m%d_t%H%M%S%f}}"
        "_e{end_time:%H%M%S%f}_b{orbit:5d}"
        "_c{creation_time:%Y%m%d%H%M%S%f}_{source}.h5"
    )
    for prefix in ("SATMS", "GATMO", "TATMS")
]


def rdr_message():
    """Return a fake RDR message."""
    return Message("/atms/rdr", "collection", {
        "platform_name": "NOAA-20", "orbit_number": 1,
        "sensor": "atms", "format": "RDR", "type": "HDF5",
        "collection": [{"uri": "ssh://sat-host/path/to/rdr1.h5"},
                       {"uri": "ssh://sat-host/path/to/rdr2.h5"}],
    })


@pytest.fixture
def config_path(tmp_path):
    """Return a path to a fake config filename."""
    import yaml
    filename = tmp_path / "atms.yaml"
    filename.write_text(yaml.safe_dump({
        "level1_home": str(tmp_path / "output"),
        "sdr_file_patterns": PATTERNS,
        "subscribe_topics": ["/atms/rdr"],
        "publish_topics": ["/atms/sdr"],
        "atms_sdr_call": "atms_sdr.sh",
        "atms_sdr_options": ["-d", "-a"],
        "cspp_timeout_seconds": 5,
    }))
    return filename


def test_configuration_is_safe_yaml(config_path):
    """Test configuration."""
    assert read_config(config_path)["atms_sdr_options"] == ["-d", "-a"]


def test_collection_paths_and_message_metadata():
    """Test the collection paths and message metadata."""
    message = rdr_message()
    assert get_filelist_from_collection(message.data["collection"]) == [
        "/path/to/rdr1.h5", "/path/to/rdr2.h5"]
    metadata = prepare_posttroll_message(message)
    assert "collection" not in metadata
    assert metadata["platform_name"] == "NOAA-20"


def test_successful_cspp_execution_does_not_change_parent_environment(tmp_path, monkeypatch):
    """Test successful CSPP execution does not change parent environment."""
    monkeypatch.setenv("CSPP_WORKDIR", str(tmp_path))
    script = (
        "import os,sys; print(os.environ['CSPP_WORKDIR']); "
        "print('diagnostic', file=sys.stderr)"
    )
    proc = CsppAtmsProcessor(sys.executable, ["-c", script], timeout=10)
    workdir = Path(proc.process(rdr_message()))
    assert workdir.parent == tmp_path
    assert os.environ["CSPP_WORKDIR"] == str(tmp_path)
    contents = (workdir / "atms_cspp.log").read_text()
    assert str(workdir) in contents
    assert "diagnostic" in contents


def test_nonzero_cspp_exit_is_reported(tmp_path, monkeypatch):
    """Test that non-zero CSPP exit is reported."""
    monkeypatch.setenv("CSPP_WORKDIR", str(tmp_path))
    processor = CsppAtmsProcessor(sys.executable, ["-c", "import sys; sys.exit(7)"], timeout=10)
    with pytest.raises(RuntimeError, match="exit code 7"):
        processor.process(rdr_message())


def test_timeout_terminates_cspp(tmp_path, monkeypatch):
    """Test that a timeout terminates CSPP."""
    monkeypatch.setenv("CSPP_WORKDIR", str(tmp_path))
    processor = CsppAtmsProcessor(sys.executable, ["-c", "import time; time.sleep(20)"], timeout=0.1)
    with pytest.raises(RuntimeError, match="timed out"):
        processor.process(rdr_message())


def test_empty_collection_is_not_processed(tmp_path, monkeypatch):
    """Test that an empty collection is not processed."""
    monkeypatch.setenv("CSPP_WORKDIR", str(tmp_path))
    proc = CsppAtmsProcessor("invalid-command", [], timeout=10)
    assert proc.process(Message("/atms/rdr", "file", {"uri": "file:///x"})) is None


def test_atms_output_is_moved_and_dataset_is_published(tmp_path, config_path):
    """Test that the ATMS output is moved and dataset published."""
    workdir = tmp_path / "cspp-output"
    workdir.mkdir()
    filenames = [
        f"{prefix}_j01_d20230209_t1317546_e1325223_b27088_c20230209132641834076_cspp_dev.h5"
        for prefix in ("SATMS", "GATMO", "TATMS")
    ]
    for filename in filenames:
        (workdir / filename).touch()
    processor = Mock()
    processor.process.return_value = str(workdir)
    publisher = Mock()
    runner = AtmsSdrRunner(config_path, processor=processor, publisher=publisher)
    runner._process_message(rdr_message())

    publisher.send.assert_called_once()
    outgoing = Message.decode(publisher.send.call_args.args[0])
    assert outgoing.type == "dataset"
    assert outgoing.data["format"] == "SDR"
    assert outgoing.data["data_processing_level"] == "1B"
    assert outgoing.data["orig_orbit_number"] == 1
    assert outgoing.data["orbit_number"] == 27088
    assert {item["uid"] for item in outgoing.data["dataset"]} == set(filenames)
    assert all(Path(item["uri"]).exists() for item in outgoing.data["dataset"])
    assert "noaa20_20230209_1317_27088" in outgoing.data["dataset"][0]["uri"]


def test_missing_satms_filename_fails_clearly():
    """Test that missing a SATMS filename fails clearly."""
    with pytest.raises(ValueError, match="No SATMS SDR product"):
        _fix_orbit_number(["GATMO_bad.h5"], PATTERNS)


def test_runner_closes_listener_and_publisher(config_path):
    """Test that the runner closes both the listener and publisher."""
    processor = Mock()
    publisher = Mock()
    listener = Mock()
    runner = AtmsSdrRunner(config_path, listener=listener, publisher=publisher, processor=processor)

    class MessageQueue:
        def get(self, timeout):
            runner.close()
            raise queue.Empty

    listener.output_queue = MessageQueue()
    runner.run()
    publisher.start.assert_called_once()
    publisher.stop.assert_called_once()
    listener.stop.assert_called_once()
    processor.stop.assert_called_once()
