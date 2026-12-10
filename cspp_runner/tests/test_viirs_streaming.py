# Copyright (c) 2026 Pytroll Developers
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.

"""Regression tests for the VIIRS RDR streaming scheduling contract.

The tests exercise the upstream ViirsSdrProcessor without running CSPP,
modifying HDF5 files, or requiring Posttroll services. Granule times are
modelled on a NOAA-21 pass received on 2026-11-28.
"""

from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest


class RecordingPool:
    """Record ThreadPool submissions without executing external programs."""

    def __init__(self, _workers):
        """Initialize the class."""
        self.jobs = []

    def apply_async(self, func, args=(), kwds=None, callback=None, error_callback=None):
        """Mock of the apply_async function."""
        job = SimpleNamespace(func=func, args=tuple(args), kwargs=kwds or {})
        self.jobs.append(job)
        return job


@pytest.fixture
def streaming_setup(monkeypatch, tmp_path):
    """Isolate RDR scheduling from filesystem, networking, and CSPP."""
    from cspp_runner import runner

    pools = []

    def make_pool(workers):
        pool = RecordingPool(workers)
        pools.append(pool)
        return pool

    monkeypatch.setattr(runner, "ThreadPool", make_pool)
    monkeypatch.setattr(runner, "fix_rdrfile", lambda path: (path, 20987))
    monkeypatch.setattr(runner.os.path, "exists", lambda path: True)
    monkeypatch.setattr(runner.socket, "gethostbyname", lambda host: "127.0.0.1")
    monkeypatch.setattr(runner, "get_local_ips", lambda: ["127.0.0.1"])

    # Continuous 85.4-second RDRs in the observed order, using real naming
    # conventions. No physical RDR files are needed by these tests.
    boundaries = [
        datetime(2026, 11, 28, 13, 14, 59, 100000),
        datetime(2026, 11, 28, 13, 16, 24, 400000),
        datetime(2026, 11, 28, 13, 17, 49, 800000),
        datetime(2026, 11, 28, 13, 19, 15, 100000),
        datetime(2026, 11, 28, 13, 20, 40, 500000),
        datetime(2026, 11, 28, 13, 22, 5, 800000),
    ]
    names = []
    messages = []
    for _i, (start, end) in enumerate(zip(boundaries, boundaries[1:])):
        filename = (
            f"RNSCA-RVIRS_j02_d{start:%Y%m%d}_t{start:%H%M%S}{start.microsecond // 100000}"
            f"_e{end:%H%M%S}{end.microsecond // 100000}_b00001"
            f"_c20261128133000000000_drlu_ops.h5"
        )
        path = str(tmp_path / filename)
        names.append(path)
        messages.append(SimpleNamespace(data={
            "uri": Path(path).as_uri(),
            "uid": filename,
            "platform_name": "NOAA-21",
            "sensor": "viirs",
            "start_time": start,
            "end_time": end,
            "orbit_number": 20986,
        }))
    # The production method gets start_time for the keeper from filename.
    # The tests check full timestamp handling through this real helper.
    processor = runner.ViirsSdrProcessor(1, tmp_path / "sdr")
    return processor, pools[0], names, messages


def _submit(processor, message):
    return processor.run(message, "viirs_sdr.sh", ["-p", "1", "-l", "-g", "-d"])


def _submitted_windows(pool):
    """Return (selected_keeper, contextual_RDRs) for each CSPP job."""
    return [(job.args[0], list(job.args[1:])) for job in pool.jobs]


def test_streaming_first_middle_last_windows(streaming_setup):
    """Each granule is selected once, including the two pass boundaries."""
    processor, pool, rdr, messages = streaming_setup
    assert _submit(processor, messages[0]) is True
    assert pool.jobs == []  # R1 alone is insufficient for CSPP.

    assert _submit(processor, messages[1]) is True
    assert _submitted_windows(pool) == [(rdr[0], rdr[:2])]

    assert _submit(processor, messages[2]) is True
    assert _submit(processor, messages[3]) is True
    assert _submit(processor, messages[4]) is True

    assert _submitted_windows(pool) == [
        (rdr[0], rdr[:2]),
        (rdr[1], rdr[:3]),
        (rdr[2], rdr[1:4]),
        (rdr[3], rdr[2:5]),
    ]
    # A None message represents end-of-swath, not a new RDR.
    assert _submit(processor, None) is False
    assert _submitted_windows(pool)[-1] == (rdr[4], rdr[3:5])
    assert [keeper for keeper, _ in _submitted_windows(pool)] == rdr
    assert len(processor.cspp_results) == len(rdr)


def test_streaming_keeps_one_pass_start_and_corrected_orbit(streaming_setup):
    """The pass directory metadata must originate from the first RDR."""
    processor, pool, rdr, messages = streaming_setup
    _submit(processor, messages[0])
    assert processor.pass_start_time is None
    _submit(processor, messages[1])
    assert processor.pass_start_time == messages[0].data["start_time"]
    assert processor.platform_name == "NOAA-21"
    assert processor.orbit_number == 20987
    for message in messages[2:]:
        _submit(processor, message)
    assert processor.pass_start_time == messages[0].data["start_time"]
    assert len(pool.jobs) == 4


def test_single_full_swath_file_is_submitted_once(streaming_setup):
    """A long-duration input RDR is already supported as a full swath."""
    processor, pool, rdr, messages = streaming_setup
    message = messages[0]
    message.data["end_time"] = message.data["start_time"] + timedelta(minutes=10)
    assert _submit(processor, message) is False
    assert _submitted_windows(pool) == [(rdr[0], [rdr[0]])]
    assert processor.fullswath is True


def test_short_single_rdr_is_not_submitted(streaming_setup):
    """One ordinary 85-second granule does not trigger a CSPP job."""
    processor, pool, _, messages = streaming_setup
    assert _submit(processor, messages[0]) is True
    assert _submit(processor, None) is True
    assert pool.jobs == []
