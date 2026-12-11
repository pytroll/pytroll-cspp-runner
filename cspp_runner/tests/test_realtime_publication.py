# Copyright (c) 2026 Pytroll Developers
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.

"""Deterministic tests for early SDR publication, without CSPP or Posttroll."""

from datetime import datetime
from threading import Event
from queue import Queue
from types import SimpleNamespace

import pytest


class ControlledResult:
    """An AsyncResult that completes only when the test explicitly allows it."""

    def __init__(self, value=None, error=None):
        """Initialize the class."""
        self._completed = Event()
        self.value = value
        self.error = error

    def complete(self):
        """Asks if the process is complete."""
        self._completed.set()

    def ready(self):
        """Check if the process is ready."""
        return self._completed.is_set()

    def get(self):
        """Get the result."""
        assert self.ready(), "get() must never block on an unfinished job"
        if self.error is not None:
            raise self.error
        return self.value


@pytest.fixture
def publication_setup(monkeypatch, tmp_path):
    """Replace external publisher and filesystem operations with recorders."""
    from cspp_runner import runner

    published = []
    publication_event = Event()
    cleaned = []

    class PublisherContext:
        def __init__(self, **kwargs):
            self.config = kwargs

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    def fake_publish(_publisher, filenames, metadata, *_args, **_kwargs):
        published.append((filenames, metadata))
        publication_event.set()

    monkeypatch.setattr(runner, "Publish", PublisherContext)
    monkeypatch.setattr(runner, "create_subdirname", lambda *_args, **_kwargs: "pass")
    monkeypatch.setattr(runner, "pack_sdr_files", lambda files, *_args: files)
    monkeypatch.setattr(runner, "cleanup_cspp_workdir", cleaned.append)
    monkeypatch.setattr(runner, "publish_sdr", fake_publish)

    processor = SimpleNamespace(
        cspp_results=[],
        completed_results=Queue(),
        pass_start_time=datetime(2026, 11, 28, 13, 14, 59),
        platform_name="NOAA-21",
        orbit_number=20987,
        pass_message_data={"platform_name": "NOAA-21", "orbit_number": 20986},
        sdr_home=tmp_path,
    )
    worker = runner.CompletedSdrPublisher(
        processor, {"name": "test", "port": 0}, "nrk", "test",
        "/product/available", poll_interval=0.01,
    )
    return worker, processor, published, publication_event, cleaned


def test_publishes_a_ready_job_before_end_of_reception(publication_setup):
    """Completion alone must publish; finish() represents EOA and comes later."""
    worker, processor, published, event, cleaned = publication_setup
    result = ControlledResult(("work1", ["sdr1.h5"]))
    processor.cspp_results.append(result)
    worker.start()
    try:
        assert not event.is_set()
        result.complete()
        processor.completed_results.put((True, result.get()))
        assert event.wait(2), "SDR was not published until end of reception"
        assert published == [(["sdr1.h5"], processor.pass_message_data)]
        assert cleaned == ["work1"]
    finally:
        worker.finish()


def test_publishes_completed_jobs_without_waiting_for_earlier_jobs(publication_setup):
    """A slow earlier CSPP job must not prevent a later job being published."""
    worker, processor, published, event, cleaned = publication_setup
    slow = ControlledResult(("slow", ["sdr1.h5"]))
    fast = ControlledResult(("fast", ["sdr2.h5"]))
    processor.cspp_results.extend([slow, fast])
    worker.start()
    try:
        fast.complete()
        processor.completed_results.put((True, fast.get()))
        assert event.wait(2), "Later completed job was blocked by the first job"
        assert [files for files, _ in published] == [["sdr2.h5"]]
        slow.complete()
        processor.completed_results.put((True, slow.get()))
    finally:
        worker.finish()
    assert sorted(cleaned) == ["fast", "slow"]
    assert len(published) == 2


def test_failed_cspp_job_is_reported_at_pass_end(publication_setup):
    """CSPP exceptions must not disappear inside the publication thread."""
    worker, processor, published, event, _cleaned = publication_setup
    failure = ControlledResult(error=ValueError("CSPP failed"))
    processor.cspp_results.append(failure)
    worker.start()
    failure.complete()
    processor.completed_results.put((False, failure.error))
    with pytest.raises(RuntimeError, match="Failed to publish CSPP results"):
        worker.finish()
    assert not published
