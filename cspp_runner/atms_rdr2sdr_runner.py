# Copyright (c) 2023, 2026 Pytroll developers
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License, version 3 or later.
"""ATMS direct-readout RDR collection to CSPP SDR processing and publication."""

import logging
import os
import pathlib
import shutil
import signal
import subprocess
import tempfile
import time
from glob import glob
from queue import Empty
from urllib.parse import urlparse

from posttroll.listener import ListenerContainer
from posttroll.message import Message
from posttroll.publisher import NoisyPublisher
from trollsift import Parser, globify

from cspp_runner.config import read_config
from cspp_runner.constants import PLATFORM_LONGNAMES, PLATFORM_SHORTNAMES


LOG = logging.getLogger(__name__)


class CsppAtmsProcessor:
    """Run one CSPP ATMS command without blocking on full output pipes."""

    def __init__(self, command, options, timeout=1800):
        """Initialize the class."""
        self.command = command
        self.options = list(options)
        self.timeout = float(timeout)
        if self.timeout <= 0:
            raise ValueError("ATMS CSPP timeout must be greater than zero")
        self._process = None

    def process(self, message):
        """Process an RDR collection and return the work directory, or None."""
        collection = message.data.get("collection")
        if not collection:
            LOG.warning("ATMS processing requires an RDR collection message")
            return None

        rdr_files = get_filelist_from_collection(collection)
        workdir = os.environ.get("CSPP_WORKDIR")
        if not workdir:
            raise EnvironmentError("CSPP_WORKDIR is not set")

        parent = pathlib.Path(workdir)
        parent.mkdir(parents=True, exist_ok=True)
        workdir = pathlib.Path(tempfile.mkdtemp(dir=parent))
        env = os.environ.copy()
        env["CSPP_WORKDIR"] = str(workdir)
        cmd = [self.command, *self.options, *rdr_files]
        logfile = workdir / "atms_cspp.log"
        start = time.monotonic()
        LOG.info("Starting ATMS CSPP with %d RDR files in %s", len(rdr_files), workdir)
        LOG.debug("CSPP command: %s", cmd)
        try:
            # Writing to a file prevents stdout/stderr pipe-buffer deadlocks.
            with logfile.open("wb") as output:
                self._process = subprocess.Popen(
                    cmd, cwd=workdir, env=env, stdout=output,
                    stderr=subprocess.STDOUT, start_new_session=(os.name == "posix"),
                )
                try:
                    return_code = self._process.wait(timeout=self.timeout)
                except subprocess.TimeoutExpired as exc:
                    LOG.error("ATMS CSPP timed out after %.1f seconds; log: %s", self.timeout, logfile)
                    self.stop()
                    raise RuntimeError(f"ATMS CSPP timed out; see {logfile}") from exc
                finally:
                    self._process = None
        except OSError:
            LOG.exception("Unable to launch ATMS CSPP; work directory: %s", workdir)
            raise
        finally:
            LOG.info("ATMS CSPP elapsed time: %.1f seconds", time.monotonic() - start)

        if return_code:
            raise RuntimeError(f"ATMS CSPP returned exit code {return_code}; see {logfile}")
        LOG.info("ATMS CSPP finished successfully; log: %s", logfile)
        return str(workdir)

    def stop(self):
        """Terminate a running CSPP process and its subprocess group."""
        process = self._process
        if process is None or process.poll() is not None:
            return
        if os.name == "posix":
            os.killpg(process.pid, signal.SIGTERM)
        else:
            process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            if os.name == "posix":
                os.killpg(process.pid, signal.SIGKILL)
            else:
                process.kill()
            process.wait()


class AtmsSdrRunner:
    """Coordinate ATMS collection reception, CSPP processing and publication."""

    def __init__(self, configfile, listener=None, publisher=None, processor=None):
        """Initialize the class."""
        self.options = read_config(configfile)
        self.sdr_file_patterns = self.options["sdr_file_patterns"]
        self.sdr_home = self.options["level1_home"]
        self.input_topics = self.options["subscribe_topics"]
        self.output_topics = self.options["publish_topics"]
        self.processor = processor or CsppAtmsProcessor(
            self.options["atms_sdr_call"],
            self.options.get("atms_sdr_options", []),
            timeout=self.options.get("cspp_timeout_seconds", 1800),
        )
        self.listener = listener
        self.publisher = publisher
        self.running = False
        self._closed = False

    def run(self):
        """Run until stopped; propagate failures to the CLI entry point."""
        self.running = True
        try:
            self._start_communication()
            while self.running:
                try:
                    message = self.listener.output_queue.get(timeout=1)
                except Empty:
                    continue
                if message.type not in ("file", "collection", "dataset"):
                    LOG.debug("Ignoring unsupported message type %s", message.type)
                    continue
                self._process_message(message)
        finally:
            self.close()

    def _start_communication(self):
        LOG.info("Starting ATMS DR runner; subscribing to %s", self.input_topics)
        if self.listener is None:
            self.listener = ListenerContainer(topics=self.input_topics)
        if self.publisher is None:
            self.publisher = NoisyPublisher("atms-rdr2sdr-runner")
        self.publisher.start()

    def _process_message(self, message):
        if not message.data.get("collection"):
            LOG.debug("Ignoring ATMS message without RDR collection")
            return
        workdir = self.processor.process(message)
        if workdir is None:
            return
        files = get_filepaths(workdir, message.data, self.sdr_file_patterns)
        if not files:
            LOG.warning("No ATMS SDR files found in %s; nothing to publish", workdir)
            return
        destination_files = move_files_to_destination(files, self.sdr_file_patterns, self.sdr_home)
        orbit = _fix_orbit_number(destination_files, self.sdr_file_patterns)
        self._publish(destination_files, message, orbit)

    def _publish(self, files, input_message, orbit):
        for topic in self.output_topics:
            metadata = prepare_posttroll_message(input_message)
            metadata.update({
                "type": "HDF5", "format": "SDR", "data_processing_level": "1B",
                "dataset": [{"uri": str(f), "uid": os.path.basename(f)} for f in files],
                "orig_orbit_number": metadata.get("orbit_number"),
                "orbit_number": orbit,
            })
            outgoing = Message(topic, "dataset", metadata)
            LOG.info("Publishing ATMS SDR dataset with %d files to %s", len(files), topic)
            self.publisher.send(str(outgoing))

    def close(self):
        """Idempotently stop reception, CSPP, and publication."""
        if self._closed:
            return
        self._closed = True
        self.running = False
        self.processor.stop()
        if self.listener is not None:
            try:
                self.listener.stop()
            except Exception:
                LOG.exception("Failed stopping ATMS listener")
            self.listener = None
        if self.publisher is not None:
            try:
                self.publisher.stop()
            except Exception:
                LOG.exception("Failed stopping ATMS publisher")
            self.publisher = None


def run_atms_from_message(message, sdr_call, sdr_options, timeout=1800):
    """Compatibility helper for calling CSPP on one ATMS collection."""
    return CsppAtmsProcessor(sdr_call, sdr_options, timeout).process(message)


def get_filelist_from_collection(collection):
    """Return local filesystem paths from the input Posttroll collection."""
    return [urlparse(item["uri"]).path for item in collection]


def prepare_posttroll_message(input_msg):
    """Create the baseline output metadata from the RDR message."""
    metadata = input_msg.data.copy()
    for key in ("dataset", "collection", "uri", "uid", "format", "type"):
        metadata.pop(key, None)
    return metadata


def get_tb_files_pattern(patterns):
    """Return the SATMS filename pattern used to derive orbit and start time."""
    return next((pattern for pattern in patterns if pattern.startswith("SATMS")), None)


def _fix_orbit_number(files, patterns):
    """Read the orbit number from a produced SATMS filename."""
    pattern = get_tb_files_pattern(patterns)
    if not pattern:
        raise ValueError("No SATMS filename pattern configured")
    parser = Parser(pattern)
    orbits = []
    for filename in files:
        try:
            values = parser.parse(os.path.basename(filename))
        except ValueError:
            continue
        orbits.append(values["orbit"])
    if not orbits:
        raise ValueError("No SATMS SDR product found to determine orbit number")
    if len(set(orbits)) != 1:
        raise ValueError(f"Inconsistent ATMS orbit numbers: {orbits}")
    return orbits[0]


def create_subdir_from_filepaths(files, patterns, home):
    """Create the same platform/time/orbit directory as the operational runner."""
    pattern = get_tb_files_pattern(patterns)
    if not pattern:
        raise ValueError("No SATMS filename pattern configured")
    parser = Parser(pattern)
    records = []
    for file in files:
        try:
            records.append(parser.parse(os.path.basename(file)))
        except ValueError:
            continue
    if not records:
        raise ValueError("Cannot determine ATMS output directory without SATMS products")
    start = min(record["start_time"] for record in records)
    orbit = records[0]["orbit"]
    platform = PLATFORM_LONGNAMES[records[0]["platform_shortname"]]
    dirname = f"{platform.lower().replace('-', '')}_{start:%Y%m%d_%H%M}_{orbit:05d}"
    destination = pathlib.Path(home) / dirname
    destination.mkdir(parents=True, exist_ok=True)
    return destination


def move_files_to_destination(files, patterns, home):
    """Move generated SDR files to the orbit-specific output directory."""
    destination = create_subdir_from_filepaths(files, patterns, home)
    for filename in files:
        shutil.move(filename, destination)
    return sorted(glob(str(destination / "*")))


def get_filepaths(directory, msg_data, patterns):
    """Discover matching ATMS SDR products in the CSPP output directory."""
    platform = PLATFORM_SHORTNAMES[msg_data["platform_name"]]
    matched = []
    for pattern in patterns:
        wildcard = globify(pattern, {"platform_shortname": platform})
        matched.extend(glob(os.path.join(directory, wildcard)))
    return sorted(matched)
