# Copyright (c) 2023, 2026 Pytroll developers
"""Command-line entry point for direct-readout ATMS CSPP processing."""

import argparse
import logging
import logging.config
import signal

import yaml

from cspp_runner.atms_rdr2sdr_runner import AtmsSdrRunner

LOG = logging.getLogger(__name__)


def get_parser():
    """Parse and return the command line arguments."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-c", "--config-file", required=True, help="ATMS YAML configuration")
    parser.add_argument("-l", "--log-config", help="Optional logging YAML configuration")
    parser.add_argument("-v", "--verbose", action="count", default=0)
    return parser


def main():
    """Start the ATMS DR runner."""
    args = get_parser().parse_args()
    if args.log_config:
        with open(args.log_config, encoding="utf-8") as handle:
            logging.config.dictConfig(yaml.safe_load(handle))
    else:
        logging.basicConfig(level=[logging.WARNING, logging.INFO, logging.DEBUG][min(args.verbose, 2)])

    runner = AtmsSdrRunner(args.config_file)
    previous_handlers = {}
    for signum in (signal.SIGINT, signal.SIGTERM):
        previous_handlers[signum] = signal.getsignal(signum)
        signal.signal(signum, lambda _signum, _frame: runner.close())
    try:
        runner.run()
    except Exception:
        LOG.exception("ATMS RDR-to-SDR runner failed")
        return 1
    finally:
        runner.close()
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
