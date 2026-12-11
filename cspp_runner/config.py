# Copyright (c) 2023, 2026 Pytroll developers
"""Read the ATMS YAML configuration."""

import yaml


def read_config(path):
    """Load a mapping from a trusted local configuration file."""
    with open(path, encoding="utf-8") as handle:
        config = yaml.safe_load(handle)
    if not isinstance(config, dict):
        raise ValueError("ATMS configuration must be a YAML mapping")
    return config
