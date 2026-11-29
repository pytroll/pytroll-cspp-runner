"""Regression tests for VIIRS platform mappings used by direct reception.

These names are passed between the RDR runner, pyorbital, and destination
folder creation.  NOAA-21 must never silently resolve to NOAA-20.
"""

from datetime import datetime

import pytest

from cspp_runner.post_cspp import PLATFORM_NAME, TLE_SATNAME, create_subdirname


@pytest.mark.parametrize(
    ('rdr_platform', 'expected_tle_name'),
    [
        ('npp', 'SUOMI NPP'),
        ('j01', 'NOAA-20'),
        ('j02', 'NOAA-21'),
        ('noaa20', 'NOAA-20'),
        ('noaa21', 'NOAA-21'),
    ],
)
def test_tle_satellite_names(rdr_platform, expected_tle_name):
    """Test the platform/satellite name for fetching TLEs."""
    assert TLE_SATNAME[rdr_platform] == expected_tle_name


@pytest.mark.parametrize(
    ('message_platform', 'expected_directory_prefix'),
    [
        ('Suomi-NPP', 'npp'),
        ('JPSS-1', 'noaa20'),
        ('NOAA-20', 'noaa20'),
        ('NOAA-21', 'noaa21'),
    ],
)
def test_satellite_name_used_for_output_directory(message_platform, expected_directory_prefix):
    """Test Satellite name used in output directory."""
    assert PLATFORM_NAME[message_platform] == expected_directory_prefix
    result = create_subdirname(
        datetime(2026, 11, 28, 13, 14, 59),
        platform_name=message_platform,
        orbit=20987,
    )
    assert result == f'{expected_directory_prefix}_20261128_1314_20987'


def test_noaa21_output_directory_with_seconds():
    """Test NOAA-21 output directory creation with seconds."""
    result = create_subdirname(
        datetime(2026, 11, 28, 13, 14, 59),
        platform_name='NOAA-21',
        orbit=20987,
        with_seconds=True,
    )
    assert result == 'noaa21_20261128_131459_20987'
