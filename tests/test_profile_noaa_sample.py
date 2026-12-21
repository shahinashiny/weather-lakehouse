from datetime import date

import pytest

from scripts.profile_noaa_sample import (
    complete_lines_from_range,
    convert_measurement,
    parse_observation_row,
    sample_ranges,
)


def test_parse_noaa_observation_row():
    record = parse_observation_row(
        ["USW00094728", "20250101", "TMAX", "250", "", "", "0", "0700"]
    )
    assert record["station_id"] == "USW00094728"
    assert record["observation_date"] == date(2025, 1, 1)
    assert record["element"] == "TMAX"
    assert record["data_value"] == 250
    assert record["q_flag"] == ""


def test_parse_rejects_malformed_station_id():
    with pytest.raises(ValueError, match="invalid_station_id"):
        parse_observation_row(["BAD", "20250101", "TMAX", "250", "", "", "0", ""])


def test_parse_rejects_invalid_date():
    with pytest.raises(ValueError):
        parse_observation_row(["USW00094728", "20251340", "TMAX", "250", "", "", "0", ""])


@pytest.mark.parametrize(
    ("element", "raw", "expected"),
    [
        ("TMAX", 257, 25.7),
        ("TMIN", -35, -3.5),
        ("PRCP", 12, 1.2),
        ("SNOW", 42, 42.0),
        ("SNWD", 9, 9.0),
        ("TMAX", -9999, None),
        ("PRCP", None, None),
    ],
)
def test_measurement_unit_conversion(element, raw, expected):
    assert convert_measurement(element, raw) == expected


def test_sample_ranges_are_spread_across_the_object():
    ranges = sample_ranges(1000, 100, 5)
    assert len(ranges) == 5
    assert ranges[0] == (0, 99)
    assert ranges[-1] == (900, 999)
    assert all(ranges[i][1] < ranges[i + 1][0] for i in range(len(ranges) - 1))


def test_complete_line_parser_skips_partial_range_edges():
    payload = b"PARTIAL-START\nUSW00000001,20250101,TMAX,10,,,,\nTRAILING-PART"
    lines = complete_lines_from_range(payload, 100, 150, 1000)
    assert lines == ["USW00000001,20250101,TMAX,10,,,,"]
