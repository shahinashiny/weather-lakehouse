from spark.jobs.glue_transform_weather import (
    invalid_measurement_reason,
    parse_country_line,
    parse_station_line,
    row_count_drop_exceeded,
    scale_measurement,
)


def test_temperature_and_precipitation_values_are_scaled_from_tenths():
    assert scale_measurement("TMAX", 257) == (25.7, "°C")
    assert scale_measurement("TMIN", -35) == (-3.5, "°C")
    assert scale_measurement("PRCP", 12) == (1.2, "mm")


def test_snow_values_are_already_whole_millimetres():
    assert scale_measurement("SNOW", 42) == (42.0, "mm")
    assert scale_measurement("SNWD", 9) == (9.0, "mm")


def test_missing_sentinel_becomes_null():
    assert scale_measurement("TMAX", -9999) == (None, "°C")


def test_implausible_measurements_are_flagged():
    assert invalid_measurement_reason("TMAX", 61.0) == "implausible_temperature"
    assert invalid_measurement_reason("PRCP", -0.1) == "negative_precipitation_or_snow"
    assert invalid_measurement_reason("SNOW", 0.0) is None


def test_fixed_width_station_parser():
    chars = [" "] * 85
    chars[0:11] = list("CA001234567")
    chars[12:20] = list("  43.650")
    chars[21:30] = list("  -79.380")
    chars[31:37] = list("  173.")
    chars[38:40] = list("ON")
    chars[41:71] = list("TORONTO CITY CENTRE".ljust(30))
    parsed = parse_station_line("".join(chars))
    assert parsed["station_id"] == "CA001234567"
    assert parsed["country_code"] == "CA"
    assert parsed["state_code"] == "ON"
    assert parsed["latitude"] == 43.65
    assert parsed["longitude"] == -79.38


def test_fixed_width_country_parser():
    assert parse_country_line("CA  CANADA") == {"country_code": "CA", "country_name": "CANADA"}


def test_row_count_drop_guard_only_fails_beyond_configured_threshold():
    assert row_count_drop_exceeded(1000, 699, 0.30) is True
    assert row_count_drop_exceeded(1000, 700, 0.30) is False
    assert row_count_drop_exceeded(0, 0, 0.30) is False
