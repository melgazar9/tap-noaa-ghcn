"""Tests for tap-noaa-ghcn."""

from __future__ import annotations

from tap_noaa_ghcn.helpers import convert_value, parse_attributes
from tap_noaa_ghcn.tap import TapNOAAGHCN


def test_tap_discover():
    """Test that tap can be instantiated and discovers streams."""
    config = {
        "token": "test_token",
        "datasets": ["GHCND"],
        "station_ids": ["GHCND:USW00094728"],
        "start_date": "2024-01-01",
    }
    tap = TapNOAAGHCN(config=config)
    catalog = tap.catalog_dict
    stream_names = {s["stream"] for s in catalog["streams"]}

    expected_streams = {
        "datasets",
        "data_categories",
        "data_types",
        "location_categories",
        "locations",
        "stations",
        "observation_data",
    }
    assert expected_streams == stream_names


def test_parse_attributes_full():
    """Test parsing a complete NOAA attributes string."""
    result = parse_attributes("T,,S,0700")
    assert result == {
        "measurement_flag": "T",
        "quality_flag": None,
        "source_flag": "S",
        "time_of_observation": "0700",
    }


def test_parse_attributes_empty():
    """Test parsing empty/None attributes."""
    result = parse_attributes(None)
    assert result == {
        "measurement_flag": None,
        "quality_flag": None,
        "source_flag": None,
        "time_of_observation": None,
    }

    result2 = parse_attributes("")
    assert result2 == result


def test_convert_value_temperature():
    """Test temperature conversion from tenths of °C to °C."""
    assert convert_value(256, "TMAX") == 25.6
    assert convert_value(-50, "TMIN") == -5.0
    assert convert_value(0, "TAVG") == 0.0
    assert convert_value(None, "TMAX") is None


def test_convert_value_precipitation():
    """Test precipitation conversion from tenths of mm to mm."""
    assert convert_value(152, "PRCP") == 15.2
    assert convert_value(0, "PRCP") == 0.0


def test_convert_value_wind():
    """Test wind speed conversion from tenths of m/s to m/s."""
    assert convert_value(45, "AWND") == 4.5


def test_convert_value_snow_no_conversion():
    """Test snow values are not divided (already in mm)."""
    assert convert_value(100, "SNOW") == 100.0
    assert convert_value(250, "SNWD") == 250.0
