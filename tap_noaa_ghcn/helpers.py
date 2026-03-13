"""Helper functions for tap-noaa-ghcn."""

from __future__ import annotations

import re
import uuid


def to_snake_case(string: str) -> str:
    """Convert a camelCase or PascalCase string to snake_case."""
    if not string:
        return string
    string = re.sub(r"(?<!^)(?=[A-Z])", "_", string).lower()
    string = re.sub(r"[^a-zA-Z0-9_]", "_", string)
    string = re.sub(r"_+", "_", string)
    return string.strip("_")


def clean_json_keys(data):
    """Recursively convert all JSON keys to snake_case."""
    if isinstance(data, dict):
        return {to_snake_case(key): clean_json_keys(value) for key, value in data.items()}
    if isinstance(data, list):
        return [clean_json_keys(item) for item in data]
    return data


def generate_surrogate_key(data: dict, namespace=uuid.NAMESPACE_DNS) -> str:
    """Generate a UUID5 surrogate key from all record field values."""
    key_string = "|".join(str(data.get(f, "")) for f in sorted(data.keys()))
    return str(uuid.uuid5(namespace, key_string))


def parse_attributes(attr_str: str | None) -> dict:
    """Parse NOAA attributes string into component flags.

    The NOAA `attributes` field is comma-separated:
    measurement_flag, quality_flag, source_flag, time_of_observation

    Quality flag values (position 3):
        Blank/space = passed all checks
        D = failed duplicate check
        G = failed gap check
        I = failed internal consistency check
        K = failed streak/frequent-value check
        L = failed check on length of multiday period
        N = failed naught check (value=0 but unlikely)
        O = failed climatological outlier check
        R = failed lagged range check
        S = failed spatial consistency check
        T = failed temporal consistency check
        W = temperature too warm for snow check
        X = failed bounds check
    """
    if not attr_str:
        return {
            "measurement_flag": None,
            "quality_flag": None,
            "source_flag": None,
            "time_of_observation": None,
        }
    parts = attr_str.split(",")
    return {
        "measurement_flag": parts[0].strip() if len(parts) > 0 and parts[0].strip() else None,
        "quality_flag": parts[1].strip() if len(parts) > 1 and parts[1].strip() else None,
        "source_flag": parts[2].strip() if len(parts) > 2 and parts[2].strip() else None,
        "time_of_observation": parts[3].strip() if len(parts) > 3 and parts[3].strip() else None,
    }


# Data types where raw integer values represent tenths of the unit
_TENTHS_TEMPERATURE_TYPES = frozenset({"TMAX", "TMIN", "TAVG", "TOBS"})
_TENTHS_PRECIPITATION_TYPES = frozenset({"PRCP"})
_TENTHS_WIND_TYPES = frozenset({"AWND", "WSF2", "WSF5", "WSFG", "WSFI"})


def convert_value(value_raw: int | float | None, datatype: str) -> float | None:
    """Convert raw NOAA integer values to proper units.

    NOAA stores values as integers to avoid floating point issues:
    - Temperature: tenths of degrees Celsius -> degrees Celsius
    - Precipitation (PRCP): tenths of mm -> mm
    - Wind speed: tenths of m/s -> m/s
    - Snow, snow depth, and others: mm or raw (no conversion needed)
    """
    if value_raw is None:
        return None
    if datatype in _TENTHS_TEMPERATURE_TYPES:
        return value_raw / 10.0
    if datatype in _TENTHS_PRECIPITATION_TYPES:
        return value_raw / 10.0
    if datatype in _TENTHS_WIND_TYPES:
        return value_raw / 10.0
    return float(value_raw)


def get_unit_label(datatype: str) -> str:
    """Return the human-readable unit label for a NOAA data type."""
    if datatype in _TENTHS_TEMPERATURE_TYPES:
        return "°C"
    if datatype in _TENTHS_PRECIPITATION_TYPES:
        return "mm"
    if datatype in _TENTHS_WIND_TYPES:
        return "m/s"
    if datatype in {"SNOW", "SNWD"}:
        return "mm"
    return "raw"


def max_date_range_years(dataset_id: str) -> int:
    """Return the maximum date range in years for the NOAA data endpoint.

    Per NOAA CDO API v2 docs:
    - Annual and monthly datasets (GSOM, GSOY, NORMAL_MLY, NORMAL_ANN): 10-year max
    - All other datasets (GHCND, PRECIP_15, PRECIP_HLY, NORMAL_DLY, etc.): 1-year max
    """
    ten_year_datasets = frozenset({"GSOM", "GSOY", "NORMAL_MLY", "NORMAL_ANN"})
    if dataset_id.upper() in ten_year_datasets:
        return 10
    return 1
