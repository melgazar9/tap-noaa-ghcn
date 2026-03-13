"""NOAA Climate Data Online (CDO) tap class."""

from __future__ import annotations

import logging
from collections import deque
from threading import Lock

from singer_sdk import Tap
from singer_sdk import typing as th

from tap_noaa_ghcn.streams import (
    DataCategoriesStream,
    DataTypesStream,
    DatasetsStream,
    LocationCategoriesStream,
    LocationsStream,
    ObservationDataStream,
    StationsStream,
)

logger = logging.getLogger(__name__)


class TapNOAAGHCN(Tap):
    """Singer tap for NOAA Climate Data Online (CDO) Web Services API v2.

    Extracts historical weather observations from the Global Historical
    Climatology Network (GHCN) and related NOAA datasets.

    API docs: https://www.ncdc.noaa.gov/cdo-web/webservices/v2
    """

    name = "tap-noaa-ghcn"

    config_jsonschema = th.PropertiesList(
        th.Property(
            "token",
            th.StringType,
            required=True,
            secret=True,
            description="NOAA CDO API token (register at https://www.ncdc.noaa.gov/cdo-web/token)",
        ),
        th.Property(
            "api_url",
            th.StringType,
            default="https://www.ncei.noaa.gov/cdo-web/api/v2",
            description="NOAA CDO API base URL",
        ),
        th.Property(
            "datasets",
            th.ArrayType(th.StringType),
            default=["GHCND"],
            description=(
                "Which datasets to extract. ['*'] = all available. "
                "['GHCND', 'GSOM'] = specific datasets."
            ),
        ),
        th.Property(
            "station_ids",
            th.ArrayType(th.StringType),
            default=["*"],
            description=(
                "Which stations to extract. ['*'] = all stations. "
                "Specific: ['GHCND:USW00094728', 'GHCND:USW00014739']."
            ),
        ),
        th.Property(
            "location_ids",
            th.ArrayType(th.StringType),
            description="Filter stations by location (e.g., ['FIPS:37'] for North Carolina).",
        ),
        th.Property(
            "datatype_ids",
            th.ArrayType(th.StringType),
            default=["*"],
            description=(
                "Which data types to extract. ['*'] = all. "
                "['TMAX', 'TMIN', 'PRCP'] = specific types."
            ),
        ),
        th.Property(
            "start_date",
            th.DateType,
            default="1900-01-01",
            description="Earliest observation date to sync (YYYY-MM-DD)",
        ),
        th.Property(
            "end_date",
            th.DateType,
            description="Latest observation date (YYYY-MM-DD). Defaults to today.",
        ),
        th.Property(
            "units",
            th.StringType,
            default="metric",
            description="Unit system: 'metric' or 'standard'",
        ),
        th.Property(
            "convert_units",
            th.BooleanType,
            default=True,
            description=(
                "If true, convert raw values (tenths of °C -> °C, tenths of mm -> mm). "
                "If false, return raw integer values."
            ),
        ),
        th.Property(
            "parse_attributes",
            th.BooleanType,
            default=True,
            description=(
                "If true, parse the comma-separated attributes string into "
                "measurement_flag, quality_flag, source_flag, time_of_observation."
            ),
        ),
        th.Property(
            "max_requests_per_second",
            th.IntegerType,
            default=4,
            description="Max requests per second (NOAA limit is 5, default 4 for headroom)",
        ),
        th.Property(
            "daily_request_limit",
            th.IntegerType,
            default=9500,
            description="Stop before hitting NOAA's 10,000/day limit",
        ),
        th.Property(
            "page_size",
            th.IntegerType,
            default=1000,
            description="Records per page (NOAA max is 1000)",
        ),
        th.Property(
            "strict_mode",
            th.BooleanType,
            default=False,
            description="If true, fail on any non-retriable API error. If false, warn and skip.",
        ),
    ).to_dict()

    # ── Thread-Safe Caching ─────────────────────────────────────────────

    _cached_stations_list: list[dict] | None = None
    _stations_lock = Lock()

    _cached_datasets_list: list[dict] | None = None
    _datasets_lock = Lock()

    _cached_datatypes_list: list[dict] | None = None
    _datatypes_lock = Lock()

    def __init__(self, *args, **kwargs):
        # Shared rate limiter state — must be initialized BEFORE super().__init__()
        # because discover_streams() runs during parent init and creates stream instances
        self._shared_request_timestamps: deque = deque()
        self._shared_throttle_lock = Lock()
        super().__init__(*args, **kwargs)
        self._validate_tap_config()

    def _validate_tap_config(self) -> None:
        """Validate configuration at startup to catch misconfigurations early."""
        start_date = str(self.config.get("start_date", ""))[:10]
        end_date = str(self.config.get("end_date", ""))[:10]
        if start_date and end_date and start_date > end_date:
            raise ValueError(
                f"start_date ({start_date}) is after end_date ({end_date})."
            )

        units = self.config.get("units", "metric")
        if units not in ("metric", "standard"):
            raise ValueError(
                f"units must be 'metric' or 'standard', got '{units}'."
            )

    # ── Cached Resource Accessors ───────────────────────────────────────

    def get_cached_stations(self) -> list[dict]:
        """Return cached list of station dicts with id, name, mindate, maxdate, etc.

        Thread-safe. Fetches all stations from the API on first call (paginated).
        Filters by dataset and location if configured.
        """
        if self._cached_stations_list is None:
            with self._stations_lock:
                if self._cached_stations_list is None:
                    logger.info("Fetching and caching stations...")
                    stream = StationsStream(self)
                    stations = list(stream.get_records(context=None))
                    self._cached_stations_list = sorted(stations, key=lambda s: s.get("id", ""))
                    logger.info("Cached %d stations.", len(self._cached_stations_list))
        return self._cached_stations_list

    def get_cached_datasets(self) -> list[dict]:
        """Return cached list of available datasets."""
        if self._cached_datasets_list is None:
            with self._datasets_lock:
                if self._cached_datasets_list is None:
                    logger.info("Fetching and caching datasets...")
                    stream = DatasetsStream(self)
                    self._cached_datasets_list = list(stream.get_records(context=None))
                    logger.info("Cached %d datasets.", len(self._cached_datasets_list))
        return self._cached_datasets_list

    def get_cached_datatypes(self) -> list[dict]:
        """Return cached list of available data types."""
        if self._cached_datatypes_list is None:
            with self._datatypes_lock:
                if self._cached_datatypes_list is None:
                    logger.info("Fetching and caching data types...")
                    stream = DataTypesStream(self)
                    self._cached_datatypes_list = list(stream.get_records(context=None))
                    logger.info("Cached %d data types.", len(self._cached_datatypes_list))
        return self._cached_datatypes_list

    # ── Stream Discovery ────────────────────────────────────────────────

    def discover_streams(self) -> list:
        """Return all available streams for NOAA CDO API v2."""
        return [
            # Metadata streams
            DatasetsStream(self),
            DataCategoriesStream(self),
            DataTypesStream(self),
            LocationCategoriesStream(self),
            LocationsStream(self),
            StationsStream(self),
            # Main data stream
            ObservationDataStream(self),
        ]


if __name__ == "__main__":
    TapNOAAGHCN.cli()
