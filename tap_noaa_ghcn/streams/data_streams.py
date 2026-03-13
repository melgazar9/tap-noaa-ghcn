"""Observation data stream for NOAA CDO API v2.

This is THE main stream — actual weather observations partitioned by station
and time-chunked into year-sized windows per NOAA API constraints.

Endpoint: GET /v2/data
Required params: datasetid, startdate, enddate
Response fields per NOAA docs: date, datatype, station, attributes, value
"""

from __future__ import annotations

import logging
import typing as t
from datetime import date

from singer_sdk import typing as th
from singer_sdk.helpers.types import Context

from tap_noaa_ghcn.client import NOAAStream

if t.TYPE_CHECKING:
    from tap_noaa_ghcn.tap import TapNOAAGHCN

from tap_noaa_ghcn.helpers import (
    convert_value,
    get_unit_label,
    max_date_range_years,
    parse_attributes,
)

logger = logging.getLogger(__name__)


class ObservationDataStream(NOAAStream):
    """Actual weather observation records partitioned by station and year-chunked.

    Primary keys: (station, date, datatype) uniquely identify each observation.
    Replication key: date — enables incremental sync per station partition.

    For each station, generates year-by-year API calls bounded by:
    - Station's own mindate/maxdate
    - Config start_date/end_date
    - Dataset-specific max date range (1 year for GHCND, 10 years for GSOM/GSOY)

    Schema matches NOAA CDO API v2 /data endpoint response fields plus
    derived fields from attribute parsing and unit conversion.
    """

    name = "observation_data"
    path = "/data"
    primary_keys = ("station", "date", "datatype")
    replication_key = "date"
    _resource_id_key = "station_id"

    schema = th.PropertiesList(
        th.Property("date", th.DateTimeType, required=True, description="Observation date/time (ISO 8601)"),
        th.Property("datatype", th.StringType, required=True, description="Measurement type (e.g., TMAX, TMIN, PRCP)"),
        th.Property("station", th.StringType, required=True, description="Station identifier (e.g., GHCND:USW00094728)"),
        th.Property("value", th.NumberType, description="Converted value in proper units (°C, mm, m/s)"),
        th.Property("value_raw", th.IntegerType, description="Raw integer value as returned by NOAA API"),
        th.Property("units", th.StringType, description="Unit label for the converted value"),
        th.Property("attributes", th.StringType, description="Raw NOAA attributes string (comma-separated flags)"),
        th.Property("measurement_flag", th.StringType, description="Measurement flag parsed from attributes"),
        th.Property("quality_flag", th.StringType, description="Quality control flag parsed from attributes"),
        th.Property("source_flag", th.StringType, description="Source flag parsed from attributes"),
        th.Property("time_of_observation", th.StringType, description="Time of observation parsed from attributes"),
        th.Property("dataset_id", th.StringType, description="Dataset identifier (e.g., GHCND)"),
    ).to_dict()

    @property
    def partitions(self) -> list[dict] | None:
        """Generate partitions from cached stations for parallel extraction."""
        tap: TapNOAAGHCN = self._tap  # type: ignore[assignment]
        cached_stations = tap.get_cached_stations()
        if not cached_stations:
            logger.warning("No stations found. Check dataset and location configuration.")
            return []

        station_ids_config = self.config.get("station_ids", ["*"])
        today_str = date.today().isoformat()

        partitions = []
        for station in cached_stations:
            station_id = station["id"]

            # Filter by configured station_ids (unless wildcard)
            if station_ids_config != ["*"] and station_id not in station_ids_config:
                continue

            # Skip stations with zero data coverage
            if station.get("datacoverage", 1) == 0:
                logger.info("Skipping station %s (datacoverage=0).", station_id)
                continue

            partitions.append({
                "station_id": station_id,
                "station_mindate": station.get("mindate", "1900-01-01"),
                "station_maxdate": station.get("maxdate", today_str),
            })

        logger.info("ObservationDataStream: %d station partitions to process.", len(partitions))
        return partitions

    def get_records(self, context: Context | None) -> t.Iterable[dict]:
        """Extract observation data for a single station across year-chunked windows."""
        if context is None:
            return

        station_id = context["station_id"]
        today_str = date.today().isoformat()
        station_mindate = context.get("station_mindate", "1900-01-01")
        station_maxdate = context.get("station_maxdate", today_str)

        # Determine effective date range (intersection of station range and config range)
        cfg_start = self.config.get("start_date", "1900-01-01")
        cfg_end = self.config.get("end_date", today_str)

        effective_start = max(station_mindate, str(cfg_start)[:10])
        effective_end = min(station_maxdate, str(cfg_end)[:10])

        if effective_start > effective_end:
            logger.debug(
                "Station %s: No date overlap (station: %s-%s, config: %s-%s). Skipping.",
                station_id, station_mindate, station_maxdate, cfg_start, cfg_end,
            )
            return

        # Determine dataset for max date range constraint
        datasets = self.config.get("datasets", ["GHCND"])
        dataset_id = datasets[0] if datasets and datasets != ["*"] else "GHCND"
        max_years = max_date_range_years(dataset_id)

        # Generate year-chunked windows
        chunks = self.generate_date_chunks(effective_start, effective_end, max_years)

        total_records = 0
        logger.info(
            "Station %s: Processing %d date chunks (%s to %s).",
            station_id, len(chunks), effective_start, effective_end,
        )

        for chunk_idx, (chunk_start, chunk_end) in enumerate(chunks):
            chunk_records = 0
            for record in self._fetch_chunk_records(station_id, dataset_id, chunk_start, chunk_end):
                yield record
                chunk_records += 1
                total_records += 1

            if chunk_records > 0:
                logger.debug(
                    "Station %s chunk %d/%d (%s to %s): %d records.",
                    station_id, chunk_idx + 1, len(chunks), chunk_start, chunk_end, chunk_records,
                )

        logger.info("Station %s: Total %d records extracted.", station_id, total_records)

    def _fetch_chunk_records(
        self,
        station_id: str,
        dataset_id: str,
        start_date: str,
        end_date: str,
    ) -> t.Iterable[dict]:
        """Fetch and paginate all records for a single station + date chunk."""
        url = self.get_url()
        offset = 1
        limit = self._page_size

        # Build datatype filter
        datatype_ids = self.config.get("datatype_ids", ["*"])
        convert_units = self.config.get("convert_units", True)
        do_parse_attributes = self.config.get("parse_attributes", True)

        # IMPORTANT: Do NOT pass 'units' to the API when convert_units=True.
        # The NOAA API stores values as raw integers (e.g., temperature in tenths of °C).
        # If we pass units=metric, the API converts them, and then our convert_value()
        # would double-convert. Instead, always fetch raw values and convert locally.
        # Only pass 'units' if convert_units=False and user wants the API to convert.
        api_units = None if convert_units else self.config.get("units", "metric")

        while True:
            params: dict[str, t.Any] = {
                "datasetid": dataset_id,
                "stationid": station_id,
                "startdate": start_date,
                "enddate": end_date,
                "limit": limit,
                "offset": offset,
            }
            if api_units:
                params["units"] = api_units

            if datatype_ids and datatype_ids != ["*"]:
                params["datatypeid"] = ",".join(datatype_ids)

            try:
                response_data = self._make_request(url, params)
            except Exception:
                logger.error(
                    "Station %s chunk %s-%s: Request failed at offset=%d.",
                    station_id, start_date, end_date, offset,
                )
                if self.config.get("strict_mode", False):
                    raise
                break

            if not response_data:
                break

            records = response_data.get("results", [])
            if not records:
                break

            metadata = response_data.get("metadata", {}).get("resultset", {})
            api_count = metadata.get("count", 0)

            page_yielded = 0
            for record in records:
                processed = self._process_observation_record(
                    record, dataset_id, convert_units, do_parse_attributes,
                )
                if processed is not None:
                    yield processed
                    page_yielded += 1

            if page_yielded == 0 or page_yielded < limit:
                break

            if api_count and offset + limit > api_count:
                break

            offset += limit

    def _process_observation_record(
        self,
        record: dict,
        dataset_id: str,
        convert_units: bool,
        do_parse_attributes: bool,
    ) -> dict | None:
        """Transform a raw NOAA observation record into the output schema."""
        datatype = record.get("datatype", "")
        value_raw = record.get("value")
        attributes_str = record.get("attributes", "")

        result: dict[str, t.Any] = {
            "date": record.get("date"),
            "datatype": datatype,
            "station": record.get("station"),
            "value_raw": int(value_raw) if value_raw is not None else None,
            "attributes": attributes_str,
            "dataset_id": dataset_id,
        }

        # Convert units if enabled
        if convert_units and value_raw is not None:
            result["value"] = convert_value(value_raw, datatype)
            result["units"] = get_unit_label(datatype)
        else:
            result["value"] = float(value_raw) if value_raw is not None else None
            result["units"] = "raw"

        # Parse attributes if enabled
        if do_parse_attributes:
            parsed = parse_attributes(attributes_str)
            result.update(parsed)
        else:
            result["measurement_flag"] = None
            result["quality_flag"] = None
            result["source_flag"] = None
            result["time_of_observation"] = None

        return result
