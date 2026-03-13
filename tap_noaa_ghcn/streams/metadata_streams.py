"""Metadata streams for NOAA CDO API v2 (datasets, categories, types, locations, stations).

All schemas match the official NOAA CDO API v2 documentation at:
https://www.ncdc.noaa.gov/cdo-web/webservices/v2
"""

from __future__ import annotations

import logging
import typing as t

from singer_sdk import typing as th
from singer_sdk.helpers.types import Context

from tap_noaa_ghcn.client import NOAAStream

logger = logging.getLogger(__name__)


class DatasetsStream(NOAAStream):
    """Available NOAA datasets (GHCND, GSOM, GSOY, NORMAL_DLY, etc.).

    Endpoint: GET /v2/datasets
    Response fields per NOAA docs: id, name, datacoverage, mindate, maxdate
    Typically < 20 records.
    """

    name = "datasets"
    path = "/datasets"
    primary_keys = ("id",)
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType, required=True, description="Dataset identifier (e.g., GHCND)"),
        th.Property("name", th.StringType, description="Human-readable dataset name"),
        th.Property("datacoverage", th.NumberType, description="Data coverage ratio (0-1)"),
        th.Property("mindate", th.StringType, description="Earliest available date (YYYY-MM-DD)"),
        th.Property("maxdate", th.StringType, description="Latest available date (YYYY-MM-DD)"),
        th.Property("uid", th.StringType, description="Unique identifier"),
    ).to_dict()


class DataCategoriesStream(NOAAStream):
    """Data categories available in NOAA CDO (e.g., TEMP, PRCP, WIND).

    Endpoint: GET /v2/datacategories
    Response fields per NOAA docs: id, name
    """

    name = "data_categories"
    path = "/datacategories"
    primary_keys = ("id",)
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType, required=True, description="Category identifier (e.g., TEMP)"),
        th.Property("name", th.StringType, description="Human-readable category name"),
    ).to_dict()

    def _build_query_params(self, context: Context | None) -> dict:
        """Optionally filter by configured datasets."""
        params: dict[str, t.Any] = {}
        datasets = self.config.get("datasets", [])
        if datasets and datasets != ["*"]:
            params["datasetid"] = datasets[0]
        return params


class DataTypesStream(NOAAStream):
    """Specific measurement types available (e.g., TMAX, TMIN, PRCP, SNOW).

    Endpoint: GET /v2/datatypes
    Response fields per NOAA docs: id, name, datacoverage, mindate, maxdate
    """

    name = "data_types"
    path = "/datatypes"
    primary_keys = ("id",)
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType, required=True, description="Data type identifier (e.g., TMAX)"),
        th.Property("name", th.StringType, description="Human-readable data type name"),
        th.Property("datacoverage", th.NumberType, description="Data coverage ratio (0-1)"),
        th.Property("mindate", th.StringType, description="Earliest available date (YYYY-MM-DD)"),
        th.Property("maxdate", th.StringType, description="Latest available date (YYYY-MM-DD)"),
    ).to_dict()

    def _build_query_params(self, context: Context | None) -> dict:
        """Optionally filter by configured datasets."""
        params: dict[str, t.Any] = {}
        datasets = self.config.get("datasets", [])
        if datasets and datasets != ["*"]:
            params["datasetid"] = datasets[0]
        return params


class LocationCategoriesStream(NOAAStream):
    """Location category types (e.g., CITY, CLIM_DIV, CLIM_REG, CNTRY, FIPS, ST, ZIP).

    Endpoint: GET /v2/locationcategories
    Response fields per NOAA docs: id, name
    Typically < 20 records.
    """

    name = "location_categories"
    path = "/locationcategories"
    primary_keys = ("id",)
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType, required=True, description="Location category identifier"),
        th.Property("name", th.StringType, description="Human-readable location category name"),
    ).to_dict()


class LocationsStream(NOAAStream):
    """Geographic locations (countries, states, cities, climate divisions).

    Endpoint: GET /v2/locations
    Response fields per NOAA docs: id, name, datacoverage, mindate, maxdate
    """

    name = "locations"
    path = "/locations"
    primary_keys = ("id",)
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType, required=True, description="Location identifier (e.g., FIPS:37)"),
        th.Property("name", th.StringType, description="Location name"),
        th.Property("datacoverage", th.NumberType, description="Data coverage ratio (0-1)"),
        th.Property("mindate", th.StringType, description="Earliest available date (YYYY-MM-DD)"),
        th.Property("maxdate", th.StringType, description="Latest available date (YYYY-MM-DD)"),
    ).to_dict()

    def _build_query_params(self, context: Context | None) -> dict:
        """Optionally filter by configured datasets and location categories."""
        params: dict[str, t.Any] = {}
        datasets = self.config.get("datasets", [])
        if datasets and datasets != ["*"]:
            params["datasetid"] = datasets[0]
        return params


class StationsStream(NOAAStream):
    """Weather stations with geographic coordinates and data coverage.

    Endpoint: GET /v2/stations
    Response fields per NOAA docs: id, name, datacoverage, mindate, maxdate,
        elevation, latitude, longitude
    ~100K+ stations for GHCND. Paginated carefully.
    """

    name = "stations"
    path = "/stations"
    primary_keys = ("id",)
    replication_key = None

    schema = th.PropertiesList(
        th.Property("id", th.StringType, required=True, description="Station identifier (e.g., GHCND:USW00094728)"),
        th.Property("name", th.StringType, description="Station name"),
        th.Property("datacoverage", th.NumberType, description="Data coverage ratio (0-1)"),
        th.Property("mindate", th.StringType, description="Earliest available date (YYYY-MM-DD)"),
        th.Property("maxdate", th.StringType, description="Latest available date (YYYY-MM-DD)"),
        th.Property("elevation", th.NumberType, description="Station elevation"),
        th.Property("elevation_unit", th.StringType, description="Elevation unit (e.g., METERS)"),
        th.Property("latitude", th.NumberType, description="Station latitude (decimal degrees)"),
        th.Property("longitude", th.NumberType, description="Station longitude (decimal degrees)"),
        th.Property("dataset_id", th.StringType, description="Dataset this station belongs to"),
    ).to_dict()

    def _build_query_params(self, context: Context | None) -> dict:
        """Filter stations by dataset and location if configured."""
        params: dict[str, t.Any] = {}
        datasets = self.config.get("datasets", [])
        if datasets and datasets != ["*"]:
            params["datasetid"] = datasets[0]
        location_ids = self.config.get("location_ids")
        if location_ids:
            params["locationid"] = location_ids[0]
        return params

    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        """Add dataset_id from config and normalize keys."""
        result = super().post_process(row, context)
        if result is None:
            return None

        # Add dataset context if not present
        datasets = self.config.get("datasets", [])
        if "dataset_id" not in result and datasets and datasets != ["*"]:
            result["dataset_id"] = datasets[0]

        return result
