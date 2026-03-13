"""Stream type classes for tap-noaa-ghcn."""

from tap_noaa_ghcn.streams.data_streams import ObservationDataStream
from tap_noaa_ghcn.streams.metadata_streams import (
    DataCategoriesStream,
    DataTypesStream,
    DatasetsStream,
    LocationCategoriesStream,
    LocationsStream,
    StationsStream,
)

__all__ = [
    "DatasetsStream",
    "DataCategoriesStream",
    "DataTypesStream",
    "LocationCategoriesStream",
    "LocationsStream",
    "StationsStream",
    "ObservationDataStream",
]
