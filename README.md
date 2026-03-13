# tap-noaa-ghcn

`tap-noaa-ghcn` is a Singer tap for the [NOAA Climate Data Online (CDO) API v2](https://www.ncdc.noaa.gov/cdo-web/webservices/v2), built with the [Meltano Singer SDK](https://sdk.meltano.com).

It extracts historical weather observations from the Global Historical Climatology Network (GHCN) and related NOAA datasets.

## Available Streams

| Stream | Description |
|--------|-------------|
| `datasets` | Available NOAA datasets (GHCND, GSOM, etc.) |
| `data_categories` | Categories of data types |
| `data_types` | Individual data type definitions (TMAX, TMIN, PRCP, etc.) |
| `location_categories` | Location category metadata |
| `locations` | Geographic locations (countries, states, etc.) |
| `stations` | Weather station metadata |
| `observation_data` | Actual weather observations (the main data stream) |

## Installation

Install from GitHub:

```bash
uv tool install git+https://github.com/melgazar9/tap-noaa-ghcn.git@main
```

## Configuration

### Prerequisites

Register for a free API token at https://www.ncdc.noaa.gov/cdo-web/token

### Settings

| Setting | Required | Default | Description |
|---------|----------|---------|-------------|
| `token` | Yes | — | NOAA CDO API token |
| `api_url` | No | `https://www.ncei.noaa.gov/cdo-web/api/v2` | API base URL |
| `datasets` | No | `["GHCND"]` | Datasets to extract. `["*"]` = all available |
| `station_ids` | No | `["*"]` | Stations to extract. `["*"]` = all stations |
| `location_ids` | No | — | Filter stations by location (e.g., `["FIPS:37"]` for North Carolina) |
| `datatype_ids` | No | `["*"]` | Data types to extract. `["*"]` = all |
| `start_date` | No | `1900-01-01` | Earliest observation date (YYYY-MM-DD) |
| `end_date` | No | today | Latest observation date (YYYY-MM-DD) |
| `units` | No | `metric` | Unit system: `metric` or `standard` |
| `convert_units` | No | `true` | Convert raw values (tenths of °C to °C, etc.) |
| `parse_attributes` | No | `true` | Parse attributes string into measurement_flag, quality_flag, source_flag, time_of_observation |
| `max_requests_per_second` | No | `4` | Max requests/sec (NOAA limit is 5) |
| `daily_request_limit` | No | `9500` | Stop before hitting NOAA's 10,000/day limit |
| `page_size` | No | `1000` | Records per page (NOAA max is 1000) |
| `strict_mode` | No | `false` | If true, fail on any non-retriable API error |

### Configure using environment variables

This tap will automatically import environment variables from the working directory's `.env` file when `--config=ENV` is provided.

```bash
# .env
NOAA_CDO_TOKEN=your_token_here
```

### Example config.json

```json
{
  "token": "your_token_here",
  "datasets": ["GHCND"],
  "station_ids": ["GHCND:USW00094728"],
  "datatype_ids": ["TMAX", "TMIN", "PRCP"],
  "start_date": "2020-01-01",
  "units": "metric"
}
```

## Usage

### Executing the Tap Directly

```bash
tap-noaa-ghcn --version
tap-noaa-ghcn --help
tap-noaa-ghcn --config config.json --discover > ./catalog.json
tap-noaa-ghcn --config config.json
```

### With Meltano

```bash
# Install meltano
uv tool install meltano

# Test invocation
meltano invoke tap-noaa-ghcn --version

# Run a test EL pipeline
meltano run tap-noaa-ghcn target-jsonl
```

## Developer Resources

### Setup

Prerequisites: Python 3.10+, [uv](https://docs.astral.sh/uv/)

```bash
uv sync
```

### Tests

```bash
uv run pytest
```

### SDK Dev Guide

See the [dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more on building taps and targets with the Singer SDK.
