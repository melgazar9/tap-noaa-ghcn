# Prompt: Build `tap-noaa-ghcn` — A Singer Tap for NOAA Climate Data Online (CDO) Web Services

## Goal
Build a production-grade Singer tap (Meltano SDK) that extracts ALL available data from the NOAA Climate Data Online (CDO) Web Services API v2 (`https://www.ncei.noaa.gov/cdo-web/api/v2/`). This API provides access to historical weather observations from the Global Historical Climatology Network (GHCN) and other NOAA datasets. The tap must pull data as far back as the API allows (some stations go back to the 1700s), output Singer-formatted JSONL records, and handle all edge cases.

This is an extractor ONLY — no loader logic.

---

## Reference Codebases (MUST study these first)

Before writing any code, read and understand these existing taps to match their patterns:

1. **tap-fred** at `~/code/github/personal/tap-fred/` — Most similar architecture. Study:
   - `tap_fred/tap.py` — Config schema, thread-safe caching, wildcard "*" discovery
   - `tap_fred/client.py` — Base stream hierarchy, `_make_request()` with backoff, `_throttle()` rate limiter, `_safe_partition_extraction()`, pagination, `post_process()`
   - `tap_fred/helpers.py` — Key cleaning utilities
   - `tap_fred/streams/` — Stream organization by endpoint category

2. **tap-fmp** at `~/code/github/personal/tap-fmp/` — Study:
   - `tap_fmp/client.py` — Pagination handling, time slicing for large datasets
   - `tap_fmp/mixins.py` — Config mixins

3. **tap-massive** at `~/code/github/personal/tap-massive/` — Study:
   - `tap_massive/client.py` — `paginate_records()`, `_check_missing_fields()`, error handling patterns

**Match these patterns exactly.** Same libraries, same class hierarchy style, same error handling.

---

## NOAA CDO API v2 Documentation

### Base URL
```
https://www.ncei.noaa.gov/cdo-web/api/v2/
```

### Authentication
- Free token required — register at https://www.ncdc.noaa.gov/cdo-web/token
- Passed as HTTP header: `token: YOUR_TOKEN`
- NOT as a query parameter (unlike EIA/FRED)

### Rate Limits (CRITICAL — strictly enforced)
- **5 requests per second** (hard limit)
- **10,000 requests per day** (hard limit)
- Exceeding limits returns HTTP 429
- Implement: max 4 requests per 1-second sliding window (leave 1 req/sec headroom). Enforce minimum 0.25 seconds between consecutive requests.
- Track daily request count — stop and warn if approaching 10,000

### Endpoints

**1. Datasets** — What datasets are available
```
GET /v2/datasets
GET /v2/datasets/{datasetid}
```
Key datasets:
- `GHCND` — Global Historical Climatology Network Daily (THIS IS THE PRIMARY ONE)
- `GSOM` — Global Summary of the Month
- `GSOY` — Global Summary of the Year
- `NORMAL_DLY` — Climate Normals Daily (1991-2020)
- `NORMAL_MLY` — Climate Normals Monthly
- `NORMAL_ANN` — Climate Normals Annual
- `PRECIP_15` — 15-minute precipitation
- `PRECIP_HLY` — Hourly precipitation

**2. Data Categories** — Types of data available
```
GET /v2/datacategories
GET /v2/datacategories/{datacategoryid}
```

**3. Data Types** — Specific measurement types
```
GET /v2/datatypes
GET /v2/datatypes/{datatypeid}
```
Key types for weather trading:
- `TMAX` — Maximum temperature
- `TMIN` — Minimum temperature
- `TAVG` — Average temperature (not available at all stations)
- `PRCP` — Precipitation
- `SNOW` — Snowfall
- `SNWD` — Snow depth
- `AWND` — Average wind speed
- `WSF2` — Fastest 2-minute wind speed
- `RHAV` — Average relative humidity

**4. Location Categories** — Types of locations
```
GET /v2/locationcategories
```

**5. Locations** — Geographic locations
```
GET /v2/locations
GET /v2/locations/{locationid}
```

**6. Stations** — Weather stations
```
GET /v2/stations
GET /v2/stations/{stationid}
```
- ~100,000+ stations globally
- Each station has: id, name, latitude, longitude, elevation, mindate, maxdate, datacoverage
- Filter by dataset, location, datatype, extent (bounding box)

**7. Data** — THE MAIN ENDPOINT — actual observations
```
GET /v2/data
```
Required parameters:
- `datasetid` — Which dataset (e.g., "GHCND")
- `startdate` — Start date (YYYY-MM-DD)
- `enddate` — End date (YYYY-MM-DD)

Optional parameters:
- `datatypeid` — Filter by data type (e.g., "TMAX,TMIN,PRCP")
- `locationid` — Filter by location
- `stationid` — Filter by station
- `units` — "standard" or "metric" (default: standard)
- `limit` — Records per page (max 1000)
- `offset` — Pagination offset (1-based!)
- `sortfield` — Sort by "id", "name", "mindate", "maxdate", "datacoverage"
- `sortorder` — "asc" or "desc"
- `includemetadata` — Include metadata in response (default: true)

**CRITICAL CONSTRAINT:** The data endpoint has a **1-year maximum date range** per request. If you request more than 1 year, you get HTTP 400. You MUST chunk requests into 1-year windows.

### Response Format
```json
{
  "metadata": {
    "resultset": {
      "offset": 1,
      "count": 25,
      "limit": 25
    }
  },
  "results": [
    {
      "date": "2024-01-15T00:00:00",
      "datatype": "TMAX",
      "station": "GHCND:USW00094728",
      "attributes": ",,S,0700",
      "value": 44
    }
  ]
}
```

**Value units:**
- Temperature: tenths of degrees Celsius (divide by 10 to get °C)
- Precipitation: tenths of mm
- Snow: mm
- Wind: tenths of m/s

### Important Data Quality Notes
- `attributes` field contains quality flags: position 3 is the quality flag
  - Blank or space = passed all checks
  - `D` = failed duplicate check
  - `G` = failed gap check
  - `I` = failed internal consistency check
  - `K` = failed streak/frequent-value check
  - `L` = failed check on length of multiday period
  - `M` = failed megaconsistency check (not currently used)
  - `N` = failed naught check (value=0 but unlikely)
  - `O` = failed climatological outlier check
  - `R` = failed lagged range check
  - `S` = failed spatial consistency check
  - `T` = failed temporal consistency check
  - `W` = temperature too warm for snow check
  - `X` = failed bounds check
- Parse and include quality flags as separate fields
- The `measurement_flag`, `quality_flag`, `source_flag`, `time_of_observation` are encoded in the `attributes` string (comma-separated)

---

## Directory Structure

```
tap-noaa-ghcn/
├── tap_noaa_ghcn/
│   ├── __init__.py
│   ├── __main__.py           # TapNOAAGHCN.cli()
│   ├── tap.py                # Main Tap class, config, stream registration, station caching
│   ├── client.py             # NOAAStream base class, request handling, pagination, rate limiting
│   ├── helpers.py            # Key cleaning, attribute parsing, unit conversion
│   └── streams/
│       ├── __init__.py
│       ├── metadata_streams.py   # Datasets, categories, types, locations, stations
│       └── data_streams.py       # Actual observation data
├── tests/
│   ├── __init__.py
│   └── test_core.py
├── pyproject.toml
├── meltano.yml
└── README.md
```

---

## Implementation Requirements

### 1. Tap Class (`tap.py`)

```python
class TapNOAAGHCN(Tap):
    name = "tap-noaa-ghcn"
```

**Config Properties:**
- `token` (StringType, required, secret) — NOAA CDO API token
- `api_url` (StringType, default "https://www.ncei.noaa.gov/cdo-web/api/v2") — Base URL
- `datasets` (ArrayType(StringType), default ["GHCND"]) — Which datasets. `["*"]` = all. `["GHCND", "GSOM"]` = specific ones.
- `station_ids` (ArrayType(StringType), default ["*"]) — Which stations. `["*"]` = all stations for the configured datasets/locations. Specific: `["GHCND:USW00094728", "GHCND:USW00014739"]`.
- `location_ids` (ArrayType(StringType), optional) — Filter stations by location. E.g., `["FIPS:37"]` for North Carolina. If omitted, all locations.
- `datatype_ids` (ArrayType(StringType), default ["*"]) — Which data types. `["*"]` = all. `["TMAX", "TMIN", "PRCP"]` = specific.
- `start_date` (DateType, default "1900-01-01") — Earliest observation date
- `end_date` (DateType, optional) — Latest date. If omitted, today.
- `units` (StringType, default "metric") — "metric" or "standard"
- `convert_units` (BooleanType, default True) — If True, convert raw values (tenths of °C → °C, tenths of mm → mm). If False, return raw integer values.
- `parse_attributes` (BooleanType, default True) — If True, parse the `attributes` comma-separated string into separate fields (measurement_flag, quality_flag, source_flag, time_of_observation)
- `max_requests_per_second` (IntegerType, default 4) — Stay under 5/sec limit
- `daily_request_limit` (IntegerType, default 9500) — Stop before hitting 10,000 day limit
- `page_size` (IntegerType, default 1000) — Records per page (API max is 1000)
- `strict_mode` (BooleanType, default False)

**Thread-Safe Caching:**
- `get_cached_datasets()` — Fetch all available datasets. Simple list, small.
- `get_cached_stations()` — This is the big one. ~100K+ stations. Fetch paginated, cache. Filter by dataset/location if configured. Return `[{"id": "GHCND:USW00094728", "name": "...", "mindate": "1948-01-01", "maxdate": "2024-12-31", ...}]`
- `get_cached_datatypes()` — All available data types. Small list.

### 2. Base Stream Class (`client.py`)

**`NOAAStream(RESTStream, ABC)`:**

```python
class NOAAStream(RESTStream, ABC):
    url_base = "https://www.ncei.noaa.gov/cdo-web/api/v2"
    records_jsonpath = "$.results[*]"
```

**Authentication — HEADER-based, not query param:**
```python
@property
def authenticator(self):
    return None  # We handle auth manually

@property
def http_headers(self):
    return {"token": self.config["token"]}
```

**Rate Limiting (CRITICAL — 5/sec, 10K/day):**
- Implement a TWO-TIER rate limiter:
  1. Per-second: max 4 requests per 1-second sliding window
  2. Per-day: track total requests. If approaching `daily_request_limit`, log ERROR and stop gracefully.
- Use the same pattern as tap-fred's `_throttle()` but with a 1-second window instead of 60-second.
- Add jitter: `random.uniform(0.05, 0.15)` seconds

**Pagination:**
- NOAA uses 1-based offset (unlike most APIs that are 0-based!)
- Max 1000 records per page
- Response metadata tells you total count:
  ```json
  {"metadata": {"resultset": {"offset": 1, "count": 25, "limit": 1000}}}
  ```
- Loop: `offset = 1`, then `offset += limit` until `offset > count`

**Request with Retry:**
```python
@backoff.on_exception(backoff.expo, (RequestException,), max_tries=5, max_time=120,
                      giveup=lambda e: hasattr(e, 'response') and e.response and
                      e.response.status_code in (400, 401, 403, 404))
def _make_request(self, url, params):
    self._throttle()
    self._increment_daily_counter()
    response = self.requests_session.get(url, params=params, headers=self.http_headers, timeout=(20, 60))
    response.raise_for_status()
    return response.json()
```

### 3. Streams

**Stream 1: `DatasetsStream`** — Available datasets
- Path: `/v2/datasets`
- Simple paginated list
- Schema: id, name, mindate, maxdate, datacoverage, uid
- Small — usually <20 records

**Stream 2: `DataCategoriesStream`** — Data categories
- Path: `/v2/datacategories`
- Simple paginated list
- Schema: id, name

**Stream 3: `DataTypesStream`** — Measurement types
- Path: `/v2/datatypes`
- Paginated, filtered by dataset if configured
- Schema: id, name, datacoverage, mindate, maxdate

**Stream 4: `LocationCategoriesStream`** — Location category types
- Path: `/v2/locationcategories`
- Small list
- Schema: id, name

**Stream 5: `LocationsStream`** — Geographic locations
- Path: `/v2/locations`
- Partitioned by dataset (if multiple datasets configured)
- Schema: id, name, datacoverage, mindate, maxdate

**Stream 6: `StationsStream`** — Weather stations
- Path: `/v2/stations`
- Partitioned by dataset
- Can filter by location, extent (bounding box)
- Schema: id, name, latitude, longitude, elevation, mindate, maxdate, datacoverage, elevationUnit
- **This will be large** (~100K+ stations for GHCND). Paginate carefully.
- Primary keys: `["id"]`

**Stream 7: `DataStream`** — THE MAIN STREAM — actual weather observations
- Path: `/v2/data`
- **Partitioned by: station_id**
- **Time-chunked: 1-year windows** (API hard limit)
- For each station:
  - Get station's mindate and maxdate (from cached stations)
  - Respect config start_date / end_date
  - Generate year-by-year windows: `[("2020-01-01","2020-12-31"), ("2021-01-01","2021-12-31"), ...]`
  - For each window, paginate through all records
- Primary keys: `["station", "date", "datatype"]`
- Replication key: `"date"` — for incremental sync
- Schema:
  ```python
  schema = th.PropertiesList(
      th.Property("date", th.DateTimeType, required=True),
      th.Property("datatype", th.StringType, required=True),
      th.Property("station", th.StringType, required=True),
      th.Property("value", th.NumberType),              # Raw or converted
      th.Property("value_raw", th.IntegerType),          # Always raw integer
      th.Property("units", th.StringType),               # "°C", "mm", etc.
      th.Property("attributes", th.StringType),          # Raw attributes string
      th.Property("measurement_flag", th.StringType),    # Parsed from attributes
      th.Property("quality_flag", th.StringType),        # Parsed from attributes
      th.Property("source_flag", th.StringType),         # Parsed from attributes
      th.Property("time_of_observation", th.StringType), # Parsed from attributes
      th.Property("dataset_id", th.StringType),          # Added from context
  ).to_dict()
  ```

### 4. Helpers (`helpers.py`)

**`parse_attributes(attributes_str)`:**
The NOAA `attributes` field is comma-separated: `"measurement_flag,quality_flag,source_flag,time_of_observation"`
```python
def parse_attributes(attr_str: str) -> dict:
    """Parse NOAA attributes string into component flags."""
    if not attr_str:
        return {"measurement_flag": None, "quality_flag": None, "source_flag": None, "time_of_observation": None}
    parts = attr_str.split(",")
    return {
        "measurement_flag": parts[0].strip() if len(parts) > 0 and parts[0].strip() else None,
        "quality_flag": parts[1].strip() if len(parts) > 1 and parts[1].strip() else None,
        "source_flag": parts[2].strip() if len(parts) > 2 and parts[2].strip() else None,
        "time_of_observation": parts[3].strip() if len(parts) > 3 and parts[3].strip() else None,
    }
```

**`convert_value(value_raw, datatype)`:**
```python
def convert_value(value_raw: int | None, datatype: str) -> float | None:
    """Convert raw NOAA integer values to proper units."""
    if value_raw is None:
        return None
    # Temperature types: stored as tenths of °C
    if datatype in ("TMAX", "TMIN", "TAVG", "TOBS"):
        return value_raw / 10.0
    # Precipitation: tenths of mm
    if datatype in ("PRCP",):
        return value_raw / 10.0
    # Wind speed: tenths of m/s
    if datatype in ("AWND", "WSF2", "WSF5", "WSFG", "WSFI"):
        return value_raw / 10.0
    # Snow, snow depth: mm (no conversion)
    return float(value_raw)
```

**`clean_json_keys(data)`** — Copy from tap-fred pattern.

### 5. Critical Implementation Details

**Time Chunking for Data Endpoint:**
```python
def _generate_year_chunks(self, station_mindate: str, station_maxdate: str) -> list[tuple[str, str]]:
    """Generate (start, end) date pairs in 1-year windows."""
    cfg_start = self.config.get("start_date", "1900-01-01")
    cfg_end = self.config.get("end_date", datetime.today().strftime("%Y-%m-%d"))

    start = max(parse_date(station_mindate), parse_date(cfg_start))
    end = min(parse_date(station_maxdate), parse_date(cfg_end))

    chunks = []
    current = start
    while current <= end:
        chunk_end = min(current.replace(year=current.year + 1) - timedelta(days=1), end)
        chunks.append((current.strftime("%Y-%m-%d"), chunk_end.strftime("%Y-%m-%d")))
        current = chunk_end + timedelta(days=1)
    return chunks
```

**Daily Request Counter:**
```python
class NOAAStream(RESTStream, ABC):
    _daily_request_count = 0
    _daily_count_lock = threading.Lock()
    _daily_count_date = None

    def _increment_daily_counter(self):
        with self._daily_count_lock:
            today = datetime.today().date()
            if self._daily_count_date != today:
                NOAAStream._daily_request_count = 0
                NOAAStream._daily_count_date = today
            NOAAStream._daily_request_count += 1
            if NOAAStream._daily_request_count >= self.config.get("daily_request_limit", 9500):
                raise RuntimeError(
                    f"Approaching NOAA daily request limit ({NOAAStream._daily_request_count} requests today). "
                    f"Stopping to avoid ban. Resume tomorrow."
                )
```

**Station Partitioning Strategy:**
- If `station_ids: ["*"]`, use all cached stations (could be 100K+)
- For full backfill this is a MASSIVE job — potentially millions of API calls
- Log progress: "Processing station X of Y (Z%)"
- The tap should work correctly even if interrupted — incremental sync via replication_key means it resumes where it left off per station

### 6. Error Handling

- HTTP 400 "date range invalid" — Log and skip that year chunk (station may not have data for that period)
- HTTP 429 — Backoff will handle retry. Also increase throttle delay.
- HTTP 503 — Service temporarily unavailable. Retry with backoff.
- Empty results for a station/year — Normal. Log DEBUG and continue. Do NOT treat as error.
- Station with `datacoverage: 0` — Skip entirely, log INFO.

### 7. pyproject.toml

```toml
[project]
name = "tap-noaa-ghcn"
version = "0.0.1"
description = "Singer tap for NOAA Climate Data Online (CDO) Web Services - GHCN and related datasets"
requires-python = ">=3.10,<4.0"

dependencies = [
    "singer-sdk~=0.53.5",
    "requests~=2.32.3",
    "backoff>=2.2.1,<3.0.0",
]

[project.scripts]
tap-noaa-ghcn = "tap_noaa_ghcn.tap:TapNOAAGHCN.cli"

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"
```

### 8. meltano.yml

```yaml
version: 1
send_anonymous_usage_stats: false
project_id: "tap-noaa-ghcn"

plugins:
  extractors:
  - name: tap-noaa-ghcn
    namespace: tap_noaa_ghcn
    pip_url: -e .
    capabilities:
      - state
      - catalog
      - discover
      - about
      - stream-maps
    settings:
      - name: token
        kind: password
        sensitive: true
      - name: datasets
        kind: array
      - name: station_ids
        kind: array
      - name: location_ids
        kind: array
      - name: datatype_ids
        kind: array
      - name: start_date
        kind: date_iso8601
      - name: end_date
        kind: date_iso8601
      - name: units
        kind: string
      - name: convert_units
        kind: boolean
      - name: parse_attributes
        kind: boolean
      - name: max_requests_per_second
        kind: integer
      - name: daily_request_limit
        kind: integer
      - name: page_size
        kind: integer
      - name: strict_mode
        kind: boolean
    select:
      - datasets.*
      - data_categories.*
      - data_types.*
      - location_categories.*
      - locations.*
      - stations.*
      - data.*
    config:
      token: ${NOAA_CDO_TOKEN}
      datasets: ["GHCND"]
      station_ids: ["*"]
      datatype_ids: ["TMAX", "TMIN", "TAVG", "PRCP", "SNOW", "SNWD", "AWND"]
      start_date: "1900-01-01"
      units: "metric"
      convert_units: true
      parse_attributes: true
      max_requests_per_second: 4
      page_size: 1000

  loaders:
  - name: target-jsonl
    variant: andyh1203
    pip_url: target-jsonl
```

---

## Critical Rules

1. **ALL imports at top of file.** No inline imports ever.
2. **No silent failures.** Every skipped station/chunk must be logged.
3. **1-year max date range per /data request.** Violating this returns HTTP 400.
4. **1-based offset pagination.** NOT 0-based like most APIs.
5. **Header-based auth** (`token` header), NOT query parameter.
6. **Rate limit: 5/sec, 10K/day.** Enforce BOTH. Use 4/sec to leave headroom.
7. **Convert raw values.** Temperatures are in tenths of °C. Precipitation in tenths of mm.
8. **Parse attributes.** The quality flag tells you if data passed QA checks.
9. **Use UV** for all Python execution.
10. **Match existing tap patterns** from tap-fred, tap-fmp, tap-massive.
