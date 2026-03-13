"""REST client handling, including NOAAStream base class."""

from __future__ import annotations

import logging
import random
import re
import threading
import time
import typing as t
from abc import ABC
from datetime import date, datetime, timedelta

import backoff
import requests
from singer_sdk.helpers.types import Context
from singer_sdk.streams import RESTStream

from tap_noaa_ghcn.helpers import clean_json_keys, max_date_range_years

logger = logging.getLogger(__name__)


class NOAAStream(RESTStream, ABC):
    """Base stream class for all NOAA CDO API v2 endpoints.

    Handles:
    - Header-based token authentication (not query param)
    - Two-tier rate limiting (per-second + daily cap)
    - Offset-based pagination with metadata-driven page counts
    - Exponential backoff retry on transient errors
    - Consistent key normalization (snake_case)
    """

    records_jsonpath = "$.results[*]"
    rest_method = "GET"
    _paginate = True
    _resource_id_key: str | None = None

    def __init__(self, tap) -> None:
        super().__init__(tap)
        self._max_requests_per_second = int(self.config.get("max_requests_per_second", 4))
        self._min_interval = 1.0 / self._max_requests_per_second
        self._page_size = int(self.config.get("page_size", 1000))
        self._daily_request_limit = int(self.config.get("daily_request_limit", 9500))

        # Shared rate limiter state from tap instance
        self._throttle_lock = tap._shared_throttle_lock
        self._request_timestamps = tap._shared_request_timestamps
        self._skipped_partitions: list[dict] = []

    @property
    def url_base(self) -> str:
        """Return the NOAA CDO API base URL."""
        return self.config.get("api_url", "https://www.ncei.noaa.gov/cdo-web/api/v2")

    @property
    def authenticator(self):
        """NOAA uses header-based token auth, not SDK authenticator."""
        return None

    @property
    def http_headers(self) -> dict:
        """Return HTTP headers including NOAA token authentication."""
        return {"token": self.config["token"]}

    @staticmethod
    def _redact_token(msg: str) -> str:
        """Redact the NOAA token from log messages."""
        return re.sub(r"(token[=:]\s*)[^\s&,}]+", r"\1<REDACTED>", msg, flags=re.IGNORECASE)

    # ── Rate Limiting ───────────────────────────────────────────────────

    def _throttle(self) -> None:
        """Enforce per-second rate limiting using a 1-second sliding window.

        NOAA CDO API enforces 5 requests/second hard limit.
        Default config uses 4/sec to leave headroom.
        """
        with self._throttle_lock:
            now = time.time()
            window_start = now - 1.0

            while self._request_timestamps and self._request_timestamps[0] < window_start:
                self._request_timestamps.popleft()

            if len(self._request_timestamps) >= self._max_requests_per_second:
                oldest = self._request_timestamps[0]
                wait_time = oldest + 1.0 - now
                if wait_time > 0:
                    logger.info(
                        "Rate limit reached (%d/sec). Waiting %.2fs",
                        self._max_requests_per_second,
                        wait_time,
                    )
                    time.sleep(wait_time + random.uniform(0.05, 0.15))
                    now = time.time()

            if self._request_timestamps:
                last_request = self._request_timestamps[-1]
                min_wait = last_request + self._min_interval - now
                if min_wait > 0:
                    time.sleep(min_wait + random.uniform(0.01, 0.05))
                    now = time.time()

            self._request_timestamps.append(now)

    _daily_request_count = 0
    _daily_count_lock = threading.Lock()
    _daily_count_date: date | None = None

    def _increment_daily_counter(self) -> None:
        """Track daily request count and raise if approaching NOAA's 10K/day limit."""
        with NOAAStream._daily_count_lock:
            today = date.today()
            if NOAAStream._daily_count_date != today:
                NOAAStream._daily_request_count = 0
                NOAAStream._daily_count_date = today
            NOAAStream._daily_request_count += 1
            if NOAAStream._daily_request_count >= self._daily_request_limit:
                raise RuntimeError(
                    f"Approaching NOAA daily request limit "
                    f"({NOAAStream._daily_request_count} requests today). "
                    f"Stopping to avoid ban. Resume tomorrow."
                )

    # ── HTTP Request with Retry ─────────────────────────────────────────

    @backoff.on_exception(
        backoff.expo,
        (requests.exceptions.RequestException,),
        base=3,
        max_value=120,
        jitter=backoff.full_jitter,
        max_tries=5,
        max_time=300,
        giveup=lambda e: (
            isinstance(e, requests.exceptions.HTTPError)
            and e.response is not None
            and 400 <= e.response.status_code < 500
            and e.response.status_code != 429
        ),
        on_backoff=lambda details: logger.warning(
            "API request failed, retrying in %.1fs (attempt %d): %s",
            details["wait"],
            details["tries"],
            details["exception"],
        ),
    )
    def _make_request(self, url: str, params: dict) -> dict:
        """Execute a single API request with throttling, daily tracking, and retry."""
        logger.info("Stream %s: Requesting %s params=%s", self.name, url, params)

        try:
            self._throttle()
            self._increment_daily_counter()
            response = self.requests_session.get(
                url, params=params, headers=self.http_headers, timeout=(20, 60),
            )
            response.raise_for_status()
            return response.json()

        except requests.exceptions.HTTPError as e:
            if e.response is not None:
                status_code = e.response.status_code

                if status_code == 429:
                    logger.warning("Rate limited (429). Waiting 5s before retry.")
                    time.sleep(5)
                    raise

                if status_code >= 500:
                    logger.warning("Server error %d, will retry.", status_code)
                    raise

                response_body = e.response.text[:300] if e.response.text else "no body"
                logger.warning(
                    "Client error %d for %s: %s",
                    status_code, self._redact_token(url), response_body,
                )
                self._skipped_partitions.append({
                    "stream": self.name,
                    "url": url,
                    "status_code": status_code,
                    "body": response_body[:100],
                })
                if self.config.get("strict_mode", False):
                    raise
                return {}

            raise

        except (
            requests.exceptions.ReadTimeout,
            requests.exceptions.ConnectTimeout,
            requests.exceptions.Timeout,
        ):
            logger.warning("Request timeout for %s, will retry.", self._redact_token(url))
            raise

    # ── Pagination ──────────────────────────────────────────────────────

    def get_records(self, context: Context | None) -> t.Iterable[dict]:
        """Retrieve records with optional pagination and partition-safe extraction."""
        is_partition = (
            context
            and self._resource_id_key
            and self._resource_id_key in context
        )

        def extract_records():
            if self._paginate:
                yield from self._paginate_records(context)
            else:
                url = self.get_url(context)
                params = self._build_query_params(context)
                response_data = self._make_request(url, params)
                for record in response_data.get("results", []):
                    processed = self.post_process(record, context)
                    if processed is not None:
                        yield processed

        if is_partition and context is not None and self._resource_id_key is not None:
            resource_id = str(context.get(self._resource_id_key, ""))
            yield from self._safe_partition_extraction(
                extract_records(), resource_id, self._resource_id_key,
            )
        else:
            yield from extract_records()

    def _paginate_records(self, context: Context | None) -> t.Iterable[dict]:
        """Paginate through NOAA CDO API results using offset/limit.

        NOAA uses offset-based pagination. Response metadata contains
        total count, current offset, and limit.
        """
        url = self.get_url(context)
        offset = 1  # NOAA CDO API uses 1-based offset
        limit = self._page_size
        total_yielded = 0
        api_reported_count: int | None = None

        while True:
            params = self._build_query_params(context)
            params["limit"] = limit
            params["offset"] = offset

            try:
                response_data = self._make_request(url, params)
            except requests.exceptions.HTTPError:
                logger.error(
                    "Stream '%s': Page fetch failed at offset=%d. "
                    "Extracted %d records before failure.",
                    self.name, offset, total_yielded,
                )
                if self.config.get("strict_mode", False):
                    raise
                break

            if not response_data:
                break

            metadata = response_data.get("metadata", {}).get("resultset", {})
            if api_reported_count is None and metadata:
                api_reported_count = metadata.get("count")
                if api_reported_count is not None:
                    logger.info(
                        "Stream '%s': API reports %d total records.",
                        self.name, api_reported_count,
                    )

            records = response_data.get("results", [])
            page_yielded = 0
            for record in records:
                processed = self.post_process(record, context)
                if processed is not None:
                    yield processed
                    page_yielded += 1
            total_yielded += page_yielded

            if page_yielded == 0 or page_yielded < limit:
                break

            if api_reported_count is not None and total_yielded >= api_reported_count:
                break

            offset += limit

        self._log_pagination_completeness(total_yielded, api_reported_count)

    def _log_pagination_completeness(
        self, total_yielded: int, api_reported_count: int | None,
    ) -> None:
        """Compare extracted count against API-reported total."""
        if api_reported_count is None:
            return
        if total_yielded >= api_reported_count:
            logger.info(
                "Stream '%s': Pagination complete - %d/%d records.",
                self.name, total_yielded, api_reported_count,
            )
            return
        shortfall = api_reported_count - total_yielded
        pct = (shortfall / api_reported_count) * 100 if api_reported_count else 0
        logger.warning(
            "Stream '%s': Extracted %d/%d records (%d fewer, %.1f%% gap).",
            self.name, total_yielded, api_reported_count, shortfall, pct,
        )

    # ── Query Param Building ────────────────────────────────────────────

    def _build_query_params(self, context: Context | None) -> dict:
        """Build query parameters for the API request. Override in subclasses."""
        return {}

    def get_url(self, context: Context | None = None) -> str:
        """Return the full URL for this endpoint."""
        return f"{self.url_base}{self.path}"

    # ── Post Processing ─────────────────────────────────────────────────

    def post_process(self, row: dict, context: Context | None = None) -> dict | None:
        """Normalize API response keys to snake_case."""
        row = clean_json_keys(row)

        if context:
            for key, value in context.items():
                if value is not None and key not in row:
                    row[key] = value

        return row

    # ── Safe Partition Extraction ───────────────────────────────────────

    def _safe_partition_extraction(
        self, generator: t.Iterable[dict], resource_id: str, resource_id_key: str,
    ) -> t.Iterable[dict]:
        """Safely extract records from a partition, logging errors instead of failing."""
        try:
            yield from generator
        except requests.exceptions.HTTPError as e:
            status_code = (
                e.response.status_code
                if hasattr(e, "response") and e.response
                else "unknown"
            )
            logger.error(
                "Failed to extract %s=%s (HTTP %s). Skipping partition.",
                resource_id_key, resource_id, status_code,
            )
            self._skipped_partitions.append({
                "stream": self.name,
                "partition_key": resource_id_key,
                "partition_value": resource_id,
                "error": f"HTTP {status_code}",
            })
            if self.config.get("strict_mode", False):
                raise
        except RuntimeError:
            raise
        except Exception as e:
            logger.error(
                "Unexpected error extracting %s=%s: %s. Skipping partition.",
                resource_id_key, resource_id, type(e).__name__,
            )
            self._skipped_partitions.append({
                "stream": self.name,
                "partition_key": resource_id_key,
                "partition_value": resource_id,
                "error": type(e).__name__,
            })
            if self.config.get("strict_mode", False):
                raise

    def finalize_state_progress_markers(self, state: dict | None = None) -> None:
        """Emit aggregated skip summary after all partitions have been synced."""
        super().finalize_state_progress_markers(state)
        if self._skipped_partitions:
            logger.warning(
                "Stream '%s' completed with %d skipped partition(s):",
                self.name, len(self._skipped_partitions),
            )
            for skip_info in self._skipped_partitions:
                logger.warning("  - %s", skip_info)

    # ── Date Chunking Utilities ─────────────────────────────────────────

    @staticmethod
    def generate_date_chunks(
        start_date_str: str,
        end_date_str: str,
        max_years: int = 1,
    ) -> list[tuple[str, str]]:
        """Generate (start, end) date pairs in year-sized windows.

        NOAA CDO API enforces max date range per request:
        - 1-year for daily/hourly datasets (GHCND, PRECIP_15, PRECIP_HLY, etc.)
        - 10-year for monthly/annual datasets (GSOM, GSOY, NORMAL_MLY, NORMAL_ANN)
        """
        start = datetime.strptime(start_date_str, "%Y-%m-%d").date()
        end = datetime.strptime(end_date_str, "%Y-%m-%d").date()

        if start > end:
            return []

        chunks: list[tuple[str, str]] = []
        current = start
        while current <= end:
            try:
                chunk_end_candidate = current.replace(year=current.year + max_years) - timedelta(days=1)
            except ValueError:
                # Handle Feb 29 -> non-leap year
                chunk_end_candidate = current.replace(
                    year=current.year + max_years, month=2, day=28,
                ) - timedelta(days=1)
            chunk_end = min(chunk_end_candidate, end)
            chunks.append((current.strftime("%Y-%m-%d"), chunk_end.strftime("%Y-%m-%d")))
            current = chunk_end + timedelta(days=1)

        return chunks
