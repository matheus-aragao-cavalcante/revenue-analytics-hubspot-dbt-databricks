"""HubSpot CRM 2026-09 REST API client with token-bucket throttling, retries, and window slicing.

Key design guarantees:
- Uses HubSpot date-versioned paths (``/crm/.../2026-09/...``) exclusively; never ``/crm/v3`` or ``/crm/v4``.
- Authenticates with a HubSpot Service Key (or static-auth private project app token) via ``Authorization: Bearer``.
- Throttles requests at <= 9 req/s overall and <= 4 req/s on the Search API.
- Retries HTTP 429 (non-DAILY), 502, 503, 504, and transient network errors with exponential backoff + jitter.
- Aborts immediately (no retry) on HTTP 429 with ``policyName == "DAILY"``.
- Slices Search API queries under HubSpot's 10,000-result cap using ONE sort only, falling back to
  ``hs_object_id`` slicing if >= 9,800 records share the exact same millisecond timestamp.
"""

from __future__ import annotations

import logging
import math
import random
import time
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from typing import Any
from urllib.parse import urlparse

import requests

from ingestion.config import DEFAULT_API_VERSION
from ingestion.schemas import parse_hubspot_timestamp, to_ms_epoch

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = frozenset({429, 502, 503, 504})
MAX_LIST_LIMIT = 100
MAX_SEARCH_LIMIT = 200
MAX_HISTORY_BATCH_SIZE = 50
MAX_ASSOCIATION_BATCH_SIZE = 1000
DEFAULT_WINDOW_SLICE_CAP = 9800


class HubSpotAPIError(RuntimeError):
    """Raised on non-retryable HubSpot API errors or after exhausting retries."""

    def __init__(self, message: str, *, status_code: int | None = None, payload: Any = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.payload = payload


class HubSpotDailyLimitError(HubSpotAPIError):
    """Raised immediately when HubSpot returns HTTP 429 with ``policyName == 'DAILY'``."""


class TokenBucketLimiter:
    """Monotonic-clock GCRA token bucket with a rolling 1-second window guarantee.

    Defaults to ``capacity=1.0`` (even pacing, no initial burst) and guarantees that at most
    ``floor(rate_per_second)`` requests occur in any rolling 1-second window ``[t, t + 1.0)``
    when ``rate_per_second >= 1.0``.
    """

    def __init__(
        self,
        rate_per_second: float,
        *,
        capacity: float = 1.0,
        clock_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate_per_second <= 0:
            raise ValueError("rate_per_second must be positive")
        if capacity < 1.0:
            raise ValueError("capacity must be >= 1.0")
        self.rate = float(rate_per_second)
        self.capacity = float(capacity)
        self._interval = 1.0 / self.rate
        self._max_per_second = int(math.floor(self.rate)) if self.rate >= 1.0 else 0
        self._clock = clock_fn
        self._sleep = sleep_fn
        self._tat = self._clock()
        self._timestamps: deque[float] = deque()

    def wait_time(self, now: float, tokens: float = 1.0) -> float:
        """Return seconds to wait at ``now`` before ``tokens`` can be consumed."""
        bucket_target = self._tat - (self.capacity - tokens) * self._interval

        window_target = now
        if self._max_per_second >= 1:
            recent = [ts for ts in self._timestamps if now - ts < 1.0]
            if len(recent) >= self._max_per_second:
                oldest_blocking = recent[len(recent) - self._max_per_second]
                window_target = oldest_blocking + 1.0
                if window_target - oldest_blocking < 1.0:
                    window_target = math.nextafter(window_target, math.inf)

        target = max(bucket_target, window_target)
        if target <= now:
            return 0.0
        wait = target - now
        if now + wait < target:
            wait = math.nextafter(target, math.inf) - now
        return wait

    def consume(self, now: float, tokens: float = 1.0) -> None:
        """Record consumption of ``tokens`` at dispatch timestamp ``now``."""
        self._tat = max(now, self._tat) + tokens * self._interval
        if self._max_per_second >= 1:
            while self._timestamps and now - self._timestamps[0] >= 1.0:
                self._timestamps.popleft()
            self._timestamps.append(now)

    def acquire(self, tokens: float = 1.0) -> None:
        """Wait until ``tokens`` are available, then consume them."""
        now = self._clock()
        wait = self.wait_time(now, tokens=tokens)
        if wait > 0.0:
            now = _sleep_until(now, wait, clock_fn=self._clock, sleep_fn=self._sleep)
        self.consume(now, tokens=tokens)


def _sleep_until(
    now: float,
    wait: float,
    *,
    clock_fn: Callable[[], float],
    sleep_fn: Callable[[float], None],
) -> float:
    """Sleep for ``wait`` seconds and return the observed timestamp (at least ``now + wait``)."""
    target = now + wait
    sleep_fn(wait)
    after = clock_fn()
    if after >= target:
        return after
    if after <= now:
        # Clock did not advance (e.g. unit test with no-op sleep_fn).
        return target
    while after < target:
        sleep_fn(target - after)
        prev = after
        after = clock_fn()
        if after <= prev:
            return target
    return after


def _chunked(items: Sequence[str], size: int) -> Iterator[list[str]]:
    for idx in range(0, len(items), size):
        yield list(items[idx : idx + size])


def _parse_retry_after(header_value: str | None) -> float | None:
    if not header_value:
        return None
    try:
        seconds = float(header_value.strip())
    except ValueError:
        return None
    return seconds if seconds > 0 else None


class HubSpotClient:
    """Thin ``requests.Session`` client for HubSpot CRM ``2026-09`` APIs."""

    def __init__(
        self,
        access_token: str,
        *,
        api_version: str = DEFAULT_API_VERSION,
        base_url: str = "https://api.hubapi.com",
        rate_limit_rps: float = 9.0,
        search_rate_limit_rps: float = 4.0,
        timeout_seconds: float = 30.0,
        max_retries: int = 5,
        base_backoff_seconds: float = 1.0,
        max_backoff_seconds: float = 60.0,
        session: requests.Session | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
        rng: random.Random | None = None,
    ) -> None:
        if not access_token:
            raise ValueError("HUBSPOT_ACCESS_TOKEN is required (use a HubSpot Service Key).")
        self.api_version = api_version
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.base_backoff_seconds = base_backoff_seconds
        self.max_backoff_seconds = max_backoff_seconds
        self._sleep = sleep_fn
        self._clock = clock_fn
        self._rng = rng or random.Random()

        self.overall_limiter = TokenBucketLimiter(rate_limit_rps, capacity=1.0, clock_fn=clock_fn, sleep_fn=sleep_fn)
        self.search_limiter = TokenBucketLimiter(
            search_rate_limit_rps, capacity=1.0, clock_fn=clock_fn, sleep_fn=sleep_fn
        )

        self.session = session or requests.Session()
        self.session.headers.update(
            {
                "Authorization": f"Bearer {access_token}",
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": "revenue-analytics-hubspot-extractor/0.1",
            }
        )

    def _url(self, path: str) -> str:
        if path.startswith("http://") or path.startswith("https://"):
            return path
        return f"{self.base_url}/{path.lstrip('/')}"

    def _compute_backoff(self, attempt: int, retry_after: float | None = None) -> float:
        if retry_after is not None:
            return min(retry_after, self.max_backoff_seconds)
        exponential = min(self.max_backoff_seconds, self.base_backoff_seconds * (2**attempt))
        jitter = self._rng.uniform(0.0, exponential * 0.25)
        return exponential + jitter

    def _acquire_rate_limits(self, *, is_search: bool) -> None:
        """Coordinate overall and search limiters so both record the exact dispatch timestamp."""
        limiters = (self.overall_limiter, self.search_limiter) if is_search else (self.overall_limiter,)
        now = self._clock()
        wait = max(lim.wait_time(now) for lim in limiters)
        if wait > 0.0:
            now = _sleep_until(now, wait, clock_fn=self._clock, sleep_fn=self._sleep)
        for lim in limiters:
            lim.consume(now)

    def request_json(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        is_search: bool = False,
    ) -> dict[str, Any]:
        """Send an HTTP request with rate limiting, retries, and DAILY-quota abort."""
        url = self._url(path)

        for attempt in range(self.max_retries + 1):
            self._acquire_rate_limits(is_search=is_search)

            try:
                response = self.session.request(
                    method=method,
                    url=url,
                    params=params,
                    json=json_body,
                    timeout=self.timeout_seconds,
                )
            except (requests.ConnectionError, requests.Timeout) as exc:
                if attempt >= self.max_retries:
                    raise HubSpotAPIError(
                        f"Network error after {attempt + 1} attempts on {method} {url}: {exc}"
                    ) from exc
                wait = self._compute_backoff(attempt)
                logger.warning("Transient network error on %s %s (%s); retrying in %.2fs", method, url, exc, wait)
                self._sleep(wait)
                continue

            status = response.status_code
            payload: Any = None
            if response.content:
                try:
                    payload = response.json()
                except ValueError:
                    payload = {"raw": response.text}

            if status in (200, 201, 207):
                if status == 207:
                    errors = (payload or {}).get("errors", [])
                    logger.warning("HubSpot returned HTTP 207 partial errors on %s (%d error(s))", url, len(errors))
                return payload if isinstance(payload, dict) else {"results": payload}

            if status == 429:
                policy = str((payload or {}).get("policyName", "")).upper()
                if policy == "DAILY":
                    raise HubSpotDailyLimitError(
                        "HubSpot DAILY API rate limit reached; aborting extraction without retrying.",
                        status_code=429,
                        payload=payload,
                    )
                if attempt >= self.max_retries:
                    raise HubSpotAPIError(
                        f"HubSpot 429 rate limit persisted after {attempt + 1} attempts "
                        f"(policy={policy or 'unknown'}).",
                        status_code=429,
                        payload=payload,
                    )
                retry_after = _parse_retry_after(response.headers.get("Retry-After"))
                wait = self._compute_backoff(attempt, retry_after=retry_after)
                logger.warning("HubSpot 429 (policy=%s) on %s; retrying in %.2fs", policy or "BURST", url, wait)
                self._sleep(wait)
                continue

            if status in RETRYABLE_STATUS_CODES:
                if attempt >= self.max_retries:
                    raise HubSpotAPIError(
                        f"HubSpot HTTP {status} persisted after {attempt + 1} attempts on {method} {url}.",
                        status_code=status,
                        payload=payload,
                    )
                wait = self._compute_backoff(attempt)
                logger.warning("HubSpot HTTP %d on %s; retrying in %.2fs", status, url, wait)
                self._sleep(wait)
                continue

            if status == 401:
                raise HubSpotAPIError(
                    "HubSpot HTTP 401 Unauthorized: verify HUBSPOT_ACCESS_TOKEN (Service Key) and required scopes.",
                    status_code=401,
                    payload=payload,
                )

            raise HubSpotAPIError(
                f"HubSpot HTTP {status} on {method} {url}: {payload}",
                status_code=status,
                payload=payload,
            )

        raise HubSpotAPIError(f"Unreachable retry exhaustion on {method} {url}")

    # ------------------------------------------------------------------
    # Reference endpoints (full refresh each run)
    # ------------------------------------------------------------------

    def list_owners(self, *, archived: bool = False, limit: int = MAX_LIST_LIMIT) -> list[dict[str, Any]]:
        """List all HubSpot owners (call twice with ``archived=False`` and ``archived=True``)."""
        page_limit = min(limit, MAX_LIST_LIMIT)
        results: list[dict[str, Any]] = []
        after: str | None = None
        seen_cursors: set[str] = set()

        while True:
            params: dict[str, Any] = {
                "limit": page_limit,
                "archived": "true" if archived else "false",
            }
            if after is not None:
                params["after"] = after
            data = self.request_json("GET", f"/crm/owners/{self.api_version}", params=params)
            results.extend(data.get("results", []))
            next_after = (data.get("paging") or {}).get("next", {}).get("after")
            if not next_after or next_after in seen_cursors:
                break
            seen_cursors.add(next_after)
            after = str(next_after)
        return results

    def list_deal_pipelines(self) -> list[dict[str, Any]]:
        """Fetch all deal pipelines and stages (endpoint has no paging)."""
        data = self.request_json("GET", f"/crm/pipelines/{self.api_version}/deals")
        return list(data.get("results", []))

    def list_properties(self, object_type: str) -> list[dict[str, Any]]:
        """Fetch all property definitions and enum options for a CRM object type."""
        data = self.request_json("GET", f"/crm/properties/{self.api_version}/{object_type}")
        return list(data.get("results", []))

    # ------------------------------------------------------------------
    # List & Incremental Search endpoints
    # ------------------------------------------------------------------

    def list_objects(
        self,
        object_type: str,
        properties: Sequence[str],
        *,
        archived: bool = False,
        limit: int = MAX_LIST_LIMIT,
    ) -> Iterator[dict[str, Any]]:
        """Iterate CRM objects via the List endpoint (also used for ``archived=true`` sweeps)."""
        page_limit = min(limit, MAX_LIST_LIMIT)
        after: str | None = None
        seen_cursors: set[str] = set()
        props_csv = ",".join(properties)

        while True:
            params: dict[str, Any] = {
                "limit": page_limit,
                "properties": props_csv,
                "archived": "true" if archived else "false",
            }
            if after is not None:
                params["after"] = after
            data = self.request_json("GET", f"/crm/objects/{self.api_version}/{object_type}", params=params)
            page = data.get("results", [])
            yield from page
            next_after = (data.get("paging") or {}).get("next", {}).get("after")
            if not next_after or next_after in seen_cursors:
                break
            seen_cursors.add(next_after)
            after = str(next_after)

    def _extract_cursor_ms(self, record: dict[str, Any], cursor_property: str) -> int | None:
        props = record.get("properties") or {}
        raw_val = props.get(cursor_property) or record.get("updatedAt")
        dt = parse_hubspot_timestamp(raw_val)
        return to_ms_epoch(dt) if dt is not None else None

    def _drain_same_timestamp_slice(
        self,
        object_type: str,
        cursor_property: str,
        exact_ts_ms: int,
        properties: Sequence[str],
        *,
        limit: int,
        window_cap: int,
    ) -> Iterator[dict[str, Any]]:
        """Drain all records at a dense millisecond timestamp ordered by ``hs_object_id``.

        The first pass filters only on ``cursor_property EQ exact_ts_ms`` with no ``hs_object_id``
        lower bound because the outer timestamp-sorted window returns same-millisecond records in
        arbitrary ID order (the extractor deduplicates re-fetched rows). Only when a drain pass
        itself reaches ``window_cap`` do subsequent passes add ``hs_object_id GT <last_id>`` using
        the ascending ID order of the previous pass.
        """
        path = f"/crm/objects/{self.api_version}/{object_type}/search"
        cur_after_id: str | None = None

        while True:
            after: str | None = None
            seen_cursors: set[str] = set()
            fetched = 0
            last_id = cur_after_id
            exhausted = True

            while True:
                filters: list[dict[str, str]] = [
                    {"propertyName": cursor_property, "operator": "EQ", "value": str(exact_ts_ms)}
                ]
                if cur_after_id is not None:
                    filters.append(
                        {"propertyName": "hs_object_id", "operator": "GT", "value": str(cur_after_id)}
                    )
                body: dict[str, Any] = {
                    "filterGroups": [{"filters": filters}],
                    "sorts": [{"propertyName": "hs_object_id", "direction": "ASCENDING"}],
                    "properties": list(properties),
                    "limit": limit,
                }
                if after is not None:
                    body["after"] = after

                data = self.request_json("POST", path, json_body=body, is_search=True)
                page = data.get("results", [])
                if not page:
                    break
                for rec in page:
                    last_id = str(rec["id"])
                    yield rec
                fetched += len(page)

                next_after = (data.get("paging") or {}).get("next", {}).get("after")
                if not next_after or str(next_after) in seen_cursors:
                    break
                if fetched >= window_cap:
                    exhausted = False
                    break
                seen_cursors.add(str(next_after))
                after = str(next_after)

            if exhausted or last_id is None or last_id == cur_after_id:
                break
            cur_after_id = last_id

    def search_objects_incremental(
        self,
        object_type: str,
        cursor_property: str,
        properties: Sequence[str],
        *,
        since_ms: int | None = None,
        limit: int = MAX_SEARCH_LIMIT,
        window_cap: int = DEFAULT_WINDOW_SLICE_CAP,
    ) -> Iterator[dict[str, Any]]:
        """Incrementally search CRM objects, slicing time windows before HubSpot's 10k cap.

        Uses strictly ONE sort (ascending on ``cursor_property``) per HubSpot's Search API rule.
        When a window reaches ``window_cap`` results with more pages remaining, a new window starts
        at the last seen timestamp; if the entire window shares one millisecond timestamp, it
        drains that millisecond sorted by ``hs_object_id`` (starting without a GT bound so records
        returned in arbitrary ID order are never skipped) and resumes at ``ts + 1``.
        """
        page_limit = min(limit, MAX_SEARCH_LIMIT)
        path = f"/crm/objects/{self.api_version}/{object_type}/search"
        window_start_ms: int | None = since_ms

        while True:
            after: str | None = None
            seen_cursors: set[str] = set()
            fetched_in_window = 0
            last_ts_ms: int | None = None
            sliced = False

            while True:
                body: dict[str, Any] = {
                    "sorts": [{"propertyName": cursor_property, "direction": "ASCENDING"}],
                    "properties": list(properties),
                    "limit": page_limit,
                }
                if window_start_ms is not None:
                    body["filterGroups"] = [
                        {
                            "filters": [
                                {
                                    "propertyName": cursor_property,
                                    "operator": "GTE",
                                    "value": str(window_start_ms),
                                }
                            ]
                        }
                    ]
                if after is not None:
                    body["after"] = after

                data = self.request_json("POST", path, json_body=body, is_search=True)
                page = data.get("results", [])
                if not page:
                    break

                for rec in page:
                    ts_ms = self._extract_cursor_ms(rec, cursor_property)
                    if ts_ms is not None:
                        last_ts_ms = ts_ms
                    yield rec

                fetched_in_window += len(page)
                next_after = (data.get("paging") or {}).get("next", {}).get("after")
                if not next_after or next_after in seen_cursors:
                    break

                if fetched_in_window >= window_cap and last_ts_ms is not None:
                    sliced = True
                    break

                seen_cursors.add(next_after)
                after = str(next_after)

            if not sliced or last_ts_ms is None:
                break

            if window_start_ms is not None and last_ts_ms <= window_start_ms:
                yield from self._drain_same_timestamp_slice(
                    object_type,
                    cursor_property,
                    exact_ts_ms=last_ts_ms,
                    properties=properties,
                    limit=page_limit,
                    window_cap=window_cap,
                )
                window_start_ms = last_ts_ms + 1
            else:
                window_start_ms = last_ts_ms

    # ------------------------------------------------------------------
    # Property history batch read (max 50 IDs per request)
    # ------------------------------------------------------------------

    def batch_read_with_history(
        self,
        object_type: str,
        record_ids: Sequence[str],
        properties: Sequence[str],
        properties_with_history: Sequence[str],
        *,
        batch_size: int = MAX_HISTORY_BATCH_SIZE,
    ) -> list[dict[str, Any]]:
        """Batch-read records with ``propertiesWithHistory`` in chunks of at most 50."""
        if not record_ids:
            return []
        effective_batch = min(batch_size, MAX_HISTORY_BATCH_SIZE) if properties_with_history else min(batch_size, 100)
        path = f"/crm/objects/{self.api_version}/{object_type}/batch/read"
        all_results: list[dict[str, Any]] = []

        for chunk in _chunked(list(record_ids), effective_batch):
            body = {
                "inputs": [{"id": str(rid)} for rid in chunk],
                "properties": list(properties),
                "propertiesWithHistory": list(properties_with_history),
            }
            data = self.request_json("POST", path, json_body=body)
            all_results.extend(data.get("results", []))
        return all_results

    # ------------------------------------------------------------------
    # Associations batch read (max 1,000 IDs per request, per-result paging)
    # ------------------------------------------------------------------

    def batch_read_associations(
        self,
        from_object: str,
        to_object: str,
        from_ids: Sequence[str],
        *,
        batch_size: int = MAX_ASSOCIATION_BATCH_SIZE,
    ) -> list[dict[str, Any]]:
        """Batch-read associations via ``/crm/associations/2026-09/{from}/{to}/batch/read``.

        Handles HTTP 207 partial errors and follows per-result ``paging.next`` cursors
        when an individual source record has more associated records than fit on one page.
        """
        if not from_ids:
            return []
        effective_batch = min(batch_size, MAX_ASSOCIATION_BATCH_SIZE)
        path = f"/crm/associations/{self.api_version}/{from_object}/{to_object}/batch/read"
        all_results: list[dict[str, Any]] = []

        for chunk in _chunked(list(from_ids), effective_batch):
            body = {"inputs": [{"id": str(rid)} for rid in chunk]}
            data = self.request_json("POST", path, json_body=body)
            for item in data.get("results", []):
                from_id = str((item.get("from") or {}).get("id", ""))
                to_items = list(item.get("to") or [])

                # Follow per-result paging if present on this record's association bucket.
                next_info = (item.get("paging") or {}).get("next")
                seen_links: set[str] = set()
                while next_info:
                    next_link = next_info.get("link")
                    next_after = next_info.get("after")
                    token = str(next_link or next_after or "")
                    if not token or token in seen_links:
                        break
                    seen_links.add(token)

                    if next_link:
                        parsed = urlparse(next_link)
                        rel_path = parsed.path + (f"?{parsed.query}" if parsed.query else "")
                        page_data = self.request_json("GET", rel_path)
                    else:
                        page_data = self.request_json(
                            "GET",
                            f"/crm/objects/{self.api_version}/{from_object}/{from_id}/associations/{to_object}",
                            params={"after": next_after, "limit": 500},
                        )
                    to_items.extend(page_data.get("results", []))
                    next_info = (page_data.get("paging") or {}).get("next")

                all_results.append({"from": {"id": from_id}, "to": to_items})

        return all_results
