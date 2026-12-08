"""Tests for HubSpot 2026-09 client: pagination, window slicing, retries, DAILY abort, batching, throttling."""

from __future__ import annotations

import json
import random
from typing import Any

import pytest
import requests
import responses

from ingestion.hubspot_client import (
    HubSpotAPIError,
    HubSpotClient,
    HubSpotDailyLimitError,
    TokenBucketLimiter,
)

BASE = "https://api.hubapi.com"
V = "2026-09"


def _make_client(sleeps: list[float] | None = None, *, max_retries: int = 3) -> HubSpotClient:
    recorded = sleeps if sleeps is not None else []
    now = [0.0]

    def fake_clock() -> float:
        return now[0]

    def fake_sleep(sec: float) -> None:
        recorded.append(sec)
        now[0] += sec

    return HubSpotClient(
        access_token="pat-test-service-key",
        api_version=V,
        base_url=BASE,
        rate_limit_rps=1000.0,
        search_rate_limit_rps=1000.0,
        max_retries=max_retries,
        base_backoff_seconds=0.5,
        clock_fn=fake_clock,
        sleep_fn=fake_sleep,
        rng=random.Random(42),
    )


def _max_in_rolling_1s_window(timestamps: list[float]) -> int:
    """Return the maximum number of events in any half-open rolling 1-second window [t0, t0 + 1.0)."""
    if not timestamps:
        return 0
    return max(sum(1 for t in timestamps if t0 <= t < t0 + 1.0) for t0 in timestamps)


def test_token_bucket_limiter_throttles_when_rate_exceeded() -> None:
    now = [0.0]
    sleeps: list[float] = []

    def fake_clock() -> float:
        return now[0]

    def fake_sleep(sec: float) -> None:
        sleeps.append(sec)
        now[0] += sec

    limiter = TokenBucketLimiter(rate_per_second=4.0, clock_fn=fake_clock, sleep_fn=fake_sleep)
    assert limiter.capacity == pytest.approx(1.0)
    limiter.acquire()  # consumes initial capacity immediately
    limiter.acquire()  # must wait 0.25s at 4 req/s
    limiter.acquire()  # must wait another 0.25s
    assert len(sleeps) == 2
    assert sleeps[0] == pytest.approx(0.25)
    assert sleeps[1] == pytest.approx(0.25)


@responses.activate
def test_default_rate_limits_enforce_rolling_1s_windows_on_search_and_mixed_bursts() -> None:
    # Part 1: Drive HubSpotClient with its DEFAULT rates (9 req/s overall, 4 req/s search)
    # through a 20-page burst of Search API calls on a fake clock.
    now = [0.0]
    search_times: list[float] = []
    all_times: list[float] = []

    def fake_clock() -> float:
        return now[0]

    def fake_sleep(sec: float) -> None:
        assert sec >= 0.0
        now[0] += sec

    client = HubSpotClient(
        access_token="pat-test-service-key",
        api_version=V,
        base_url=BASE,
        clock_fn=fake_clock,
        sleep_fn=fake_sleep,
    )
    assert client.overall_limiter.rate == pytest.approx(9.0)
    assert client.search_limiter.rate == pytest.approx(4.0)

    search_url = f"{BASE}/crm/objects/{V}/deals/search"
    page_counter = [0]

    def _search_cb(request: Any) -> tuple[int, dict[str, str], str]:
        t = now[0]
        search_times.append(t)
        all_times.append(t)
        page_counter[0] += 1
        idx = page_counter[0]
        rec_id = str(1000 + idx)
        payload: dict[str, Any] = {
            "total": 20,
            "results": [
                {
                    "id": rec_id,
                    "properties": {
                        "hs_object_id": rec_id,
                        "createdate": "2026-10-01T10:00:00.000Z",
                        "hs_lastmodifieddate": f"2026-11-30T10:00:{idx:02d}.000Z",
                    },
                    "createdAt": "2026-10-01T10:00:00.000Z",
                    "updatedAt": f"2026-11-30T10:00:{idx:02d}.000Z",
                    "archived": False,
                }
            ],
        }
        if idx < 20:
            payload["paging"] = {
                "next": {
                    "after": str(idx),
                    "link": f"{search_url}?after={idx}",
                }
            }
        return 200, {}, json.dumps(payload)

    responses.add_callback(responses.POST, search_url, callback=_search_cb, content_type="application/json")

    recs = list(
        client.search_objects_incremental(
            "deals",
            "hs_lastmodifieddate",
            ["dealname", "hs_lastmodifieddate"],
            limit=1,
            window_cap=100,
        )
    )
    assert len(recs) == 20
    assert len(search_times) == 20
    assert _max_in_rolling_1s_window(search_times) <= 4
    assert _max_in_rolling_1s_window(all_times) <= 9
    assert search_times[-1] >= 4.75 - 1e-9

    # Part 2: Interleaved burst of non-search + search calls with DEFAULT rates (hits 9 req/s cap too).
    responses.reset()
    now_mixed = [0.0]
    mixed_all_times: list[float] = []
    mixed_search_times: list[float] = []

    def fake_clock_mixed() -> float:
        return now_mixed[0]

    def fake_sleep_mixed(sec: float) -> None:
        assert sec >= 0.0
        now_mixed[0] += sec

    mixed_client = HubSpotClient(
        access_token="pat-test-service-key",
        api_version=V,
        base_url=BASE,
        clock_fn=fake_clock_mixed,
        sleep_fn=fake_sleep_mixed,
    )

    pipe_url = f"{BASE}/crm/pipelines/{V}/deals"

    def _pipe_cb(request: Any) -> tuple[int, dict[str, str], str]:
        mixed_all_times.append(now_mixed[0])
        return 200, {}, json.dumps({"results": []})

    def _search_cb_mixed(request: Any) -> tuple[int, dict[str, str], str]:
        t = now_mixed[0]
        mixed_all_times.append(t)
        mixed_search_times.append(t)
        return 200, {}, json.dumps({"total": 0, "results": []})

    responses.add_callback(responses.GET, pipe_url, callback=_pipe_cb, content_type="application/json")
    responses.add_callback(responses.POST, search_url, callback=_search_cb_mixed, content_type="application/json")

    for i in range(36):
        if i % 3 == 0:
            mixed_client.request_json("POST", f"/crm/objects/{V}/deals/search", json_body={}, is_search=True)
        else:
            mixed_client.list_deal_pipelines()
    # Follow up with a rapid burst of 20 non-search calls to stress the 9 req/s rolling window directly
    for _ in range(20):
        mixed_client.list_deal_pipelines()

    assert len(mixed_all_times) == 56
    assert len(mixed_search_times) == 12
    assert _max_in_rolling_1s_window(mixed_all_times) <= 9
    assert _max_in_rolling_1s_window(mixed_search_times) <= 4


@responses.activate
def test_owners_pagination_and_bearer_auth_on_2026_09() -> None:
    responses.add(
        responses.GET,
        f"{BASE}/crm/owners/{V}",
        json={
            "results": [
                {"id": "101", "email": "a@quillfield.example", "userId": 5001, "archived": False},
            ],
            "paging": {"next": {"after": "cursor-2", "link": f"{BASE}/crm/owners/{V}?after=cursor-2"}},
        },
        status=200,
    )
    responses.add(
        responses.GET,
        f"{BASE}/crm/owners/{V}",
        json={
            "results": [
                {"id": "115", "email": "old@quillfield.example", "userId": None, "archived": True},
            ],
        },
        status=200,
    )

    client = _make_client()
    owners = client.list_owners(archived=False)
    assert [o["id"] for o in owners] == ["101", "115"]
    assert owners[1]["userId"] is None
    assert len(responses.calls) == 2
    assert responses.calls[0].request.headers["Authorization"] == "Bearer pat-test-service-key"
    assert "/crm/owners/2026-09" in responses.calls[0].request.url
    assert "after=cursor-2" in responses.calls[1].request.url


@responses.activate
def test_retries_on_429_burst_and_503_with_backoff() -> None:
    sleeps: list[float] = []
    client = _make_client(sleeps)

    responses.add(
        responses.GET,
        f"{BASE}/crm/pipelines/{V}/deals",
        json={"status": "error", "errorType": "RATE_LIMIT", "policyName": "TEN_SECONDLY_ROLLING"},
        headers={"Retry-After": "2"},
        status=429,
    )
    responses.add(
        responses.GET,
        f"{BASE}/crm/pipelines/{V}/deals",
        json={"status": "error", "message": "temporary outage"},
        status=503,
    )
    responses.add(
        responses.GET,
        f"{BASE}/crm/pipelines/{V}/deals",
        json={"results": [{"id": "default", "label": "New Business", "stages": []}]},
        status=200,
    )

    pipelines = client.list_deal_pipelines()
    assert len(pipelines) == 1
    assert len(responses.calls) == 3
    # First retry honored Retry-After=2; second retry used exponential backoff + jitter
    assert sleeps[0] == pytest.approx(2.0)
    assert sleeps[1] >= 1.0


@responses.activate
def test_retries_on_502_504_and_connection_error() -> None:
    sleeps: list[float] = []
    client = _make_client(sleeps, max_retries=4)
    url = f"{BASE}/crm/pipelines/{V}/deals"

    responses.add(responses.GET, url, body=requests.ConnectionError("connection reset by peer"))
    responses.add(responses.GET, url, json={"status": "error", "message": "bad gateway"}, status=502)
    responses.add(responses.GET, url, json={"status": "error", "message": "gateway timeout"}, status=504)
    responses.add(
        responses.GET,
        url,
        json={"results": [{"id": "default", "label": "New Business", "stages": []}]},
        status=200,
    )

    pipelines = client.list_deal_pipelines()
    assert len(pipelines) == 1
    assert len(responses.calls) == 4
    assert len(sleeps) == 3
    assert sleeps[0] >= 0.5
    assert sleeps[1] >= 1.0
    assert sleeps[2] >= 2.0


@responses.activate
def test_retry_exhaustion_raises_hubspot_api_error() -> None:
    url = f"{BASE}/crm/pipelines/{V}/deals"

    # 1. Exhaustion on HTTP 503
    sleeps_503: list[float] = []
    client_503 = _make_client(sleeps_503, max_retries=2)
    for _ in range(3):
        responses.add(responses.GET, url, json={"status": "error", "message": "unavailable"}, status=503)

    with pytest.raises(HubSpotAPIError, match="503"):
        client_503.list_deal_pipelines()
    assert len(responses.calls) == 3
    assert len(sleeps_503) == 2

    # 2. Exhaustion on burst HTTP 429
    responses.reset()
    sleeps_429: list[float] = []
    client_429 = _make_client(sleeps_429, max_retries=2)
    for _ in range(3):
        responses.add(
            responses.GET,
            url,
            json={"status": "error", "errorType": "RATE_LIMIT", "policyName": "TEN_SECONDLY_ROLLING"},
            status=429,
        )

    with pytest.raises(HubSpotAPIError, match="429"):
        client_429.list_deal_pipelines()
    assert len(responses.calls) == 3
    assert len(sleeps_429) == 2

    # 3. Exhaustion on requests.ConnectionError
    responses.reset()
    sleeps_net: list[float] = []
    client_net = _make_client(sleeps_net, max_retries=2)
    for _ in range(3):
        responses.add(responses.GET, url, body=requests.ConnectionError("dns failure"))

    with pytest.raises(HubSpotAPIError, match="Network error"):
        client_net.list_deal_pipelines()
    assert len(responses.calls) == 3
    assert len(sleeps_net) == 2


@responses.activate
def test_aborts_immediately_on_daily_429() -> None:
    sleeps: list[float] = []
    client = _make_client(sleeps)

    responses.add(
        responses.GET,
        f"{BASE}/crm/pipelines/{V}/deals",
        json={
            "status": "error",
            "message": "You have reached your daily limit.",
            "errorType": "RATE_LIMIT",
            "policyName": "DAILY",
        },
        status=429,
    )

    with pytest.raises(HubSpotDailyLimitError, match="DAILY"):
        client.list_deal_pipelines()

    assert len(responses.calls) == 1
    assert sleeps == []


@responses.activate
def test_fails_fast_on_401() -> None:
    client = _make_client()
    responses.add(
        responses.GET,
        f"{BASE}/crm/pipelines/{V}/deals",
        json={"status": "error", "message": "invalid token"},
        status=401,
    )
    with pytest.raises(HubSpotAPIError, match="401"):
        client.list_deal_pipelines()
    assert len(responses.calls) == 1


@responses.activate
def test_search_window_slicing_uses_single_sort_and_advances_window() -> None:
    client = _make_client()
    search_url = f"{BASE}/crm/objects/{V}/deals/search"

    # Window 1 hits window_cap=2 with paging.next.after still present -> must slice at ts=1700000002000
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 3,
            "results": [
                {
                    "id": "1",
                    "properties": {
                        "hs_object_id": "1",
                        "createdate": "2023-11-14T22:13:20.000Z",
                        "hs_lastmodifieddate": "1700000001000",
                    },
                    "createdAt": "2023-11-14T22:13:20.000Z",
                    "updatedAt": "2023-11-14T22:13:21.000Z",
                    "archived": False,
                },
                {
                    "id": "2",
                    "properties": {
                        "hs_object_id": "2",
                        "createdate": "2023-11-14T22:13:20.000Z",
                        "hs_lastmodifieddate": "1700000002000",
                    },
                    "createdAt": "2023-11-14T22:13:20.000Z",
                    "updatedAt": "2023-11-14T22:13:22.000Z",
                    "archived": False,
                },
            ],
            "paging": {"next": {"after": "2", "link": f"{search_url}?after=2"}},
        },
        status=200,
    )
    # Window 2 starts at GTE 1700000002000 and finishes without paging
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 2,
            "results": [
                {
                    "id": "2",
                    "properties": {
                        "hs_object_id": "2",
                        "createdate": "2023-11-14T22:13:20.000Z",
                        "hs_lastmodifieddate": "1700000002000",
                    },
                    "createdAt": "2023-11-14T22:13:20.000Z",
                    "updatedAt": "2023-11-14T22:13:22.000Z",
                    "archived": False,
                },
                {
                    "id": "3",
                    "properties": {
                        "hs_object_id": "3",
                        "createdate": "2023-11-14T22:13:20.000Z",
                        "hs_lastmodifieddate": "1700000003000",
                    },
                    "createdAt": "2023-11-14T22:13:20.000Z",
                    "updatedAt": "2023-11-14T22:13:23.000Z",
                    "archived": False,
                },
            ],
        },
        status=200,
    )

    recs = list(
        client.search_objects_incremental(
            "deals",
            "hs_lastmodifieddate",
            ["dealname", "hs_lastmodifieddate"],
            since_ms=1700000000000,
            limit=2,
            window_cap=2,
        )
    )
    assert [r["id"] for r in recs] == ["1", "2", "2", "3"]
    assert len(responses.calls) == 2

    body_1 = json.loads(responses.calls[0].request.body)
    body_2 = json.loads(responses.calls[1].request.body)
    assert len(body_1["sorts"]) == 1
    assert len(body_2["sorts"]) == 1
    assert body_1["sorts"][0]["propertyName"] == "hs_lastmodifieddate"
    assert body_2["filterGroups"][0]["filters"][0]["value"] == "1700000002000"
    assert "after" not in body_2


@responses.activate
def test_search_same_millisecond_splits_by_hs_object_id() -> None:
    client = _make_client()
    search_url = f"{BASE}/crm/objects/{V}/contacts/search"
    same_ts = "1700000005000"

    def _contact(cid: str, ts: str = same_ts, updated: str = "2023-11-14T22:13:25.000Z") -> dict[str, Any]:
        return {
            "id": cid,
            "properties": {
                "hs_object_id": cid,
                "createdate": "2023-11-14T22:13:20.000Z",
                "lastmodifieddate": ts,
            },
            "createdAt": "2023-11-14T22:13:20.000Z",
            "updatedAt": updated,
            "archived": False,
        }

    # Window 1 hits window_cap=2 with arbitrary ID order ("20" then "10") at the exact window_start_ms
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 4,
            "results": [_contact("20"), _contact("10")],
            "paging": {"next": {"after": "2", "link": f"{search_url}?after=2"}},
        },
        status=200,
    )
    # First same-ms drain query: ONLY EQ same_ts (no hs_object_id GT), sorted by hs_object_id ASC
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 4,
            "results": [_contact("10"), _contact("15"), _contact("20"), _contact("30")],
        },
        status=200,
    )
    # Next outer window resumes at same_ts + 1
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 1,
            "results": [_contact("40", ts="1700000005001", updated="2023-11-14T22:13:25.001Z")],
        },
        status=200,
    )

    recs = list(
        client.search_objects_incremental(
            "contacts",
            "lastmodifieddate",
            ["email", "lastmodifieddate"],
            since_ms=int(same_ts),
            limit=2,
            window_cap=2,
        )
    )
    yielded_ids = [r["id"] for r in recs]
    assert "15" in yielded_ids
    assert yielded_ids == ["20", "10", "10", "15", "20", "30", "40"]

    drain_body = json.loads(responses.calls[1].request.body)
    assert len(drain_body["sorts"]) == 1
    assert drain_body["sorts"][0]["propertyName"] == "hs_object_id"
    assert drain_body["filterGroups"] == [
        {"filters": [{"propertyName": "lastmodifieddate", "operator": "EQ", "value": same_ts}]}
    ]

    resume_body = json.loads(responses.calls[2].request.body)
    assert resume_body["filterGroups"][0]["filters"][0]["value"] == "1700000005001"


@responses.activate
def test_search_same_millisecond_drain_adds_id_gt_only_after_window_cap() -> None:
    client = _make_client()
    search_url = f"{BASE}/crm/objects/{V}/contacts/search"
    same_ts = "1700000005000"

    def _contact(cid: str, ts: str = same_ts, updated: str = "2023-11-14T22:13:25.000Z") -> dict[str, Any]:
        return {
            "id": cid,
            "properties": {
                "hs_object_id": cid,
                "createdate": "2023-11-14T22:13:20.000Z",
                "lastmodifieddate": ts,
            },
            "createdAt": "2023-11-14T22:13:20.000Z",
            "updatedAt": updated,
            "archived": False,
        }

    # Outer window hits window_cap=2 at same_ts
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 4,
            "results": [_contact("20"), _contact("10")],
            "paging": {"next": {"after": "2", "link": f"{search_url}?after=2"}},
        },
        status=200,
    )
    # Drain pass 1 (no hs_object_id GT) itself hits window_cap=2 with paging.next remaining
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 4,
            "results": [_contact("10"), _contact("15")],
            "paging": {"next": {"after": "2", "link": f"{search_url}?after=2"}},
        },
        status=200,
    )
    # Drain pass 2 adds hs_object_id GT "15" (the last ID of drain pass 1) and finishes the millisecond
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 2,
            "results": [_contact("20"), _contact("30")],
        },
        status=200,
    )
    # Next outer window resumes at same_ts + 1
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 1,
            "results": [_contact("40", ts="1700000005001", updated="2023-11-14T22:13:25.001Z")],
        },
        status=200,
    )

    recs = list(
        client.search_objects_incremental(
            "contacts",
            "lastmodifieddate",
            ["email", "lastmodifieddate"],
            since_ms=int(same_ts),
            limit=2,
            window_cap=2,
        )
    )
    assert [r["id"] for r in recs] == ["20", "10", "10", "15", "20", "30", "40"]

    drain_pass_1 = json.loads(responses.calls[1].request.body)
    assert drain_pass_1["filterGroups"] == [
        {"filters": [{"propertyName": "lastmodifieddate", "operator": "EQ", "value": same_ts}]}
    ]

    drain_pass_2 = json.loads(responses.calls[2].request.body)
    assert drain_pass_2["sorts"] == [{"propertyName": "hs_object_id", "direction": "ASCENDING"}]
    assert "after" not in drain_pass_2
    assert drain_pass_2["filterGroups"] == [
        {
            "filters": [
                {"propertyName": "lastmodifieddate", "operator": "EQ", "value": same_ts},
                {"propertyName": "hs_object_id", "operator": "GT", "value": "15"},
            ]
        }
    ]

    resume_body = json.loads(responses.calls[3].request.body)
    assert resume_body["filterGroups"][0]["filters"][0]["value"] == "1700000005001"


@responses.activate
def test_history_batch_read_enforces_50_chunk_limit() -> None:
    client = _make_client()
    url = f"{BASE}/crm/objects/{V}/deals/batch/read"

    def _callback(request: Any) -> tuple[int, dict[str, str], str]:
        body = json.loads(request.body)
        assert len(body["inputs"]) <= 50
        assert body["propertiesWithHistory"] == ["dealstage"]
        res = [
            {
                "id": item["id"],
                "properties": {"dealstage": "closedwon"},
                "propertiesWithHistory": {
                    "dealstage": [
                        {"value": "closedwon", "timestamp": "2026-10-01T12:00:00Z", "sourceType": "CRM_UI"}
                    ]
                },
            }
            for item in body["inputs"]
        ]
        return 200, {}, json.dumps({"results": res})

    responses.add_callback(responses.POST, url, callback=_callback, content_type="application/json")
    ids = [str(i) for i in range(1, 126)]  # 125 IDs -> 3 chunks (50, 50, 25)
    records = client.batch_read_with_history("deals", ids, ["dealstage"], ["dealstage"])
    assert len(records) == 125
    assert len(responses.calls) == 3
    sizes = [len(json.loads(c.request.body)["inputs"]) for c in responses.calls]
    assert sizes == [50, 50, 25]


@responses.activate
def test_associations_batch_read_chunks_1000_handles_207_and_per_result_paging() -> None:
    client = _make_client()
    batch_url = f"{BASE}/crm/associations/{V}/deals/companies/batch/read"

    def _batch_cb(request: Any) -> tuple[int, dict[str, str], str]:
        body = json.loads(request.body)
        assert len(body["inputs"]) <= 1000
        first_id = body["inputs"][0]["id"]
        if first_id == "1":
            # Return HTTP 207 with partial error + per-result paging on deal "1"
            payload = {
                "status": "COMPLETE",
                "results": [
                    {
                        "from": {"id": "1"},
                        "to": [
                            {
                                "toObjectId": "c1",
                                "associationTypes": [
                                    {"category": "HUBSPOT_DEFINED", "typeId": 5, "label": "Primary"}
                                ],
                            }
                        ],
                        "paging": {
                            "next": {
                                "after": "p2",
                                "link": f"{BASE}/crm/objects/{V}/deals/1/associations/companies?after=p2",
                            }
                        },
                    }
                ],
                "errors": [{"status": "error", "message": "not found"}],
            }
            return 207, {}, json.dumps(payload)
        return (
            200,
            {},
            json.dumps(
                {
                    "results": [
                        {
                            "from": {"id": first_id},
                            "to": [
                                {
                                    "toObjectId": "c9",
                                    "associationTypes": [
                                        {"category": "HUBSPOT_DEFINED", "typeId": 341, "label": None}
                                    ],
                                }
                            ],
                        }
                    ]
                }
            ),
        )

    responses.add_callback(responses.POST, batch_url, callback=_batch_cb, content_type="application/json")
    responses.add(
        responses.GET,
        f"{BASE}/crm/objects/{V}/deals/1/associations/companies",
        json={
            "results": [
                {
                    "toObjectId": "c2",
                    "associationTypes": [{"category": "HUBSPOT_DEFINED", "typeId": 341, "label": None}],
                }
            ]
        },
        status=200,
    )

    ids = [str(i) for i in range(1, 1201)]  # 1,200 IDs -> 2 POST chunks (1000, 200) + 1 GET per-result page
    out = client.batch_read_associations("deals", "companies", ids)
    assert len(out) == 2
    assert [x["toObjectId"] for x in out[0]["to"]] == ["c1", "c2"]
    assert out[1]["from"]["id"] == "1001"
    post_calls = [c for c in responses.calls if c.request.method == "POST"]
    assert [len(json.loads(c.request.body)["inputs"]) for c in post_calls] == [1000, 200]
