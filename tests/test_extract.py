"""End-to-end mocked HubSpot extractor tests covering overlap lookbacks, dedup, and schema compliance."""

from __future__ import annotations

import json
import random
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq
import pytest
import responses

from ingestion.extract import HubSpotExtractor, _dedupe_by_key
from ingestion.hubspot_client import HubSpotAPIError, HubSpotClient
from ingestion.landing import LocalLanding
from ingestion.schemas import ALL_TABLES, to_ms_epoch, validate_table_schema
from ingestion.state import WatermarkStore

BASE = "https://api.hubapi.com"
V = "2026-09"


def _client() -> HubSpotClient:
    now = [0.0]

    def fake_clock() -> float:
        return now[0]

    def fake_sleep(sec: float) -> None:
        now[0] += sec

    return HubSpotClient(
        access_token="pat-test-key",
        api_version=V,
        base_url=BASE,
        rate_limit_rps=1000.0,
        search_rate_limit_rps=1000.0,
        clock_fn=fake_clock,
        sleep_fn=fake_sleep,
        rng=random.Random(1),
    )


@responses.activate
def test_full_extraction_all_12_tables_and_incremental_overlap(tmp_path: Path) -> None:
    # 1. Owners (active + archived)
    responses.add(
        responses.GET,
        f"{BASE}/crm/owners/{V}",
        json={
            "results": [
                {
                    "id": "101",
                    "email": "camila.rocha@quillfield.example",
                    "firstName": "Camila",
                    "lastName": "Rocha",
                    "userId": 5001,
                    "archived": False,
                    "teams": [{"id": "team_smb", "name": "SMB", "primary": True}],
                    "createdAt": "2025-01-01T10:00:00Z",
                    "updatedAt": "2026-10-01T10:00:00Z",
                }
            ]
        },
        status=200,
    )
    responses.add(
        responses.GET,
        f"{BASE}/crm/owners/{V}",
        json={
            "results": [
                {
                    "id": "115",
                    "email": "ricardo.almeida@quillfield.example",
                    "firstName": "Ricardo",
                    "lastName": "Almeida",
                    "userId": None,
                    "archived": True,
                    "teams": [],
                    "createdAt": "2025-01-01T10:00:00Z",
                    "updatedAt": "2025-09-01T10:00:00Z",
                }
            ]
        },
        status=200,
    )

    # 2. Pipelines (includes stage without metadata.isClosed to test probability fallback)
    responses.add(
        responses.GET,
        f"{BASE}/crm/pipelines/{V}/deals",
        json={
            "results": [
                {
                    "id": "default",
                    "label": "New Business",
                    "displayOrder": 0,
                    "archived": False,
                    "stages": [
                        {
                            "id": "appointmentscheduled",
                            "label": "Appointment Scheduled",
                            "displayOrder": 0,
                            "archived": False,
                            "metadata": {"probability": "0.2", "isClosed": "false"},
                            "createdAt": "2025-01-01T00:00:00Z",
                            "updatedAt": "2025-01-01T00:00:00Z",
                        },
                        {
                            "id": "closedwon",
                            "label": "Closed Won",
                            "displayOrder": 5,
                            "archived": False,
                            "metadata": {"probability": "1.0"},
                            "createdAt": "2025-01-01T00:00:00Z",
                            "updatedAt": "2025-01-01T00:00:00Z",
                        },
                        {
                            "id": "closedlost",
                            "label": "Closed Lost",
                            "displayOrder": 6,
                            "archived": False,
                            "metadata": {"probability": "0.0"},
                            "createdAt": "2025-01-01T00:00:00Z",
                            "updatedAt": "2025-01-01T00:00:00Z",
                        },
                    ],
                }
            ]
        },
        status=200,
    )

    # 3. Property definitions for all 5 CRM objects
    for obj in ("companies", "contacts", "deals", "calls", "meetings"):
        responses.add(
            responses.GET,
            f"{BASE}/crm/properties/{V}/{obj}",
            json={
                "results": [
                    {
                        "name": "lifecyclestage" if obj == "contacts" else "sample_prop",
                        "label": "Sample",
                        "type": "enumeration" if obj == "contacts" else "string",
                        "fieldType": "select" if obj == "contacts" else "text",
                        "groupName": "info",
                        "archived": False,
                        "options": (
                            [{"value": "lead", "label": "Lead", "displayOrder": 0, "hidden": False}]
                            if obj == "contacts"
                            else []
                        ),
                    }
                ]
            },
            status=200,
        )

    # 4. Incremental CRM objects (Search + archived list sweep)
    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/companies/search",
        json={
            "total": 1,
            "results": [
                {
                    "id": "1001",
                    "properties": {
                        "hs_object_id": "1001",
                        "name": "Solis HVAC",
                        "domain": "solishvac.example",
                        "annualrevenue": "",
                        "numberofemployees": "45",
                        "createdate": "2026-01-10T10:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T10:00:00.000Z",
                    },
                    "createdAt": "2026-01-10T10:00:00.000Z",
                    "updatedAt": "2026-11-30T10:00:00.000Z",
                    "archived": False,
                }
            ],
        },
        status=200,
    )
    responses.add(responses.GET, f"{BASE}/crm/objects/{V}/companies", json={"results": []}, status=200)

    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/contacts/search",
        json={
            "total": 1,
            "results": [
                {
                    "id": "2001",
                    "properties": {
                        "hs_object_id": "2001",
                        "email": " Maria.Silva@SolisHVAC.example ",
                        "firstname": "Maria",
                        "lastname": "Silva",
                        "lifecyclestage": "opportunity",
                        "hs_analytics_source": "SOCIAL_MEDIA",
                        "createdate": "2026-01-11T10:00:00.000Z",
                        "lastmodifieddate": "2026-11-30T11:00:00.000Z",
                    },
                    "createdAt": "2026-01-11T10:00:00.000Z",
                    "updatedAt": "2026-11-30T11:00:00.000Z",
                    "archived": False,
                }
            ],
        },
        status=200,
    )
    responses.add(responses.GET, f"{BASE}/crm/objects/{V}/contacts", json={"results": []}, status=200)

    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/deals/search",
        json={
            "total": 1,
            "results": [
                {
                    "id": "3001",
                    "properties": {
                        "hs_object_id": "3001",
                        "dealname": "Solis HVAC - FieldOps",
                        "pipeline": "default",
                        "dealstage": "closedwon",
                        "dealtype": "newbusiness",
                        "amount": "18500.00",
                        "deal_currency_code": "USD",
                        "closedate": "2026-11-29T15:00:00.000Z",
                        "createdate": "2026-09-15T10:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T12:00:00.000Z",
                        "hubspot_owner_id": "101",
                        "hs_closed_lost_reason": None,
                    },
                    "createdAt": "2026-09-15T10:00:00.000Z",
                    "updatedAt": "2026-11-30T12:00:00.000Z",
                    "archived": False,
                }
            ],
        },
        status=200,
    )
    # Archived sweep returns deal "3002" as archived=true (must NOT be sent to history/association batch/read)
    responses.add(
        responses.GET,
        f"{BASE}/crm/objects/{V}/deals",
        json={
            "results": [
                {
                    "id": "3002",
                    "properties": {
                        "hs_object_id": "3002",
                        "dealname": "Deleted Test Deal",
                        "amount": "",
                        "dealstage": "closedlost",
                        "createdate": "2026-05-01T10:00:00.000Z",
                    },
                    "createdAt": "2026-05-01T10:00:00.000Z",
                    "updatedAt": "2026-11-28T10:00:00.000Z",
                    "archived": True,
                    "archivedAt": "2026-11-28T10:00:00.000Z",
                }
            ]
        },
        status=200,
    )

    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/calls/search",
        json={
            "total": 1,
            "results": [
                {
                    "id": "4001",
                    "properties": {
                        "hs_object_id": "4001",
                        "hs_createdate": "2026-11-29T14:00:00.000Z",
                        "hs_timestamp": "2026-11-29T14:00:00.000Z",
                        "hs_call_direction": "OUTBOUND",
                        "hs_call_duration": "320000",
                        "hs_call_status": "COMPLETED",
                        "hubspot_owner_id": "101",
                        "hs_lastmodifieddate": "2026-11-29T14:10:00.000Z",
                    },
                    "createdAt": "2026-11-29T14:00:00.000Z",
                    "updatedAt": "2026-11-29T14:10:00.000Z",
                    "archived": False,
                }
            ],
        },
        status=200,
    )
    responses.add(responses.GET, f"{BASE}/crm/objects/{V}/calls", json={"results": []}, status=200)

    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/meetings/search",
        json={
            "total": 1,
            "results": [
                {
                    "id": "5001",
                    "properties": {
                        "hs_object_id": "5001",
                        "hs_createdate": "2026-11-25T10:00:00.000Z",
                        "hs_timestamp": "2026-11-28T16:00:00.000Z",
                        "hs_meeting_outcome": "COMPLETED",
                        "hs_meeting_start_time": "2026-11-28T16:00:00.000Z",
                        "hs_meeting_end_time": "2026-11-28T16:45:00.000Z",
                        "hubspot_owner_id": "101",
                        "hs_lastmodifieddate": "2026-11-28T16:45:00.000Z",
                    },
                    "createdAt": "2026-11-25T10:00:00.000Z",
                    "updatedAt": "2026-11-28T16:45:00.000Z",
                    "archived": False,
                }
            ],
        },
        status=200,
    )
    responses.add(responses.GET, f"{BASE}/crm/objects/{V}/meetings", json={"results": []}, status=200)

    # 5. Histories
    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/deals/batch/read",
        json={
            "results": [
                {
                    "id": "3001",
                    "properties": {"dealstage": "closedwon"},
                    "propertiesWithHistory": {
                        "dealstage": [
                            {
                                "value": "appointmentscheduled",
                                "timestamp": "2026-09-15T10:00:00.000Z",
                                "sourceType": "CRM_UI",
                            },
                            {
                                "value": "closedwon",
                                "timestamp": "2026-11-29T15:00:00.000Z",
                                "sourceType": "CRM_UI",
                            },
                        ]
                    },
                }
            ]
        },
        status=200,
    )
    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/contacts/batch/read",
        json={
            "results": [
                {
                    "id": "2001",
                    "properties": {"lifecyclestage": "opportunity"},
                    "propertiesWithHistory": {
                        "lifecyclestage": [
                            {"value": "lead", "timestamp": "2026-01-11T10:00:00.000Z", "sourceType": "CRM_UI"},
                            {
                                "value": "opportunity",
                                "timestamp": "2026-09-15T10:00:00.000Z",
                                "sourceType": "AUTOMATION_PLATFORM",
                            },
                        ]
                    },
                }
            ]
        },
        status=200,
    )

    # 6. Associations
    responses.add(
        responses.POST,
        f"{BASE}/crm/associations/{V}/deals/companies/batch/read",
        json={
            "results": [
                {
                    "from": {"id": "3001"},
                    "to": [
                        {
                            "toObjectId": "1001",
                            "associationTypes": [{"category": "HUBSPOT_DEFINED", "typeId": 5, "label": "Primary"}],
                        }
                    ],
                }
            ]
        },
        status=200,
    )
    responses.add(
        responses.POST,
        f"{BASE}/crm/associations/{V}/deals/contacts/batch/read",
        json={
            "results": [
                {
                    "from": {"id": "3001"},
                    "to": [
                        {
                            "toObjectId": "2001",
                            "associationTypes": [{"category": "HUBSPOT_DEFINED", "typeId": 3, "label": None}],
                        }
                    ],
                }
            ]
        },
        status=200,
    )

    landing = LocalLanding(tmp_path / "landing")
    state = WatermarkStore(tmp_path / "state" / "wm.json")
    extractor = HubSpotExtractor(_client(), landing, state, overlap_minutes=10)

    counts = extractor.run(batch_id="b1", extracted_at=datetime(2026, 12, 1, 0, 0, 0))
    assert set(counts.keys()) == set(ALL_TABLES)
    assert counts["owners"] == 2
    assert counts["pipeline_stages"] == 3
    assert counts["deals"] == 2
    assert counts["deal_stage_history"] == 2
    assert counts["deal_company_associations"] == 1

    # Verify history and association batch/reads ONLY requested active deal "3001" (not archived "3002")
    for suffix in (
        f"/crm/objects/{V}/deals/batch/read",
        f"/crm/associations/{V}/deals/companies/batch/read",
        f"/crm/associations/{V}/deals/contacts/batch/read",
    ):
        matching = [c for c in responses.calls if c.request.url.endswith(suffix)]
        assert len(matching) == 1
        sent_ids = [item["id"] for item in json.loads(matching[0].request.body)["inputs"]]
        assert sent_ids == ["3001"], f"Archived deal leaked into {suffix}: {sent_ids}"

    # Validate every landed Parquet file conforms strictly to schemas.py
    for tbl_name in ALL_TABLES:
        path = tmp_path / "landing" / "hubspot" / tbl_name / "b1.parquet"
        assert path.exists()
        tbl = pq.read_table(path)
        validate_table_schema(tbl_name, tbl)

    # Verify stage metadata fallback:
    # closedwon -> is_closed=True, is_won=True; closedlost -> is_closed=True, is_won=False
    stages_tbl = pq.read_table(tmp_path / "landing" / "hubspot" / "pipeline_stages" / "b1.parquet").to_pylist()
    by_stage = {r["stage_id"]: r for r in stages_tbl}
    assert by_stage["appointmentscheduled"]["is_closed"] is False
    assert by_stage["appointmentscheduled"]["probability"] == Decimal("0.20")
    assert by_stage["closedwon"]["is_closed"] is True
    assert by_stage["closedwon"]["is_won"] is True
    assert by_stage["closedlost"]["is_closed"] is True
    assert by_stage["closedlost"]["is_won"] is False

    # Verify properties kept as raw strings (including empty string "")
    deals_rows = pq.read_table(tmp_path / "landing" / "hubspot" / "deals" / "b1.parquet").to_pylist()
    deals_by_id = {r["deal_id"]: r for r in deals_rows}
    assert deals_by_id["3001"]["amount"] == "18500.00"
    assert deals_by_id["3002"]["amount"] == ""
    assert deals_by_id["3002"]["archived"] is True

    # Run 2 (incremental deals + associations bundle): must query GTE (watermark - 10 minutes)
    expected_wm = datetime(2026, 11, 30, 12, 0, 0)
    assert state.get_watermark("deals") == expected_wm
    expected_overlap_ms = str(to_ms_epoch(expected_wm - timedelta(minutes=10)))

    responses.reset()
    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/deals/search",
        json={
            "total": 1,
            "results": [
                {
                    "id": "3001",
                    "properties": {
                        "hs_object_id": "3001",
                        "dealname": "Solis HVAC - FieldOps",
                        "amount": "19500.00",
                        "createdate": "2026-09-15T10:00:00.000Z",
                        "hs_lastmodifieddate": "2026-12-01T08:00:00.000Z",
                    },
                    "createdAt": "2026-09-15T10:00:00.000Z",
                    "updatedAt": "2026-12-01T08:00:00.000Z",
                    "archived": False,
                }
            ],
        },
        status=200,
    )
    responses.add(responses.GET, f"{BASE}/crm/objects/{V}/deals", json={"results": []}, status=200)
    responses.add(
        responses.POST,
        f"{BASE}/crm/associations/{V}/deals/companies/batch/read",
        json={"results": []},
        status=200,
    )
    responses.add(
        responses.POST,
        f"{BASE}/crm/associations/{V}/deals/contacts/batch/read",
        json={"results": []},
        status=200,
    )

    counts_2 = extractor.run(
        tables=["deals", "deal_company_associations", "deal_contact_associations"],
        batch_id="b2",
        extracted_at=datetime(2026, 12, 1, 9, 0, 0),
    )
    assert counts_2 == {
        "deals": 1,
        "deal_company_associations": 0,
        "deal_contact_associations": 0,
    }
    search_body = json.loads(responses.calls[0].request.body)
    assert search_body["filterGroups"][0]["filters"][0] == {
        "propertyName": "hs_lastmodifieddate",
        "operator": "GTE",
        "value": expected_overlap_ms,
    }
    assert state.get_watermark("deals") == datetime(2026, 12, 1, 8, 0, 0)


@responses.activate
def test_archived_sweep_ids_excluded_from_history_and_associations(tmp_path: Path) -> None:
    """When Search returns 0 active records and archived sweep returns records, no batch/read calls fire."""
    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/deals/search",
        json={"total": 0, "results": []},
        status=200,
    )
    responses.add(
        responses.GET,
        f"{BASE}/crm/objects/{V}/deals",
        json={
            "results": [
                {
                    "id": "3999",
                    "properties": {
                        "hs_object_id": "3999",
                        "dealname": "Recycled Deal",
                        "createdate": "2026-02-01T09:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-20T09:00:00.000Z",
                    },
                    "createdAt": "2026-02-01T09:00:00.000Z",
                    "updatedAt": "2026-11-20T09:00:00.000Z",
                    "archived": True,
                    "archivedAt": "2026-11-20T09:00:00.000Z",
                }
            ]
        },
        status=200,
    )
    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/contacts/search",
        json={"total": 0, "results": []},
        status=200,
    )
    responses.add(
        responses.GET,
        f"{BASE}/crm/objects/{V}/contacts",
        json={
            "results": [
                {
                    "id": "2999",
                    "properties": {
                        "hs_object_id": "2999",
                        "email": "deleted@solishvac.example",
                        "createdate": "2026-02-01T09:00:00.000Z",
                        "lastmodifieddate": "2026-11-20T09:00:00.000Z",
                    },
                    "createdAt": "2026-02-01T09:00:00.000Z",
                    "updatedAt": "2026-11-20T09:00:00.000Z",
                    "archived": True,
                    "archivedAt": "2026-11-20T09:00:00.000Z",
                }
            ]
        },
        status=200,
    )

    landing = LocalLanding(tmp_path / "landing")
    state = WatermarkStore(tmp_path / "state" / "wm.json")
    extractor = HubSpotExtractor(_client(), landing, state, overlap_minutes=10)

    counts = extractor.run(
        tables=[
            "deals",
            "contacts",
            "deal_stage_history",
            "contact_lifecycle_history",
            "deal_company_associations",
            "deal_contact_associations",
        ],
        batch_id="b_arch",
        extracted_at=datetime(2026, 12, 2, 0, 0, 0),
    )

    assert counts["deals"] == 1
    assert counts["contacts"] == 1
    assert counts["deal_stage_history"] == 0
    assert counts["contact_lifecycle_history"] == 0
    assert counts["deal_company_associations"] == 0
    assert counts["deal_contact_associations"] == 0
    assert not any("batch/read" in c.request.url for c in responses.calls)


@responses.activate
def test_extractor_in_batch_dedup_window_boundary_and_archived_sweep(tmp_path: Path) -> None:
    """In-batch dedup across search window boundary + archived sweep keeps latest updated_at, then archived."""
    search_url = f"{BASE}/crm/objects/{V}/deals/search"

    # Window 1 hits window_cap=2 -> slices at 2026-11-30T10:05:00.000Z
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 3,
            "results": [
                {
                    "id": "3001",
                    "properties": {
                        "hs_object_id": "3001",
                        "dealname": "Deal 3001 Active",
                        "amount": "10000.00",
                        "createdate": "2026-10-01T09:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T10:00:00.000Z",
                    },
                    "createdAt": "2026-10-01T09:00:00.000Z",
                    "updatedAt": "2026-11-30T10:00:00.000Z",
                    "archived": False,
                },
                {
                    "id": "3002",
                    "properties": {
                        "hs_object_id": "3002",
                        "dealname": "Deal 3002 Stale Boundary",
                        "amount": "20000.00",
                        "createdate": "2026-10-01T09:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T10:05:00.000Z",
                    },
                    "createdAt": "2026-10-01T09:00:00.000Z",
                    "updatedAt": "2026-11-30T10:05:00.000Z",
                    "archived": False,
                },
            ],
            "paging": {"next": {"after": "2", "link": f"{search_url}?after=2"}},
        },
        status=200,
    )
    # Window 2 repeats "3002" with a NEWER updatedAt, plus "3003"
    responses.add(
        responses.POST,
        search_url,
        json={
            "total": 2,
            "results": [
                {
                    "id": "3002",
                    "properties": {
                        "hs_object_id": "3002",
                        "dealname": "Deal 3002 Newer Boundary",
                        "amount": "22000.00",
                        "createdate": "2026-10-01T09:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T10:06:00.000Z",
                    },
                    "createdAt": "2026-10-01T09:00:00.000Z",
                    "updatedAt": "2026-11-30T10:06:00.000Z",
                    "archived": False,
                },
                {
                    "id": "3003",
                    "properties": {
                        "hs_object_id": "3003",
                        "dealname": "Deal 3003 Just Archived",
                        "amount": "30000.00",
                        "createdate": "2026-10-01T09:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T10:10:00.000Z",
                    },
                    "createdAt": "2026-10-01T09:00:00.000Z",
                    "updatedAt": "2026-11-30T10:10:00.000Z",
                    "archived": False,
                },
            ],
        },
        status=200,
    )
    # Archived sweep:
    # - "3003" has exact same updatedAt -> tie-breaker keeps archived=True
    # - "3001" has older updatedAt -> newer active row (10:00) wins over stale archived (09:00)
    # - "3004" exists only in archived sweep
    responses.add(
        responses.GET,
        f"{BASE}/crm/objects/{V}/deals",
        json={
            "results": [
                {
                    "id": "3003",
                    "properties": {
                        "hs_object_id": "3003",
                        "dealname": "Deal 3003 Just Archived",
                        "amount": "30000.00",
                        "createdate": "2026-10-01T09:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T10:10:00.000Z",
                    },
                    "createdAt": "2026-10-01T09:00:00.000Z",
                    "updatedAt": "2026-11-30T10:10:00.000Z",
                    "archived": True,
                    "archivedAt": "2026-11-30T10:10:00.000Z",
                },
                {
                    "id": "3001",
                    "properties": {
                        "hs_object_id": "3001",
                        "dealname": "Deal 3001 Stale Archived",
                        "amount": "9000.00",
                        "createdate": "2026-10-01T09:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T09:00:00.000Z",
                    },
                    "createdAt": "2026-10-01T09:00:00.000Z",
                    "updatedAt": "2026-11-30T09:00:00.000Z",
                    "archived": True,
                    "archivedAt": "2026-11-30T09:00:00.000Z",
                },
                {
                    "id": "3004",
                    "properties": {
                        "hs_object_id": "3004",
                        "dealname": "Deal 3004 Archived Only",
                        "amount": "",
                        "createdate": "2026-08-01T09:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-29T09:00:00.000Z",
                    },
                    "createdAt": "2026-08-01T09:00:00.000Z",
                    "updatedAt": "2026-11-29T09:00:00.000Z",
                    "archived": True,
                    "archivedAt": "2026-11-29T09:00:00.000Z",
                },
            ]
        },
        status=200,
    )
    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/deals/batch/read",
        json={"results": []},
        status=200,
    )
    responses.add(
        responses.POST,
        f"{BASE}/crm/associations/{V}/deals/companies/batch/read",
        json={"results": []},
        status=200,
    )
    responses.add(
        responses.POST,
        f"{BASE}/crm/associations/{V}/deals/contacts/batch/read",
        json={"results": []},
        status=200,
    )

    landing = LocalLanding(tmp_path / "landing")
    state = WatermarkStore(tmp_path / "state" / "wm.json")
    extractor = HubSpotExtractor(_client(), landing, state, overlap_minutes=10, window_cap=2)

    counts = extractor.run(
        tables=[
            "deals",
            "deal_stage_history",
            "deal_company_associations",
            "deal_contact_associations",
        ],
        batch_id="b_dedup",
        extracted_at=datetime(2026, 12, 1, 0, 0, 0),
    )

    assert counts["deals"] == 4
    rows = pq.read_table(tmp_path / "landing" / "hubspot" / "deals" / "b_dedup.parquet").to_pylist()
    assert len(rows) == 4
    by_id = {r["deal_id"]: r for r in rows}
    assert set(by_id.keys()) == {"3001", "3002", "3003", "3004"}

    assert by_id["3001"]["archived"] is False
    assert by_id["3001"]["amount"] == "10000.00"
    assert by_id["3002"]["amount"] == "22000.00"
    assert by_id["3002"]["updated_at"] == datetime(2026, 11, 30, 10, 6, 0)
    assert by_id["3003"]["archived"] is True
    assert by_id["3004"]["archived"] is True

    # Only winning active deal IDs ("3001", "3002") should be sent to history & association batch/reads
    for suffix in (
        f"/crm/objects/{V}/deals/batch/read",
        f"/crm/associations/{V}/deals/companies/batch/read",
        f"/crm/associations/{V}/deals/contacts/batch/read",
    ):
        call = next(c for c in responses.calls if c.request.url.endswith(suffix))
        sent_ids = [item["id"] for item in json.loads(call.request.body)["inputs"]]
        assert sent_ids == ["3001", "3002"]


def test_extractor_requires_deals_and_both_association_tables_together(tmp_path: Path) -> None:
    landing = LocalLanding(tmp_path / "landing")
    state = WatermarkStore(tmp_path / "state" / "wm.json")
    extractor = HubSpotExtractor(_client(), landing, state)

    for bad_subset in (
        ["deals"],
        ["deals", "deal_company_associations"],
        ["deals", "deal_contact_associations"],
        ["deal_company_associations"],
        ["deal_contact_associations"],
    ):
        with pytest.raises(ValueError, match="must be requested together"):
            extractor.run(tables=bad_subset, batch_id="b_bad", extracted_at=datetime(2026, 12, 1, 0, 0, 0))


@responses.activate
def test_extractor_batch_is_all_or_nothing_when_association_read_fails(tmp_path: Path) -> None:
    """If an association read fails after deals succeed, no Parquet file or state file is written."""
    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/deals/search",
        json={
            "total": 1,
            "results": [
                {
                    "id": "3001",
                    "properties": {
                        "hs_object_id": "3001",
                        "dealname": "Solis HVAC - FieldOps",
                        "amount": "18500.00",
                        "createdate": "2026-09-15T10:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T12:00:00.000Z",
                    },
                    "createdAt": "2026-09-15T10:00:00.000Z",
                    "updatedAt": "2026-11-30T12:00:00.000Z",
                    "archived": False,
                }
            ],
        },
        status=200,
    )
    responses.add(responses.GET, f"{BASE}/crm/objects/{V}/deals", json={"results": []}, status=200)
    responses.add(
        responses.POST,
        f"{BASE}/crm/associations/{V}/deals/companies/batch/read",
        json={"results": []},
        status=200,
    )
    responses.add(
        responses.POST,
        f"{BASE}/crm/associations/{V}/deals/contacts/batch/read",
        json={"status": "error", "message": "bad request"},
        status=400,
    )

    landing_dir = tmp_path / "landing"
    state_path = tmp_path / "state" / "wm.json"
    extractor = HubSpotExtractor(_client(), LocalLanding(landing_dir), WatermarkStore(state_path))

    with pytest.raises(HubSpotAPIError, match="400"):
        extractor.run(
            tables=["deals", "deal_company_associations", "deal_contact_associations"],
            batch_id="b_fail",
            extracted_at=datetime(2026, 12, 1, 0, 0, 0),
        )

    assert not list(landing_dir.rglob("*.parquet"))
    assert not state_path.exists()
    assert extractor.state.get_watermark("deals") is None


@responses.activate
def test_full_refresh_can_lower_stored_watermark(tmp_path: Path) -> None:
    """A --full-refresh run passes force=True so a too-high stored watermark can be lowered."""
    state_path = tmp_path / "state" / "wm.json"
    state = WatermarkStore(state_path)
    state.update("companies", datetime(2026, 12, 10, 0, 0, 0), "b_future", 1, now=datetime(2026, 12, 10, 0, 0, 0))
    state.save()

    responses.add(
        responses.POST,
        f"{BASE}/crm/objects/{V}/companies/search",
        json={
            "total": 1,
            "results": [
                {
                    "id": "1001",
                    "properties": {
                        "hs_object_id": "1001",
                        "name": "Solis HVAC",
                        "createdate": "2026-01-10T10:00:00.000Z",
                        "hs_lastmodifieddate": "2026-11-30T10:00:00.000Z",
                    },
                    "createdAt": "2026-01-10T10:00:00.000Z",
                    "updatedAt": "2026-11-30T10:00:00.000Z",
                    "archived": False,
                }
            ],
        },
        status=200,
    )
    responses.add(responses.GET, f"{BASE}/crm/objects/{V}/companies", json={"results": []}, status=200)

    extractor = HubSpotExtractor(_client(), LocalLanding(tmp_path / "landing"), state)
    counts = extractor.run(
        tables=["companies"],
        full_refresh=True,
        batch_id="b_reset",
        extracted_at=datetime(2026, 12, 1, 0, 0, 0),
    )

    assert counts == {"companies": 1}
    search_body = json.loads(responses.calls[0].request.body)
    assert "filterGroups" not in search_body
    expected_wm = datetime(2026, 11, 30, 10, 0, 0)
    assert state.get_watermark("companies") == expected_wm
    assert WatermarkStore(state_path).get_watermark("companies") == expected_wm


def test_dedupe_by_key_keeps_last_occurrence() -> None:
    ts1 = datetime(2026, 11, 1, 10, 0, 0)
    ts2 = datetime(2026, 11, 2, 10, 0, 0)
    rows = [
        {"deal_id": "3001", "entered_at": ts1, "stage": "qualified", "source_type": "CRM_UI"},
        {"deal_id": "3001", "entered_at": ts2, "stage": "closedwon", "source_type": "CRM_UI"},
        {"deal_id": "3001", "entered_at": ts1, "stage": "qualified", "source_type": "API"},
    ]

    deduped = _dedupe_by_key(rows, ("deal_id", "entered_at", "stage"))
    assert len(deduped) == 2
    by_key = {(r["deal_id"], r["entered_at"], r["stage"]): r for r in deduped}
    assert by_key[("3001", ts1, "qualified")]["source_type"] == "API"
    assert by_key[("3001", ts2, "closedwon")]["source_type"] == "CRM_UI"
