"""Incremental HubSpot CRM extractor enforcing the PyArrow landing contract."""

from __future__ import annotations

import logging
import uuid
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from ingestion.hubspot_client import HubSpotClient
from ingestion.landing import LandingBackend
from ingestion.schemas import (
    ALL_TABLES,
    ASSOC_DEAL_TO_COMPANY_PRIMARY,
    CURSOR_PROPERTY,
    OBJECT_PROPERTIES,
    coerce_decimal,
    parse_hubspot_timestamp,
    records_to_table,
    to_ms_epoch,
)
from ingestion.state import WatermarkStore

logger = logging.getLogger(__name__)

INCREMENTAL_OBJECTS: tuple[str, ...] = ("companies", "contacts", "deals", "calls", "meetings")
PROPERTY_OBJECTS: tuple[str, ...] = ("companies", "contacts", "deals", "calls", "meetings")
DEAL_ASSOCIATION_BUNDLE: frozenset[str] = frozenset(
    {"deals", "deal_company_associations", "deal_contact_associations"}
)
OBJECT_ID_COLUMN: dict[str, str] = {
    "companies": "company_id",
    "contacts": "contact_id",
    "deals": "deal_id",
    "calls": "call_id",
    "meetings": "meeting_id",
}
COMPOSITE_KEY_COLUMNS: dict[str, tuple[str, ...]] = {
    "pipeline_stages": ("pipeline_id", "stage_id"),
    "property_definitions": ("object_type", "property_name", "option_value"),
    "deal_stage_history": ("deal_id", "entered_at", "stage"),
    "contact_lifecycle_history": ("contact_id", "entered_at", "lifecyclestage"),
    "deal_company_associations": ("deal_id", "company_id", "type_id"),
    "deal_contact_associations": ("deal_id", "contact_id", "type_id"),
}


def make_batch_id(extracted_at: datetime | None = None) -> str:
    """Create a unique, lexicographically sortable batch ID for immutable Parquet files."""
    ts = extracted_at or datetime.now(tz=UTC).replace(tzinfo=None)
    return f"{ts.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"


def _opt_str(value: Any) -> str | None:
    if value is None:
        return None
    return str(value)


def _opt_int(value: Any) -> int | None:
    if value is None or str(value).strip() == "":
        return None
    return int(value)


# ----------------------------------------------------------------------
# Normalizers: raw HubSpot JSON -> Bronze contract rows
# ----------------------------------------------------------------------


def normalize_owner(raw: dict[str, Any], extracted_at: datetime, batch_id: str) -> dict[str, Any]:
    teams = raw.get("teams") or []
    primary_team = next((t for t in teams if t.get("primary")), teams[0] if teams else None)
    return {
        "owner_id": str(raw["id"]),
        "email": _opt_str(raw.get("email")),
        "first_name": _opt_str(raw.get("firstName")),
        "last_name": _opt_str(raw.get("lastName")),
        "user_id": _opt_int(raw.get("userId")),
        "team_id": _opt_str(primary_team.get("id")) if primary_team else None,
        "team_name": _opt_str(primary_team.get("name")) if primary_team else None,
        "archived": bool(raw.get("archived", False)),
        "created_at": parse_hubspot_timestamp(raw.get("createdAt")),
        "updated_at": parse_hubspot_timestamp(raw.get("updatedAt")),
        "_extracted_at": extracted_at,
        "_batch_id": batch_id,
    }


def normalize_pipeline_stages(
    pipelines: Sequence[dict[str, Any]],
    extracted_at: datetime,
    batch_id: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for pipeline in pipelines:
        pipeline_id = str(pipeline["id"])
        pipeline_label = str(pipeline.get("label", pipeline_id))
        pipeline_order = int(pipeline.get("displayOrder", 0))
        pipeline_archived = bool(pipeline.get("archived", False))

        for stage in pipeline.get("stages") or []:
            metadata = stage.get("metadata") or {}
            prob = coerce_decimal(metadata.get("probability"), scale=2)
            is_closed_raw = metadata.get("isClosed")
            if is_closed_raw is not None and str(is_closed_raw).strip() != "":
                is_closed = str(is_closed_raw).strip().lower() == "true"
            else:
                is_closed = prob in (Decimal("0.00"), Decimal("1.00"))
            is_won = bool(is_closed and prob == Decimal("1.00"))

            rows.append(
                {
                    "pipeline_id": pipeline_id,
                    "pipeline_label": pipeline_label,
                    "pipeline_display_order": pipeline_order,
                    "pipeline_archived": pipeline_archived,
                    "stage_id": str(stage["id"]),
                    "stage_label": str(stage.get("label", stage["id"])),
                    "stage_display_order": int(stage.get("displayOrder", 0)),
                    "probability": prob,
                    "is_closed": is_closed,
                    "is_won": is_won,
                    "stage_archived": bool(stage.get("archived", False)),
                    "created_at": parse_hubspot_timestamp(stage.get("createdAt")),
                    "updated_at": parse_hubspot_timestamp(stage.get("updatedAt")),
                    "_extracted_at": extracted_at,
                    "_batch_id": batch_id,
                }
            )
    return rows


def normalize_property_definitions(
    object_type: str,
    raw_properties: Sequence[dict[str, Any]],
    extracted_at: datetime,
    batch_id: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for prop in raw_properties:
        base = {
            "object_type": object_type,
            "property_name": str(prop["name"]),
            "property_label": _opt_str(prop.get("label")),
            "property_type": _opt_str(prop.get("type")),
            "field_type": _opt_str(prop.get("fieldType")),
            "group_name": _opt_str(prop.get("groupName")),
            "archived": bool(prop.get("archived", False)),
            "_extracted_at": extracted_at,
            "_batch_id": batch_id,
        }
        options = prop.get("options") or []
        if not options:
            rows.append(
                {
                    **base,
                    "option_value": "",
                    "option_label": None,
                    "option_display_order": None,
                    "option_hidden": False,
                }
            )
        else:
            for opt in options:
                rows.append(
                    {
                        **base,
                        "option_value": str(opt.get("value", "")),
                        "option_label": _opt_str(opt.get("label")),
                        "option_display_order": _opt_int(opt.get("displayOrder")),
                        "option_hidden": bool(opt.get("hidden", False)),
                    }
                )
    return rows


def normalize_crm_object(
    table_name: str,
    raw: dict[str, Any],
    extracted_at: datetime,
    batch_id: str,
) -> dict[str, Any]:
    """Normalize a HubSpot CRM object while keeping all property values as raw strings."""
    props = raw.get("properties") or {}
    row: dict[str, Any] = {
        OBJECT_ID_COLUMN[table_name]: str(raw["id"]),
    }
    for prop_name in OBJECT_PROPERTIES[table_name]:
        val = props.get(prop_name)
        row[prop_name] = None if val is None else str(val)

    row["created_at"] = parse_hubspot_timestamp(raw.get("createdAt"))
    row["updated_at"] = parse_hubspot_timestamp(raw.get("updatedAt"))
    row["archived"] = bool(raw.get("archived", False))
    row["archived_at"] = parse_hubspot_timestamp(raw.get("archivedAt"))
    row["_extracted_at"] = extracted_at
    row["_batch_id"] = batch_id
    return row


def normalize_property_history(
    records: Sequence[dict[str, Any]],
    *,
    id_column: str,
    property_name: str,
    value_column: str,
    extracted_at: datetime,
    batch_id: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for rec in records:
        record_id = str(rec["id"])
        history_map = rec.get("propertiesWithHistory") or {}
        entries = history_map.get(property_name) or []
        for entry in entries:
            val = entry.get("value")
            entered_at = parse_hubspot_timestamp(entry.get("timestamp"))
            if val is None or str(val) == "" or entered_at is None:
                continue
            rows.append(
                {
                    id_column: record_id,
                    value_column: str(val),
                    "entered_at": entered_at,
                    "source_type": _opt_str(entry.get("sourceType")),
                    "source_id": _opt_str(entry.get("sourceId")),
                    "updated_by_user_id": _opt_int(entry.get("updatedByUserId")),
                    "_extracted_at": extracted_at,
                    "_batch_id": batch_id,
                }
            )
    return rows


def normalize_deal_company_associations(
    results: Sequence[dict[str, Any]],
    extracted_at: datetime,
    batch_id: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in results:
        deal_id = str((item.get("from") or {}).get("id", ""))
        if not deal_id:
            continue
        for assoc in item.get("to") or []:
            company_id = str(assoc.get("toObjectId", assoc.get("id", "")))
            if not company_id:
                continue
            assoc_types = assoc.get("associationTypes") or []
            for atype in assoc_types:
                type_id = int(atype["typeId"])
                rows.append(
                    {
                        "deal_id": deal_id,
                        "company_id": company_id,
                        "type_id": type_id,
                        "label": _opt_str(atype.get("label")),
                        "category": str(atype.get("category", "HUBSPOT_DEFINED")),
                        "is_primary": type_id == ASSOC_DEAL_TO_COMPANY_PRIMARY,
                        "_extracted_at": extracted_at,
                        "_batch_id": batch_id,
                    }
                )
    return rows


def normalize_deal_contact_associations(
    results: Sequence[dict[str, Any]],
    extracted_at: datetime,
    batch_id: str,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for item in results:
        deal_id = str((item.get("from") or {}).get("id", ""))
        if not deal_id:
            continue
        for assoc in item.get("to") or []:
            contact_id = str(assoc.get("toObjectId", assoc.get("id", "")))
            if not contact_id:
                continue
            assoc_types = assoc.get("associationTypes") or []
            for atype in assoc_types:
                rows.append(
                    {
                        "deal_id": deal_id,
                        "contact_id": contact_id,
                        "type_id": int(atype["typeId"]),
                        "label": _opt_str(atype.get("label")),
                        "category": str(atype.get("category", "HUBSPOT_DEFINED")),
                        "_extracted_at": extracted_at,
                        "_batch_id": batch_id,
                    }
                )
    return rows


def _dedupe_batch_rows(rows: Iterable[dict[str, Any]], id_column: str) -> list[dict[str, Any]]:
    """Deduplicate rows within a single batch (e.g. search-window boundary + archived sweep)."""
    by_id: dict[str, dict[str, Any]] = {}
    for row in rows:
        rid = row[id_column]
        existing = by_id.get(rid)
        if existing is None:
            by_id[rid] = row
            continue
        cur_ts = row.get("updated_at") or datetime.min
        prev_ts = existing.get("updated_at") or datetime.min
        if (cur_ts, bool(row.get("archived", False))) >= (prev_ts, bool(existing.get("archived", False))):
            by_id[rid] = row
    return list(by_id.values())


def _dedupe_by_key(rows: Iterable[dict[str, Any]], key_columns: Sequence[str]) -> list[dict[str, Any]]:
    """Deduplicate rows within a single batch on a composite natural key, keeping the last occurrence."""
    by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in rows:
        key = tuple(row[col] for col in key_columns)
        by_key[key] = row
    return list(by_key.values())


# ----------------------------------------------------------------------
# Extractor orchestration
# ----------------------------------------------------------------------


class HubSpotExtractor:
    """Orchestrates full-refresh reference tables and incremental HubSpot CRM extraction."""

    def __init__(
        self,
        client: HubSpotClient,
        landing: LandingBackend,
        state: WatermarkStore,
        *,
        overlap_minutes: int = 10,
        window_cap: int = 9800,
    ) -> None:
        self.client = client
        self.landing = landing
        self.state = state
        self.overlap_minutes = overlap_minutes
        self.window_cap = window_cap

    def _write(self, table_name: str, rows: list[dict[str, Any]], batch_id: str) -> int:
        table = records_to_table(table_name, rows)
        dest = self.landing.write_table(table_name, table, batch_id)
        logger.info("Landed %s (%d rows) -> %s", table_name, table.num_rows, dest)
        return table.num_rows

    def run(
        self,
        *,
        tables: Sequence[str] | None = None,
        full_refresh: bool = False,
        batch_id: str | None = None,
        extracted_at: datetime | None = None,
    ) -> dict[str, int]:
        """Extract selected (or all) HubSpot tables and persist updated watermarks.

        Extraction is all-or-nothing per batch: every API read completes in memory before any
        Parquet file is written, and watermark state is updated and persisted once after all
        writes succeed.
        """
        requested = set(ALL_TABLES if tables is None else tables)
        unknown = requested - set(ALL_TABLES)
        if unknown:
            raise ValueError(f"Unknown table(s): {sorted(unknown)}")

        deal_bundle_selected = requested & DEAL_ASSOCIATION_BUNDLE
        if deal_bundle_selected and deal_bundle_selected != DEAL_ASSOCIATION_BUNDLE:
            missing = sorted(DEAL_ASSOCIATION_BUNDLE - deal_bundle_selected)
            raise ValueError(
                "Tables 'deals', 'deal_company_associations', and 'deal_contact_associations' "
                f"must be requested together (all three or none); missing: {missing}"
            )

        ts = extracted_at or datetime.now(tz=UTC).replace(tzinfo=None)
        bid = batch_id or make_batch_id(ts)
        staged: list[tuple[str, list[dict[str, Any]]]] = []
        pending_watermarks: list[tuple[str, datetime]] = []

        # 1. Full-refresh reference tables
        if "owners" in requested:
            raw_owners = self.client.list_owners(archived=False) + self.client.list_owners(archived=True)
            owner_rows = _dedupe_batch_rows(
                (normalize_owner(r, ts, bid) for r in raw_owners),
                id_column="owner_id",
            )
            staged.append(("owners", owner_rows))

        if "pipeline_stages" in requested:
            pipelines = self.client.list_deal_pipelines()
            stage_rows = _dedupe_by_key(
                normalize_pipeline_stages(pipelines, ts, bid),
                COMPOSITE_KEY_COLUMNS["pipeline_stages"],
            )
            staged.append(("pipeline_stages", stage_rows))

        if "property_definitions" in requested:
            prop_rows: list[dict[str, Any]] = []
            for obj in PROPERTY_OBJECTS:
                raw_props = self.client.list_properties(obj)
                prop_rows.extend(normalize_property_definitions(obj, raw_props, ts, bid))
            prop_rows = _dedupe_by_key(prop_rows, COMPOSITE_KEY_COLUMNS["property_definitions"])
            staged.append(("property_definitions", prop_rows))

        # 2. Incremental CRM objects (Search + archived list sweep)
        # Only active IDs returned by Search (not archived sweep IDs) drive history & association batch reads.
        active_ids: dict[str, list[str]] = {}
        for obj in INCREMENTAL_OBJECTS:
            needs_ids = (
                obj in requested
                or (
                    obj == "deals"
                    and bool(
                        requested
                        & {
                            "deal_stage_history",
                            "deal_company_associations",
                            "deal_contact_associations",
                        }
                    )
                )
                or (obj == "contacts" and "contact_lifecycle_history" in requested)
            )
            if not needs_ids:
                continue

            cursor_prop = CURSOR_PROPERTY[obj]
            since_dt = None if full_refresh else self.state.get_overlap_watermark(obj, self.overlap_minutes)
            since_ms = to_ms_epoch(since_dt) if since_dt is not None else None

            active_raw = list(
                self.client.search_objects_incremental(
                    obj,
                    cursor_prop,
                    OBJECT_PROPERTIES[obj],
                    since_ms=since_ms,
                    window_cap=self.window_cap,
                )
            )
            id_col = OBJECT_ID_COLUMN[obj]
            active_normalized = _dedupe_batch_rows(
                (normalize_crm_object(obj, r, ts, bid) for r in active_raw),
                id_column=id_col,
            )

            if obj in requested:
                archived_raw = list(
                    self.client.list_objects(obj, OBJECT_PROPERTIES[obj], archived=True)
                )
                normalized = _dedupe_batch_rows(
                    (*active_normalized, *(normalize_crm_object(obj, r, ts, bid) for r in archived_raw)),
                    id_column=id_col,
                )
                # Exclude records whose winning in-batch state is archived=True (batch/read skips archived).
                active_ids[obj] = [row[id_col] for row in normalized if not row["archived"]]
                staged.append((obj, normalized))
                # Record max cursor timestamp seen on active records; apply after all writes succeed.
                cursor_timestamps = [
                    dt
                    for r in active_raw
                    if (
                        dt := parse_hubspot_timestamp(
                            (r.get("properties") or {}).get(cursor_prop) or r.get("updatedAt")
                        )
                    )
                    is not None
                ]
                if cursor_timestamps:
                    pending_watermarks.append((obj, max(cursor_timestamps)))
            else:
                active_ids[obj] = [row[id_col] for row in active_normalized]

        # 3. Property histories (batch/read in chunks of 50, active records only)
        if "deal_stage_history" in requested:
            deal_ids = active_ids.get("deals", [])
            hist_records = self.client.batch_read_with_history(
                "deals",
                deal_ids,
                properties=["dealstage"],
                properties_with_history=["dealstage"],
            )
            hist_rows = _dedupe_by_key(
                normalize_property_history(
                    hist_records,
                    id_column="deal_id",
                    property_name="dealstage",
                    value_column="stage",
                    extracted_at=ts,
                    batch_id=bid,
                ),
                COMPOSITE_KEY_COLUMNS["deal_stage_history"],
            )
            staged.append(("deal_stage_history", hist_rows))

        if "contact_lifecycle_history" in requested:
            contact_ids = active_ids.get("contacts", [])
            hist_records = self.client.batch_read_with_history(
                "contacts",
                contact_ids,
                properties=["lifecyclestage"],
                properties_with_history=["lifecyclestage"],
            )
            hist_rows = _dedupe_by_key(
                normalize_property_history(
                    hist_records,
                    id_column="contact_id",
                    property_name="lifecyclestage",
                    value_column="lifecyclestage",
                    extracted_at=ts,
                    batch_id=bid,
                ),
                COMPOSITE_KEY_COLUMNS["contact_lifecycle_history"],
            )
            staged.append(("contact_lifecycle_history", hist_rows))

        # 4. Associations (batch/read in chunks of 1,000, active deals only)
        if "deal_company_associations" in requested:
            deal_ids = active_ids.get("deals", [])
            assoc_raw = self.client.batch_read_associations("deals", "companies", deal_ids)
            assoc_rows = _dedupe_by_key(
                normalize_deal_company_associations(assoc_raw, ts, bid),
                COMPOSITE_KEY_COLUMNS["deal_company_associations"],
            )
            staged.append(("deal_company_associations", assoc_rows))

        if "deal_contact_associations" in requested:
            deal_ids = active_ids.get("deals", [])
            assoc_raw = self.client.batch_read_associations("deals", "contacts", deal_ids)
            assoc_rows = _dedupe_by_key(
                normalize_deal_contact_associations(assoc_raw, ts, bid),
                COMPOSITE_KEY_COLUMNS["deal_contact_associations"],
            )
            staged.append(("deal_contact_associations", assoc_rows))

        # 5. Commit phase: write every table only after all reads succeeded (preserving table order).
        counts: dict[str, int] = {}
        for table_name, rows in staged:
            counts[table_name] = self._write(table_name, rows, bid)

        # Persist watermarks once, only after every batch file has been written.
        for obj, max_cursor_ts in pending_watermarks:
            self.state.update(obj, max_cursor_ts, bid, counts[obj], now=ts, force=full_refresh)
        self.state.save()
        return counts
