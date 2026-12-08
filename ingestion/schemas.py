"""PyArrow landing schemas and type coercion utilities (the Bronze landing contract).

Design rules:
- All timestamps land as naive UTC ``timestamp('us')`` (never nanoseconds, never timezone-aware).
- Monetary / ratio numeric reference columns use ``decimal128(18, 2)``.
- HubSpot CRM object property values (``amount``, ``annualrevenue``, ``closedate``, etc.)
  land verbatim as ``string`` so raw quirks (numeric/date strings, empty strings ``""``)
  never break Bronze extraction and are explicitly cleaned and cast in dbt staging.
- Every landed row carries ``_extracted_at`` (naive UTC timestamp) and ``_batch_id`` (string).
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

import pyarrow as pa

TIMESTAMP_US = pa.timestamp("us")
MONEY_DECIMAL = pa.decimal128(18, 2)

# HubSpot property lists requested per CRM object type.
OBJECT_PROPERTIES: dict[str, list[str]] = {
    "companies": [
        "name",
        "domain",
        "industry",
        "country",
        "city",
        "annualrevenue",
        "numberofemployees",
        "lifecyclestage",
        "hubspot_owner_id",
        "createdate",
        "hs_lastmodifieddate",
    ],
    "contacts": [
        "email",
        "firstname",
        "lastname",
        "jobtitle",
        "lifecyclestage",
        "hs_lead_status",
        "hs_analytics_source",
        "hubspot_owner_id",
        "associatedcompanyid",
        "createdate",
        "lastmodifieddate",
    ],
    "deals": [
        "dealname",
        "pipeline",
        "dealstage",
        "dealtype",
        "amount",
        "deal_currency_code",
        "closedate",
        "createdate",
        "hs_lastmodifieddate",
        "hubspot_owner_id",
        "hs_closed_lost_reason",
    ],
    "calls": [
        "hs_timestamp",
        "hs_call_title",
        "hs_call_direction",
        "hs_call_disposition",
        "hs_call_duration",
        "hs_call_status",
        "hubspot_owner_id",
        "hs_lastmodifieddate",
    ],
    "meetings": [
        "hs_timestamp",
        "hs_meeting_title",
        "hs_meeting_outcome",
        "hs_meeting_start_time",
        "hs_meeting_end_time",
        "hubspot_owner_id",
        "hs_lastmodifieddate",
    ],
}

# Incremental watermark cursor property per HubSpot CRM object.
# Contacts use ``lastmodifieddate``; all other CRM objects use ``hs_lastmodifieddate``.
CURSOR_PROPERTY: dict[str, str] = {
    "companies": "hs_lastmodifieddate",
    "contacts": "lastmodifieddate",
    "deals": "hs_lastmodifieddate",
    "calls": "hs_lastmodifieddate",
    "meetings": "hs_lastmodifieddate",
}

# Canonical HubSpot association type IDs (2026-09 API).
ASSOC_DEAL_TO_COMPANY_PRIMARY = 5
ASSOC_DEAL_TO_COMPANY_UNLABELED = 341
ASSOC_DEAL_TO_CONTACT = 3
ASSOC_CONTACT_TO_COMPANY_PRIMARY = 1

# PyArrow schemas defining the exact landing contract per table.
TABLE_SCHEMAS: dict[str, pa.Schema] = {
    "owners": pa.schema(
        [
            pa.field("owner_id", pa.string(), nullable=False),
            pa.field("email", pa.string(), nullable=True),
            pa.field("first_name", pa.string(), nullable=True),
            pa.field("last_name", pa.string(), nullable=True),
            pa.field("user_id", pa.int64(), nullable=True),
            pa.field("team_id", pa.string(), nullable=True),
            pa.field("team_name", pa.string(), nullable=True),
            pa.field("archived", pa.bool_(), nullable=False),
            pa.field("created_at", TIMESTAMP_US, nullable=True),
            pa.field("updated_at", TIMESTAMP_US, nullable=True),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "pipeline_stages": pa.schema(
        [
            pa.field("pipeline_id", pa.string(), nullable=False),
            pa.field("pipeline_label", pa.string(), nullable=False),
            pa.field("pipeline_display_order", pa.int32(), nullable=False),
            pa.field("pipeline_archived", pa.bool_(), nullable=False),
            pa.field("stage_id", pa.string(), nullable=False),
            pa.field("stage_label", pa.string(), nullable=False),
            pa.field("stage_display_order", pa.int32(), nullable=False),
            pa.field("probability", MONEY_DECIMAL, nullable=True),
            pa.field("is_closed", pa.bool_(), nullable=False),
            pa.field("is_won", pa.bool_(), nullable=False),
            pa.field("stage_archived", pa.bool_(), nullable=False),
            pa.field("created_at", TIMESTAMP_US, nullable=True),
            pa.field("updated_at", TIMESTAMP_US, nullable=True),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "property_definitions": pa.schema(
        [
            pa.field("object_type", pa.string(), nullable=False),
            pa.field("property_name", pa.string(), nullable=False),
            pa.field("property_label", pa.string(), nullable=True),
            pa.field("property_type", pa.string(), nullable=True),
            pa.field("field_type", pa.string(), nullable=True),
            pa.field("group_name", pa.string(), nullable=True),
            pa.field("option_value", pa.string(), nullable=False),
            pa.field("option_label", pa.string(), nullable=True),
            pa.field("option_display_order", pa.int32(), nullable=True),
            pa.field("option_hidden", pa.bool_(), nullable=False),
            pa.field("archived", pa.bool_(), nullable=False),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "companies": pa.schema(
        [
            pa.field("company_id", pa.string(), nullable=False),
            pa.field("name", pa.string(), nullable=True),
            pa.field("domain", pa.string(), nullable=True),
            pa.field("industry", pa.string(), nullable=True),
            pa.field("country", pa.string(), nullable=True),
            pa.field("city", pa.string(), nullable=True),
            pa.field("annualrevenue", pa.string(), nullable=True),
            pa.field("numberofemployees", pa.string(), nullable=True),
            pa.field("lifecyclestage", pa.string(), nullable=True),
            pa.field("hubspot_owner_id", pa.string(), nullable=True),
            pa.field("createdate", pa.string(), nullable=True),
            pa.field("hs_lastmodifieddate", pa.string(), nullable=True),
            pa.field("created_at", TIMESTAMP_US, nullable=True),
            pa.field("updated_at", TIMESTAMP_US, nullable=True),
            pa.field("archived", pa.bool_(), nullable=False),
            pa.field("archived_at", TIMESTAMP_US, nullable=True),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "contacts": pa.schema(
        [
            pa.field("contact_id", pa.string(), nullable=False),
            pa.field("email", pa.string(), nullable=True),
            pa.field("firstname", pa.string(), nullable=True),
            pa.field("lastname", pa.string(), nullable=True),
            pa.field("jobtitle", pa.string(), nullable=True),
            pa.field("lifecyclestage", pa.string(), nullable=True),
            pa.field("hs_lead_status", pa.string(), nullable=True),
            pa.field("hs_analytics_source", pa.string(), nullable=True),
            pa.field("hubspot_owner_id", pa.string(), nullable=True),
            pa.field("associatedcompanyid", pa.string(), nullable=True),
            pa.field("createdate", pa.string(), nullable=True),
            pa.field("lastmodifieddate", pa.string(), nullable=True),
            pa.field("created_at", TIMESTAMP_US, nullable=True),
            pa.field("updated_at", TIMESTAMP_US, nullable=True),
            pa.field("archived", pa.bool_(), nullable=False),
            pa.field("archived_at", TIMESTAMP_US, nullable=True),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "deals": pa.schema(
        [
            pa.field("deal_id", pa.string(), nullable=False),
            pa.field("dealname", pa.string(), nullable=True),
            pa.field("pipeline", pa.string(), nullable=True),
            pa.field("dealstage", pa.string(), nullable=True),
            pa.field("dealtype", pa.string(), nullable=True),
            pa.field("amount", pa.string(), nullable=True),
            pa.field("deal_currency_code", pa.string(), nullable=True),
            pa.field("closedate", pa.string(), nullable=True),
            pa.field("createdate", pa.string(), nullable=True),
            pa.field("hs_lastmodifieddate", pa.string(), nullable=True),
            pa.field("hubspot_owner_id", pa.string(), nullable=True),
            pa.field("hs_closed_lost_reason", pa.string(), nullable=True),
            pa.field("created_at", TIMESTAMP_US, nullable=True),
            pa.field("updated_at", TIMESTAMP_US, nullable=True),
            pa.field("archived", pa.bool_(), nullable=False),
            pa.field("archived_at", TIMESTAMP_US, nullable=True),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "deal_stage_history": pa.schema(
        [
            pa.field("deal_id", pa.string(), nullable=False),
            pa.field("stage", pa.string(), nullable=False),
            pa.field("entered_at", TIMESTAMP_US, nullable=False),
            pa.field("source_type", pa.string(), nullable=True),
            pa.field("source_id", pa.string(), nullable=True),
            pa.field("updated_by_user_id", pa.int64(), nullable=True),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "contact_lifecycle_history": pa.schema(
        [
            pa.field("contact_id", pa.string(), nullable=False),
            pa.field("lifecyclestage", pa.string(), nullable=False),
            pa.field("entered_at", TIMESTAMP_US, nullable=False),
            pa.field("source_type", pa.string(), nullable=True),
            pa.field("source_id", pa.string(), nullable=True),
            pa.field("updated_by_user_id", pa.int64(), nullable=True),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "deal_company_associations": pa.schema(
        [
            pa.field("deal_id", pa.string(), nullable=False),
            pa.field("company_id", pa.string(), nullable=False),
            pa.field("type_id", pa.int32(), nullable=False),
            pa.field("label", pa.string(), nullable=True),
            pa.field("category", pa.string(), nullable=False),
            pa.field("is_primary", pa.bool_(), nullable=False),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "deal_contact_associations": pa.schema(
        [
            pa.field("deal_id", pa.string(), nullable=False),
            pa.field("contact_id", pa.string(), nullable=False),
            pa.field("type_id", pa.int32(), nullable=False),
            pa.field("label", pa.string(), nullable=True),
            pa.field("category", pa.string(), nullable=False),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "calls": pa.schema(
        [
            pa.field("call_id", pa.string(), nullable=False),
            pa.field("hs_timestamp", pa.string(), nullable=True),
            pa.field("hs_call_title", pa.string(), nullable=True),
            pa.field("hs_call_direction", pa.string(), nullable=True),
            pa.field("hs_call_disposition", pa.string(), nullable=True),
            pa.field("hs_call_duration", pa.string(), nullable=True),
            pa.field("hs_call_status", pa.string(), nullable=True),
            pa.field("hubspot_owner_id", pa.string(), nullable=True),
            pa.field("hs_lastmodifieddate", pa.string(), nullable=True),
            pa.field("created_at", TIMESTAMP_US, nullable=True),
            pa.field("updated_at", TIMESTAMP_US, nullable=True),
            pa.field("archived", pa.bool_(), nullable=False),
            pa.field("archived_at", TIMESTAMP_US, nullable=True),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
    "meetings": pa.schema(
        [
            pa.field("meeting_id", pa.string(), nullable=False),
            pa.field("hs_timestamp", pa.string(), nullable=True),
            pa.field("hs_meeting_title", pa.string(), nullable=True),
            pa.field("hs_meeting_outcome", pa.string(), nullable=True),
            pa.field("hs_meeting_start_time", pa.string(), nullable=True),
            pa.field("hs_meeting_end_time", pa.string(), nullable=True),
            pa.field("hubspot_owner_id", pa.string(), nullable=True),
            pa.field("hs_lastmodifieddate", pa.string(), nullable=True),
            pa.field("created_at", TIMESTAMP_US, nullable=True),
            pa.field("updated_at", TIMESTAMP_US, nullable=True),
            pa.field("archived", pa.bool_(), nullable=False),
            pa.field("archived_at", TIMESTAMP_US, nullable=True),
            pa.field("_extracted_at", TIMESTAMP_US, nullable=False),
            pa.field("_batch_id", pa.string(), nullable=False),
        ]
    ),
}

ALL_TABLES: tuple[str, ...] = tuple(TABLE_SCHEMAS.keys())


def parse_hubspot_timestamp(value: Any) -> datetime | None:
    """Parse a HubSpot ISO-8601 Z string, ms-epoch string/int, or datetime into naive UTC."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(UTC).replace(tzinfo=None)
        return value
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value / 1000.0, tz=UTC).replace(tzinfo=None)

    raw = str(value).strip()
    if not raw:
        return None

    # Handle millisecond epoch strings (e.g. "1764633600000")
    if raw.lstrip("-").isdigit():
        return datetime.fromtimestamp(int(raw) / 1000.0, tz=UTC).replace(tzinfo=None)

    iso = raw[:-1] + "+00:00" if raw.endswith("Z") else raw
    dt = datetime.fromisoformat(iso)
    if dt.tzinfo is not None:
        return dt.astimezone(UTC).replace(tzinfo=None)
    return dt


def to_ms_epoch(dt: datetime) -> int:
    """Convert a naive UTC or tz-aware datetime to integer UTC milliseconds since epoch."""
    aware = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    return int(aware.timestamp() * 1000)


def format_iso_z(dt: datetime) -> str:
    """Format a naive UTC or tz-aware datetime as ISO-8601 UTC string ending in ``Z``."""
    naive = dt.astimezone(UTC).replace(tzinfo=None) if dt.tzinfo is not None else dt
    return naive.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def coerce_decimal(value: Any, scale: int = 2) -> Decimal | None:
    """Coerce a numeric/string value into a fixed-scale ``Decimal``, or ``None`` if empty."""
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    quant = Decimal(10) ** -scale
    try:
        return Decimal(raw).quantize(quant)
    except InvalidOperation as exc:
        raise ValueError(f"Cannot coerce {value!r} to Decimal(18,{scale})") from exc


def records_to_table(table_name: str, rows: Sequence[dict[str, Any]]) -> pa.Table:
    """Convert a sequence of row dicts into a PyArrow table strictly matching ``TABLE_SCHEMAS``."""
    if table_name not in TABLE_SCHEMAS:
        raise KeyError(f"Unknown landing table: {table_name!r}")
    schema = TABLE_SCHEMAS[table_name]
    expected_cols = set(schema.names)

    if not rows:
        arrays = [pa.array([], type=field.type) for field in schema]
        return pa.Table.from_arrays(arrays, schema=schema)

    columns: dict[str, list[Any]] = {name: [] for name in schema.names}
    for idx, row in enumerate(rows):
        extra = set(row.keys()) - expected_cols
        if extra:
            raise ValueError(f"Row {idx} for table {table_name!r} has unexpected columns: {sorted(extra)}")
        for field in schema:
            val = row.get(field.name)
            if val is None and not field.nullable:
                raise ValueError(f"Row {idx} for table {table_name!r} has null in non-nullable column {field.name!r}")
            if pa.types.is_timestamp(field.type) and val is not None:
                val = parse_hubspot_timestamp(val)
            elif pa.types.is_decimal(field.type) and val is not None:
                val = coerce_decimal(val, scale=field.type.scale)
            elif pa.types.is_string(field.type) and val is not None and not isinstance(val, str):
                val = str(val)
            columns[field.name].append(val)

    arrays = [pa.array(columns[field.name], type=field.type) for field in schema]
    table = pa.Table.from_arrays(arrays, schema=schema)
    validate_table_schema(table_name, table)
    return table


def validate_table_schema(table_name: str, table: pa.Table) -> None:
    """Assert that a PyArrow table matches the landing contract exactly."""
    expected = TABLE_SCHEMAS[table_name]
    if table.schema.names != expected.names:
        raise ValueError(
            f"Column mismatch for {table_name!r}: expected {expected.names}, got {table.schema.names}"
        )
    for exp_field, act_field in zip(expected, table.schema, strict=True):
        if act_field.type != exp_field.type:
            raise ValueError(
                f"Type mismatch on {table_name}.{exp_field.name}: expected {exp_field.type}, got {act_field.type}"
            )
        if pa.types.is_timestamp(act_field.type):
            if act_field.type.unit != "us" or act_field.type.tz is not None:
                raise ValueError(
                    f"Timestamp column {table_name}.{exp_field.name} must be naive UTC timestamp('us'), "
                    f"got {act_field.type}"
                )
        if not exp_field.nullable and table.column(exp_field.name).null_count > 0:
            raise ValueError(f"Non-nullable column {table_name}.{exp_field.name} contains nulls.")
