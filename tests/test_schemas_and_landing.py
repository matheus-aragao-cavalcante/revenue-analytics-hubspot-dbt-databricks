"""Tests for PyArrow landing schemas, timestamp/decimal coercion, config, and landing backends."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ingestion.config import Settings
from ingestion.landing import LocalLanding, VolumeLanding
from ingestion.schemas import (
    ALL_TABLES,
    TABLE_SCHEMAS,
    coerce_decimal,
    parse_hubspot_timestamp,
    records_to_table,
    validate_table_schema,
)


def test_settings_rejects_legacy_api_versions() -> None:
    with pytest.raises(ValueError, match="YYYY-MM"):
        Settings.from_env({"HUBSPOT_API_VERSION": "v3"})
    with pytest.raises(ValueError, match="YYYY-MM"):
        Settings.from_env({"HUBSPOT_API_VERSION": "v4"})
    settings = Settings.from_env({"HUBSPOT_API_VERSION": "2026-09"})
    assert settings.hubspot_api_version == "2026-09"


def test_settings_state_dir_and_state_path_override() -> None:
    assert Settings.from_env({}).state_path == Path("data/state/hubspot_watermarks.json")
    assert Settings.from_env({"STATE_DIR": "live/state"}).state_path == Path("live/state/hubspot_watermarks.json")
    overridden = Settings.from_env({"STATE_DIR": "live/state", "STATE_PATH": "custom/wm.json"})
    assert overridden.state_path == Path("custom/wm.json")


def test_all_schemas_enforce_naive_utc_us_timestamps_and_audit_columns() -> None:
    for table_name, schema in TABLE_SCHEMAS.items():
        assert "_extracted_at" in schema.names, table_name
        assert "_batch_id" in schema.names, table_name
        for field in schema:
            if pa.types.is_timestamp(field.type):
                assert field.type == pa.timestamp("us"), f"{table_name}.{field.name} must be naive UTC timestamp('us')"
                assert field.type.tz is None

    # Empty tables must conform to exact schema for every landed table.
    for table_name in ALL_TABLES:
        empty = records_to_table(table_name, [])
        assert empty.num_rows == 0
        validate_table_schema(table_name, empty)

    assert TABLE_SCHEMAS["pipeline_stages"].field("probability").type == pa.decimal128(18, 2)


def test_parse_hubspot_timestamp_handles_z_offsets_epoch_and_blanks() -> None:
    assert parse_hubspot_timestamp("2026-09-15T14:30:00.123Z") == datetime(2026, 9, 15, 14, 30, 0, 123000)
    assert parse_hubspot_timestamp("2026-09-15T11:30:00-03:00") == datetime(2026, 9, 15, 14, 30, 0)
    assert parse_hubspot_timestamp("1764633600000") == datetime(2025, 12, 2, 0, 0, 0)
    assert parse_hubspot_timestamp(1764633600000) == datetime(2025, 12, 2, 0, 0, 0)
    aware = datetime(2026, 1, 1, 9, 0, 0, tzinfo=timezone(timedelta(hours=-3)))
    assert parse_hubspot_timestamp(aware) == datetime(2026, 1, 1, 12, 0, 0)
    assert parse_hubspot_timestamp("") is None
    assert parse_hubspot_timestamp("   ") is None
    assert parse_hubspot_timestamp(None) is None


def test_coerce_decimal() -> None:
    assert coerce_decimal("0.2") == Decimal("0.20")
    assert coerce_decimal("1.0") == Decimal("1.00")
    assert coerce_decimal("") is None
    assert coerce_decimal(None) is None
    with pytest.raises(ValueError):
        coerce_decimal("not-a-number")


def test_records_to_table_rejects_extra_columns_and_non_nullable_nulls() -> None:
    now = datetime(2026, 12, 1, 0, 0, 0)
    with pytest.raises(ValueError, match="unexpected columns"):
        records_to_table(
            "owners",
            [{"owner_id": "1", "archived": False, "_extracted_at": now, "_batch_id": "b1", "bogus": "x"}],
        )
    with pytest.raises(ValueError, match="non-nullable column"):
        records_to_table(
            "owners",
            [{"owner_id": None, "archived": False, "_extracted_at": now, "_batch_id": "b1"}],
        )


def test_local_landing_round_trip(tmp_path: Path) -> None:
    landing = LocalLanding(tmp_path)
    now = datetime(2026, 12, 1, 12, 0, 0)
    tbl = records_to_table(
        "owners",
        [
            {
                "owner_id": "101",
                "email": "camila.rocha@quillfield.example",
                "first_name": "Camila",
                "last_name": "Rocha",
                "user_id": 5001,
                "team_id": "team_smb",
                "team_name": "SMB",
                "archived": False,
                "created_at": now,
                "updated_at": now,
                "_extracted_at": now,
                "_batch_id": "20261201T120000Z_test",
            }
        ],
    )
    dest = Path(landing.write_table("owners", tbl, "20261201T120000Z_test"))
    assert dest == tmp_path / "hubspot" / "owners" / "20261201T120000Z_test.parquet"
    assert dest.exists()

    read_back = pq.read_table(dest)
    validate_table_schema("owners", read_back)
    assert read_back.equals(tbl)


def test_volume_landing_uses_files_api_paths(tmp_path: Path) -> None:
    mock_client = MagicMock()
    volume = VolumeLanding(catalog="workspace", schema="revenue_analytics", workspace_client=mock_client)
    now = datetime(2026, 12, 1, 12, 0, 0)
    tbl = records_to_table(
        "owners",
        [
            {
                "owner_id": "101",
                "email": "camila.rocha@quillfield.example",
                "first_name": "Camila",
                "last_name": "Rocha",
                "user_id": 5001,
                "team_id": "team_smb",
                "team_name": "SMB",
                "archived": False,
                "created_at": now,
                "updated_at": now,
                "_extracted_at": now,
                "_batch_id": "b1",
            }
        ],
    )

    remote_path = volume.write_table("owners", tbl, "b1")
    expected_dir = "/Volumes/workspace/revenue_analytics_raw/landing/hubspot/owners"
    assert remote_path == f"{expected_dir}/b1.parquet"
    mock_client.files.create_directory.assert_called_once_with(expected_dir)
    assert mock_client.files.upload_from.call_count == 1
    call_args, call_kwargs = mock_client.files.upload_from.call_args
    assert call_args[0] == remote_path
    assert call_kwargs["overwrite"] is True

    # Also test directory upload from LocalLanding output.
    mock_client.reset_mock()
    local = LocalLanding(tmp_path)
    local.write_table("owners", tbl, "b1")
    uploaded = volume.upload_local_dir(tmp_path)
    assert uploaded == [f"{expected_dir}/b1.parquet"]
    mock_client.files.create_directory.assert_called_once_with(expected_dir)
    mock_client.files.upload_from.assert_called_once()
