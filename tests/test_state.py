"""Tests for JSON watermark persistence, overlap calculation, and monotonic updates."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from ingestion.state import WatermarkStore


def test_watermark_store_round_trip_and_overlap(tmp_path: Path) -> None:
    state_file = tmp_path / "state" / "hubspot_watermarks.json"
    store = WatermarkStore(state_file)
    assert store.get_watermark("deals") is None
    assert store.get_overlap_watermark("deals", overlap_minutes=10) is None

    wm = datetime(2026, 11, 30, 15, 30, 0)
    store.update("deals", wm, batch_id="b1", row_count=42, now=datetime(2026, 11, 30, 15, 31, 0))
    store.save()
    assert state_file.exists()

    reloaded = WatermarkStore(state_file)
    assert reloaded.get_watermark("deals") == wm
    assert reloaded.get_overlap_watermark("deals", overlap_minutes=10) == wm - timedelta(minutes=10)
    entry = reloaded.get_entry("deals")
    assert entry is not None
    assert entry.last_batch_id == "b1"
    assert entry.row_count == 42


def test_watermark_store_monotonic_unless_forced(tmp_path: Path) -> None:
    state_file = tmp_path / "wm.json"
    store = WatermarkStore(state_file)
    t2 = datetime(2026, 12, 2, 12, 0, 0)
    t1 = datetime(2026, 12, 1, 12, 0, 0)

    store.update("contacts", t2, batch_id="b2", row_count=10)
    store.update("contacts", t1, batch_id="b1", row_count=5)
    assert store.get_watermark("contacts") == t2

    store.update("contacts", t1, batch_id="b_reset", row_count=5, force=True)
    assert store.get_watermark("contacts") == t1
