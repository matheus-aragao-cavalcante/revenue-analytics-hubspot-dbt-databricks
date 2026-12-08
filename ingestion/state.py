"""Per-table incremental watermark persistence as JSON."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from ingestion.config import SOURCE_NAME
from ingestion.schemas import format_iso_z, parse_hubspot_timestamp, to_ms_epoch


@dataclass
class TableWatermark:
    """Stored incremental state for a single extracted table."""

    watermark: str
    watermark_ms: int
    last_batch_id: str
    row_count: int
    updated_at: str


class WatermarkStore:
    """JSON-backed watermark store supporting overlap lookbacks and atomic saves."""

    def __init__(self, path: Path | str, source: str = SOURCE_NAME) -> None:
        self.path = Path(path)
        self.source = source
        self._tables: dict[str, TableWatermark] = {}
        self.load()

    def load(self) -> None:
        """Load state from disk if the state file exists."""
        if not self.path.exists():
            self._tables = {}
            return
        payload = json.loads(self.path.read_text(encoding="utf-8"))
        raw_tables = payload.get("tables", {})
        self._tables = {
            name: TableWatermark(
                watermark=entry["watermark"],
                watermark_ms=int(entry["watermark_ms"]),
                last_batch_id=str(entry["last_batch_id"]),
                row_count=int(entry["row_count"]),
                updated_at=str(entry["updated_at"]),
            )
            for name, entry in raw_tables.items()
        }

    def save(self) -> None:
        """Atomically persist all table watermarks as formatted JSON."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "source": self.source,
            "tables": {name: asdict(wm) for name, wm in sorted(self._tables.items())},
        }
        tmp_path = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp_path, self.path)

    def get_entry(self, table_name: str) -> TableWatermark | None:
        return self._tables.get(table_name)

    def get_watermark(self, table_name: str) -> datetime | None:
        """Return the stored naive UTC watermark datetime for ``table_name``, if any."""
        entry = self._tables.get(table_name)
        if entry is None:
            return None
        return parse_hubspot_timestamp(entry.watermark)

    def get_overlap_watermark(self, table_name: str, overlap_minutes: int) -> datetime | None:
        """Return the stored watermark shifted backwards by ``overlap_minutes``."""
        wm = self.get_watermark(table_name)
        if wm is None:
            return None
        return wm - timedelta(minutes=overlap_minutes)

    def update(
        self,
        table_name: str,
        watermark: datetime,
        batch_id: str,
        row_count: int,
        *,
        now: datetime | None = None,
        force: bool = False,
    ) -> TableWatermark:
        """Advance a table's watermark monotonically (unless ``force=True``)."""
        new_ms = to_ms_epoch(watermark)
        existing = self._tables.get(table_name)
        if existing is not None and not force and new_ms < existing.watermark_ms:
            return existing

        recorded_at = now or datetime.now(tz=UTC).replace(tzinfo=None)
        entry = TableWatermark(
            watermark=format_iso_z(watermark),
            watermark_ms=new_ms,
            last_batch_id=batch_id,
            row_count=row_count,
            updated_at=format_iso_z(recorded_at),
        )
        self._tables[table_name] = entry
        return entry

    def snapshot(self) -> dict[str, TableWatermark]:
        """Return a shallow copy of all stored watermarks."""
        return dict(self._tables)
