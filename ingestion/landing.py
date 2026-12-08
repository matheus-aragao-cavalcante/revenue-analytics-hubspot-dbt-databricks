"""Landing zone writers for local Parquet files and Databricks Unity Catalog Volumes."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Any, Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.config import SOURCE_NAME, Settings
from ingestion.schemas import validate_table_schema


class LandingBackend(Protocol):
    """Protocol implemented by local and Unity Catalog Volume landing writers."""

    def write_table(self, table_name: str, table: pa.Table, batch_id: str) -> str:
        """Persist a PyArrow table as a Parquet batch and return its destination URI/path."""
        ...


class LocalLanding:
    """Writes immutable Parquet batches to ``<base_dir>/<source>/<table>/<batch_id>.parquet``."""

    def __init__(self, base_dir: Path | str, source: str = SOURCE_NAME) -> None:
        self.base_dir = Path(base_dir)
        self.source = source

    def table_dir(self, table_name: str) -> Path:
        return self.base_dir / self.source / table_name

    def write_table(self, table_name: str, table: pa.Table, batch_id: str) -> str:
        validate_table_schema(table_name, table)
        target_dir = self.table_dir(table_name)
        target_dir.mkdir(parents=True, exist_ok=True)
        final_path = target_dir / f"{batch_id}.parquet"
        tmp_path = target_dir / f".{batch_id}.parquet.tmp"
        pq.write_table(table, tmp_path, compression="snappy")
        os.replace(tmp_path, final_path)
        return str(final_path)


class VolumeLanding:
    """Uploads Parquet batches to Databricks UC Volumes via ``databricks-sdk`` Files API.

    Destination layout (per Databricks Free Edition architecture):
        ``/Volumes/<catalog>/<schema>_raw/landing/<source>/<table>/<batch_id>.parquet``
    """

    def __init__(
        self,
        catalog: str,
        schema: str,
        source: str = SOURCE_NAME,
        workspace_client: Any = None,
    ) -> None:
        self.catalog = catalog
        self.schema = schema
        self.source = source
        self._client = workspace_client

    @property
    def client(self) -> Any:
        if self._client is None:
            from databricks.sdk import WorkspaceClient

            self._client = WorkspaceClient()
        return self._client

    def volume_dir(self, table_name: str) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}_raw/landing/{self.source}/{table_name}"

    def upload_file(self, table_name: str, local_path: Path | str, filename: str | None = None) -> str:
        local = Path(local_path)
        remote_dir = self.volume_dir(table_name)
        remote_name = filename or local.name
        remote_path = f"{remote_dir}/{remote_name}"
        self.client.files.create_directory(remote_dir)
        self.client.files.upload_from(remote_path, str(local), overwrite=True)
        return remote_path

    def write_table(self, table_name: str, table: pa.Table, batch_id: str) -> str:
        validate_table_schema(table_name, table)
        with tempfile.TemporaryDirectory(prefix="hubspot_landing_") as tmpdir:
            tmp_file = Path(tmpdir) / f"{batch_id}.parquet"
            pq.write_table(table, tmp_file, compression="snappy")
            return self.upload_file(table_name, tmp_file, filename=f"{batch_id}.parquet")

    def upload_local_dir(self, local_landing_dir: Path | str) -> list[str]:
        """Upload all local ``*.parquet`` files under ``<local_landing_dir>/<source>/<table>/``."""
        source_root = Path(local_landing_dir) / self.source
        if not source_root.exists():
            raise FileNotFoundError(f"Local landing directory does not exist: {source_root}")

        uploaded: list[str] = []
        for table_dir in sorted(p for p in source_root.iterdir() if p.is_dir()):
            table_name = table_dir.name
            parquet_files = sorted(table_dir.glob("*.parquet"))
            if not parquet_files:
                continue
            remote_dir = self.volume_dir(table_name)
            self.client.files.create_directory(remote_dir)
            for parquet_file in parquet_files:
                remote_path = f"{remote_dir}/{parquet_file.name}"
                self.client.files.upload_from(remote_path, str(parquet_file), overwrite=True)
                uploaded.append(remote_path)
        return uploaded


def build_landing_backend(settings: Settings) -> LandingBackend:
    """Instantiate the configured landing backend (``local`` or ``volume``)."""
    if settings.landing_backend == "volume":
        return VolumeLanding(catalog=settings.databricks_catalog, schema=settings.databricks_schema)
    return LocalLanding(base_dir=settings.landing_dir)
