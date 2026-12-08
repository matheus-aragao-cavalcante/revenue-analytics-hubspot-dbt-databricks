"""Environment-driven configuration for HubSpot CRM ingestion and landing."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

SOURCE_NAME = "hubspot"
DEFAULT_API_VERSION = "2026-09"
_DATE_VERSION_RE = re.compile(r"^\d{4}-\d{2}$")


@dataclass(frozen=True)
class Settings:
    """Runtime settings populated from environment variables."""

    hubspot_access_token: str | None = None
    hubspot_api_version: str = DEFAULT_API_VERSION
    hubspot_base_url: str = "https://api.hubapi.com"
    overlap_minutes: int = 10
    rate_limit_rps: float = 9.0
    search_rate_limit_rps: float = 4.0
    timeout_seconds: float = 30.0
    landing_backend: str = "local"
    landing_dir: Path = Path("data/landing")
    state_path: Path = Path("data/state/hubspot_watermarks.json")
    synth_seed: int = 20260901
    databricks_catalog: str = "workspace"
    databricks_schema: str = "revenue_analytics"
    databricks_host: str | None = None
    databricks_token: str | None = None

    def __post_init__(self) -> None:
        if not _DATE_VERSION_RE.match(self.hubspot_api_version):
            raise ValueError(
                f"HUBSPOT_API_VERSION must use date-based YYYY-MM format (e.g. '2026-09'), "
                f"got {self.hubspot_api_version!r}. Legacy /crm/v3 and /crm/v4 paths are disallowed."
            )
        if self.overlap_minutes < 0:
            raise ValueError(f"overlap_minutes must be >= 0, got {self.overlap_minutes}")
        if self.rate_limit_rps <= 0 or self.search_rate_limit_rps <= 0:
            raise ValueError("Rate limit RPS settings must be strictly positive.")
        if self.landing_backend not in {"local", "volume"}:
            raise ValueError(f"LANDING_BACKEND must be 'local' or 'volume', got {self.landing_backend!r}")

    @classmethod
    def from_env(cls, env: dict[str, str] | None = None) -> Settings:
        """Build Settings from ``os.environ`` (or an explicit mapping for tests)."""
        source = os.environ if env is None else env
        return cls(
            hubspot_access_token=source.get("HUBSPOT_ACCESS_TOKEN") or None,
            hubspot_api_version=source.get("HUBSPOT_API_VERSION", DEFAULT_API_VERSION).strip(),
            hubspot_base_url=source.get("HUBSPOT_BASE_URL", "https://api.hubapi.com").rstrip("/"),
            overlap_minutes=int(source.get("HUBSPOT_OVERLAP_MINUTES", "10")),
            rate_limit_rps=float(source.get("HUBSPOT_RATE_LIMIT_RPS", "9.0")),
            search_rate_limit_rps=float(source.get("HUBSPOT_SEARCH_RATE_LIMIT_RPS", "4.0")),
            timeout_seconds=float(source.get("HUBSPOT_TIMEOUT_SECONDS", "30")),
            landing_backend=source.get("LANDING_BACKEND", "local").strip().lower(),
            landing_dir=Path(source.get("LANDING_DIR", "data/landing")),
            state_path=_state_path(source),
            synth_seed=int(source.get("SYNTH_SEED", "20260901")),
            databricks_catalog=source.get("DATABRICKS_CATALOG", "workspace").strip(),
            databricks_schema=source.get("DATABRICKS_SCHEMA", "revenue_analytics").strip(),
            databricks_host=source.get("DATABRICKS_HOST") or None,
            databricks_token=source.get("DATABRICKS_TOKEN") or None,
        )


def _state_path(source: Mapping[str, str]) -> Path:
    """Watermark file: STATE_PATH if set, else STATE_DIR (shared name across the portfolio) + default file name."""
    explicit = (source.get("STATE_PATH") or "").strip()
    if explicit:
        return Path(explicit)
    return Path(source.get("STATE_DIR") or "data/state") / "hubspot_watermarks.json"
