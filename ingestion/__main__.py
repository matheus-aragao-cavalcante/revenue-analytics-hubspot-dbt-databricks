"""CLI entrypoint for HubSpot CRM ingestion (``python -m ingestion synth|extract|upload``)."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from ingestion.config import Settings
from ingestion.extract import HubSpotExtractor
from ingestion.hubspot_client import HubSpotClient
from ingestion.landing import LocalLanding, VolumeLanding
from ingestion.schemas import ALL_TABLES
from ingestion.state import WatermarkStore
from ingestion.synthetic import generate_synthetic_landing


def _configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )


def _build_parser(settings: Settings) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m ingestion",
        description="HubSpot CRM ingestion CLI for Quillfield Software revenue analytics.",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    # synth
    p_synth = subparsers.add_parser(
        "synth",
        help="Generate 3 deterministic synthetic Parquet landing batches (initial + 2 incremental).",
    )
    p_synth.add_argument("--seed", type=int, default=settings.synth_seed, help="Deterministic PRNG seed.")
    p_synth.add_argument(
        "--output-dir",
        type=Path,
        default=settings.landing_dir,
        help="Root landing directory (writes under <output-dir>/hubspot/<table>/*.parquet).",
    )
    p_synth.add_argument(
        "--scale",
        type=float,
        default=1.0,
        help="Dataset scale multiplier (1.0 = full ~3k companies / 9k contacts / 3.25k deals).",
    )
    p_synth.add_argument(
        "--no-clean",
        action="store_true",
        help="Keep existing files under <output-dir>/hubspot/ instead of cleaning first.",
    )

    # extract
    p_extract = subparsers.add_parser(
        "extract",
        help="Run incremental extraction against HubSpot CRM 2026-09 API.",
    )
    p_extract.add_argument(
        "--tables",
        type=str,
        default=None,
        help=(
            f"Comma-separated subset of tables (default: all: {','.join(ALL_TABLES)}). "
            "Note: deals, deal_company_associations, and deal_contact_associations "
            "must be requested together (all three or none)."
        ),
    )
    p_extract.add_argument(
        "--backend",
        choices=("local", "volume"),
        default=settings.landing_backend,
        help="Landing destination backend (local Parquet or Databricks UC Volume).",
    )
    p_extract.add_argument(
        "--output-dir",
        type=Path,
        default=settings.landing_dir,
        help="Local landing root directory when --backend=local.",
    )
    p_extract.add_argument(
        "--state-path",
        type=Path,
        default=settings.state_path,
        help="JSON watermark state file path.",
    )
    p_extract.add_argument(
        "--overlap-minutes",
        type=int,
        default=settings.overlap_minutes,
        help="Lookback overlap window in minutes for incremental Search queries.",
    )
    p_extract.add_argument(
        "--full-refresh",
        action="store_true",
        help="Ignore stored watermarks and extract full history.",
    )

    # upload
    p_upload = subparsers.add_parser(
        "upload",
        help="Upload local Parquet landing batches to a Databricks Unity Catalog Volume.",
    )
    p_upload.add_argument(
        "--landing-dir",
        type=Path,
        default=settings.landing_dir,
        help="Local landing directory containing hubspot/<table>/*.parquet files.",
    )
    p_upload.add_argument(
        "--catalog",
        type=str,
        default=settings.databricks_catalog,
        help="Unity Catalog name (default: workspace).",
    )
    p_upload.add_argument(
        "--schema",
        type=str,
        default=settings.databricks_schema,
        help="Project schema prefix (Volume sits in <schema>_raw.landing).",
    )

    return parser


def _print_counts(title: str, counts: dict[str, int]) -> None:
    print(f"\n{title}")
    print("-" * 52)
    total = 0
    for table_name in ALL_TABLES:
        if table_name in counts:
            n = counts[table_name]
            total += n
            print(f"  {table_name:<30} {n:>10,d} rows")
    print("-" * 52)
    print(f"  {'TOTAL':<30} {total:>10,d} rows\n")


def main(argv: list[str] | None = None) -> int:
    settings = Settings.from_env()
    parser = _build_parser(settings)
    args = parser.parse_args(argv)
    _configure_logging(args.verbose)

    if args.command == "synth":
        summary = generate_synthetic_landing(
            args.output_dir,
            seed=args.seed,
            scale=args.scale,
            clean=not args.no_clean,
        )
        _print_counts(
            f"Synthetic HubSpot landing complete (seed={summary.seed}, scale={summary.scale}, "
            f"batches={len(summary.batches)}, files={summary.files_written})",
            summary.row_counts,
        )
        return 0

    if args.command == "extract":
        if not settings.hubspot_access_token:
            parser.error("HUBSPOT_ACCESS_TOKEN environment variable is required for 'extract'.")
        tables = [t.strip() for t in args.tables.split(",") if t.strip()] if args.tables else None
        client = HubSpotClient(
            access_token=settings.hubspot_access_token,
            api_version=settings.hubspot_api_version,
            base_url=settings.hubspot_base_url,
            rate_limit_rps=settings.rate_limit_rps,
            search_rate_limit_rps=settings.search_rate_limit_rps,
            timeout_seconds=settings.timeout_seconds,
        )
        landing = (
            VolumeLanding(catalog=settings.databricks_catalog, schema=settings.databricks_schema)
            if args.backend == "volume"
            else LocalLanding(base_dir=args.output_dir)
        )
        state = WatermarkStore(args.state_path)
        extractor = HubSpotExtractor(client, landing, state, overlap_minutes=args.overlap_minutes)
        counts = extractor.run(tables=tables, full_refresh=args.full_refresh)
        _print_counts(f"HubSpot {settings.hubspot_api_version} extraction complete", counts)
        return 0

    if args.command == "upload":
        volume = VolumeLanding(catalog=args.catalog, schema=args.schema)
        uploaded = volume.upload_local_dir(args.landing_dir)
        dest = f"/Volumes/{args.catalog}/{args.schema}_raw/landing/hubspot/"
        print(f"Uploaded {len(uploaded)} Parquet file(s) to {dest}")
        return 0

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
