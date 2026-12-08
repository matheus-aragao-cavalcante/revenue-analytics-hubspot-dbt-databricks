"""Regenerate the synthetic KPI sample from a built local DuckDB warehouse."""

from __future__ import annotations

import argparse
import os
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
Value = Decimal | float | int | None


def money(value: Value) -> str:
    return "—" if value is None else f"${value:,.0f}"


def percent(value: Value) -> str:
    return "—" if value is None else f"{value:.1%}"


def days(value: Value) -> str:
    return "—" if value is None else f"{value:,.1f}"


def markdown_table(headers: tuple[str, ...], rows: list[tuple[str, ...]]) -> str:
    lines = [headers, ("---",) * len(headers), *rows]
    return "\n".join("| " + " | ".join(row) + " |" for row in lines)


def render(warehouse: duckdb.DuckDBPyConnection) -> str:
    snapshot_date = warehouse.execute("select max(snapshot_date) from main.fct_pipeline_daily").fetchone()[0]
    if snapshot_date is None:
        raise ValueError("The warehouse has no pipeline snapshots.")
    quarter = date(snapshot_date.year, (snapshot_date.month - 1) // 3 * 3 + 1, 1)

    bookings, win_rate, avg_cycle, open_deals, slips = warehouse.execute(
        """
        select
            sum(case when is_won then coalesce(amount_usd, 0) else 0 end),
            count(*) filter (where is_won) / nullif(count(*) filter (where is_won or is_lost), 0),
            avg(sales_cycle_days) filter (where is_won),
            count(*) filter (where is_open),
            coalesce(sum(slipped_count), 0)
        from main.fct_deals
        where not archived
        """
    ).fetchone()
    pipeline, weighted = warehouse.execute(
        """
        select sum(pipeline_usd), sum(weighted_pipeline_usd)
        from main.fct_pipeline_daily
        where snapshot_date = ?
        """,
        [snapshot_date],
    ).fetchone()
    attainment, coverage = warehouse.execute(
        """
        select
            sum(bookings_usd) / nullif(sum(quota_usd), 0),
            sum(opening_pipeline_usd) / nullif(sum(quota_usd), 0)
        from main.fct_sales_performance_quarterly
        where quarter_start = ? and quota_usd is not null
        """,
        [quarter],
    ).fetchone()
    cohorts = warehouse.execute(
        """
        select cohort_month, leads, mqls, sqls, opportunities, customers, lead_to_customer_rate
        from main.fct_funnel_monthly
        where cohort_month < date_trunc('month', ?::date)
        order by cohort_month desc
        limit 3
        """,
        [snapshot_date],
    ).fetchall()
    owner_rows = warehouse.execute(
        """
        select quarters.owner_id, owners.team_name, quarters.bookings_usd, quarters.quota_usd,
            quarters.win_rate, quarters.sales_velocity_usd_per_day
        from main.fct_sales_performance_quarterly as quarters
        join main.dim_owners as owners on quarters.owner_id = owners.owner_id
        where quarters.quarter_start = ? and quarters.quota_usd is not null
        order by quarters.bookings_usd desc, quarters.owner_id
        limit 3
        """,
        [quarter],
    ).fetchall()

    headline = markdown_table(
        ("Metric", "Scope", "Value"),
        [
            ("Bookings", "All active won deals", money(bookings)),
            ("Win rate", "All active closed deals", percent(win_rate)),
            ("Average sales cycle, days", "All active won deals", days(avg_cycle)),
            ("Open deals", "Latest CRM records", f"{open_deals:,}"),
            ("Observed close-date slips", "Active deals across landed batches", f"{slips:,}"),
            ("Open pipeline", f"UTC opening on {snapshot_date}", money(pipeline)),
            ("Weighted pipeline", f"UTC opening on {snapshot_date}", money(weighted)),
            ("Quota attainment", f"Quarter starting {quarter}, owners with quotas", percent(attainment)),
            ("Opening pipeline coverage", f"Quarter starting {quarter}, owners with quotas",
             "—" if coverage is None else f"{coverage:.2f}×"),
        ],
    )
    cohort_table = markdown_table(
        ("Created month", "Leads", "MQLs", "SQLs", "Opportunities", "Customers", "Lead → customer"),
        [
            (str(month), f"{lead:,}", f"{mql:,}", f"{sql:,}", f"{opp:,}", f"{customer:,}", percent(rate))
            for month, lead, mql, sql, opp, customer, rate in cohorts
        ],
    )
    owner_table = markdown_table(
        ("Owner ID", "Team", "Bookings", "Quota", "Win rate", "Sales velocity per day"),
        [
            (owner, team or "Unassigned", money(booked), money(quota), percent(rate), money(velocity))
            for owner, team, booked, quota, rate, velocity in owner_rows
        ],
    )
    return f"""# Sample revenue analytics results

All data and results are synthetic and fictional. Amounts are in USD. The latest
pipeline snapshot represents the start of {snapshot_date} UTC. The quarter
starting {quarter} is reported through the latest landed data.

{headline}

## Recent contact cohorts

{cohort_table}

## Owners with the highest bookings in the latest quarter

{owner_table}

Regenerate from the built DuckDB warehouse with `python scripts/kpi_snapshot.py`.
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", type=Path, default=Path(os.environ.get("DUCKDB_PATH", "ci.duckdb")))
    parser.add_argument("--output", type=Path, default=ROOT / "docs" / "sample_results.md")
    args = parser.parse_args()
    warehouse_path = ROOT / "dbt" / args.warehouse
    with duckdb.connect(str(warehouse_path), read_only=True) as warehouse:
        report = render(warehouse)
    args.output.write_text(report, encoding="utf-8")
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
