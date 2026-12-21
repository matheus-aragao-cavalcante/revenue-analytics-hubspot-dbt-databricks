# Revenue Analytics — HubSpot CRM + dbt + Databricks

<p align="center"><img src="docs/assets/dashboard-hero.svg" alt="Revenue Analytics animated banner" width="100%"></p>

Rebuild deal stage history, point-in-time pipeline, lifecycle funnel cohorts, and governed revenue KPIs from HubSpot CRM with **dbt Core 1.12**, DuckDB, and Databricks Free Edition.

[![CI](https://github.com/matheus-aragao-cavalcante/revenue-analytics-hubspot-dbt-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/matheus-aragao-cavalcante/revenue-analytics-hubspot-dbt-databricks/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![dbt Core 1.12](https://img.shields.io/badge/dbt%20Core-1.12-FF694B?logo=dbt&logoColor=white)](https://docs.getdbt.com/docs/core-versions)
[![Databricks Free Edition](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)](docs/databricks-free-edition.md)
[![DuckDB](https://img.shields.io/badge/DuckDB-local%20%26%20CI-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)

![Animated project overview: source system, lakehouse pipeline, dbt lineage, tests and KPIs](docs/assets/revenue-analytics-hubspot-dbt-databricks-preview.gif)

[1080p MP4](presentation/revenue-analytics-hubspot-dbt-databricks.mp4) · [Poster PNG](presentation/revenue-analytics-hubspot-dbt-databricks-poster.png) · [Source of the animation](presentation/index.html): a self-contained canvas page that can export itself to MP4 in Edge or Chrome. Every number it shows comes from this repository's own build.

### Dashboard at a glance

<p align="center"><img src="docs/assets/dashboard-kpis.svg" alt="Revenue Analytics KPI dashboard" width="100%"></p>

<p align="center"><sub>Every number comes from this repository's synthetic data and own build.</sub></p>

**Jump to:** [Questions answered](#what-it-answers) | [KPIs](#sample-kpi-snapshot-synthetic-data) | [Architecture](#architecture) | [Run it](#run-it-locally-in-5-minutes) | [CI gates](#quality-gates-ci)

## Why this project

Native CRM reports only reflect the *current* state of a deal. Once a rep moves a deal backward, reopens a lost opportunity, pushes a close date out by a quarter, or changes ownership mid-cycle, the historical trail disappears — leaving sales and finance arguing over what the pipeline actually looked like on October 1 or whether open deals belong in the win-rate denominator.

This repository models the fictional B2B SaaS company **Quillfield Software** (14 sales reps across SMB, Mid-Market, and Expansion selling a field-service app in LATAM) by landing HubSpot's `2026-09` REST API, property revision histories, and associations into immutable Parquet batches, then rebuilding stage intervals, point-in-time opening pipeline, canonical contact cohorts, and one governed MetricFlow semantic layer. It rebuilds the financial and customer CRM reporting Matheus Aragão Cavalcante previously developed for a union on a modern, dual-engine (DuckDB + Databricks) analytics engineering stack.

## What it answers

| Business question | Primary dbt mart(s) | Metric(s) |
| --- | --- | --- |
| What were total bookings, win rate, and average sales cycle by team, source, or pipeline? | `fct_deals`, `dim_owners`, `dim_pipeline_stages` | `bookings`, `win_rate`, `avg_sales_cycle_days` |
| How much open and probability-weighted pipeline existed at the start of any past UTC day? | `fct_pipeline_daily`, `dim_pipeline_stages` | `pipeline_amount`, `weighted_pipeline` (semi-additive `max` on `snapshot_date`) |
| How long do deals sit in each stage, and how often do they move backward or reopen? | `fct_deal_stage_transitions`, `dim_pipeline_stages` | `days_in_stage`, `is_backward_move`, `is_reopened` |
| Which active deals slipped their expected close date across landed CRM batches? | `fct_deals`, `snap_deals` | `slipped_count` |
| How well do monthly contact cohorts convert from Lead -> MQL -> SQL -> Opportunity -> Customer, and how fast? | `fct_funnel_monthly`, `dim_contacts` | `lead_to_mql_rate`, `mql_to_sql_rate`, `sql_to_opportunity_rate`, `opportunity_to_customer_rate`, `lead_to_customer_rate`, `median_days_*` |
| Which reps hit quota, started the quarter with healthy pipeline coverage, and generate the highest sales velocity? | `fct_sales_performance_quarterly`, `dim_owners` | `quota_attainment`, `pipeline_coverage`, `sales_velocity_usd_per_day`, `avg_deal_size_usd` |
| How many calls and meetings does each rep complete per week? | `fct_sales_activities`, `dim_owners` | `calls`, `meetings`, `completed_calls`, `completed_meetings`, `call_seconds` |

See the full business glossary, formulas, and caveats in [docs/metrics.md](docs/metrics.md).

## Sample KPI snapshot (synthetic data)

*All figures below are generated from deterministic synthetic data (`python -m ingestion synth`, seed `20260901`, 3 landed batches across 24 months) for the fictional company Quillfield Software. Monetary values are USD; the latest pipeline snapshot represents the UTC opening on `2026-12-06`, and Q4-2026 (`2026-10-01`) is reported through the latest landed batch. Full breakdown in [docs/sample_results.md](docs/sample_results.md).*

| Metric | Scope | Value |
| --- | --- | ---: |
| Bookings | All active won deals | $13,371,450 |
| Win rate | All active closed deals | 33.1% |
| Average sales cycle | All active won deals | 50.4 days |
| Open deals | Latest CRM records | 1,122 |
| Observed close-date slips | Active deals across landed batches | 77 |
| Open pipeline | UTC opening on `2026-12-06` | $22,479,971 |
| Weighted pipeline | UTC opening on `2026-12-06` | $8,475,293 |
| Quota attainment | Quarter starting `2026-10-01`, owners with quotas | 97.0% |
| Opening pipeline coverage | Quarter starting `2026-10-01`, owners with quotas | 2.09x |

Regenerate [docs/sample_results.md](docs/sample_results.md) from a built local DuckDB warehouse with `python scripts/kpi_snapshot.py`.

## Architecture

Extraction always runs outside Databricks (locally or in GitHub Actions) because Databricks Free Edition restricts outbound internet access and does not support CDC Lakeflow Connect connectors. Both engines consume the exact same 12-table PyArrow Parquet landing contract.

```mermaid
flowchart LR
    subgraph Sources["Source Systems"]
        HS["HubSpot CRM 2026-09 API (Service Key)"]
        SYN["Deterministic Synthetic Generator (3 Batches)"]
    end

    subgraph Ingest["Python Ingestion (ingestion/)"]
        EXT["Incremental Search, Archived Sweep, History & Associations (12 PyArrow Tables)"]
    end

    subgraph Landing["Immutable Parquet Landing"]
        LOC["Local Parquet (data/landing/hubspot)"]
        VOL["Databricks UC Volume (/Volumes/workspace/revenue_analytics_raw/landing)"]
    end

    subgraph Warehouse["Dual-Engine dbt Core 1.12 (dbt/)"]
        BRZ["Bronze (_raw): DuckDB read_parquet views / Databricks COPY INTO Delta"]
        SLV["Silver: 13 Staging Views + 8 Intermediate Models"]
        GLD["Gold: 4 Dims + 6 Facts (fct_deals incremental) + snap_deals SCD2"]
        SEM["MetricFlow Semantic Layer: 4 Semantic Models + 10 Metrics"]
    end

    subgraph Serve["Orchestration and Consumption"]
        DAB["Declarative Automation Bundle (Lakeflow Job serverless dbt_task)"]
        BI["Exposure: Revenue Cockpit (planned AI/BI dashboard)"]
    end

    HS --> EXT
    SYN --> LOC
    EXT --> LOC
    EXT -->|"databricks-sdk Files API"| VOL
    LOC -->|"stage_landing (DuckDB)"| BRZ
    VOL -->|"stage_landing (COPY INTO)"| BRZ
    BRZ --> SLV --> GLD --> SEM --> BI
    DAB -.->|"stage_landing + dbt build"| Warehouse
```

Deep dive into endpoints, rate limiting, medallion schemas, and paid-workspace alternatives in [docs/architecture.md](docs/architecture.md).

## Marts data model (ERD)

```mermaid
erDiagram
    dim_owners {
        string owner_id PK
        string email
        string team_id
        string team_name
        boolean archived
    }
    dim_companies {
        string company_id PK
        string company_name
        string industry
        string country
        string owner_id FK
    }
    dim_contacts {
        string contact_id PK
        string email
        string lifecycle_stage
        string original_source
        string owner_id FK
        string company_id FK
    }
    dim_pipeline_stages {
        string pipeline_stage_key PK
        string pipeline_id
        string stage_id
        decimal probability
        boolean is_closed
        boolean is_won
        string forecast_category
    }
    fct_deals {
        string deal_id PK
        string pipeline_stage_key FK
        string company_id FK
        string contact_id FK
        string owner_id FK
        decimal amount_usd
        date reporting_date
        boolean is_won
        boolean is_lost
        boolean is_open
        double sales_cycle_days
        bigint slipped_count
    }
    fct_deal_stage_transitions {
        string transition_id PK
        string deal_id FK
        string pipeline_stage_key FK
        timestamp entered_at
        timestamp exited_at
        double days_in_stage
        boolean is_current
        boolean is_backward_move
        boolean is_reopened
    }
    fct_pipeline_daily {
        string pipeline_day_key PK
        date snapshot_date
        string pipeline_stage_key FK
        bigint open_deals
        decimal pipeline_usd
        decimal weighted_pipeline_usd
    }
    fct_sales_activities {
        string owner_week_key PK
        string owner_id FK
        date week_start
        bigint calls
        bigint meetings
        bigint completed_calls
        bigint completed_meetings
    }
    fct_sales_performance_quarterly {
        string owner_quarter_key PK
        string owner_id FK
        date quarter_start
        bigint opportunities
        decimal bookings_usd
        decimal quota_usd
        double quota_attainment
        double win_rate
        double pipeline_coverage
        double sales_velocity_usd_per_day
    }
    fct_funnel_monthly {
        date cohort_month PK
        bigint contacts_created
        bigint leads
        bigint mqls
        bigint sqls
        bigint opportunities
        bigint customers
        double lead_to_customer_rate
    }

    dim_owners ||--o{ dim_companies : "owns"
    dim_owners ||--o{ dim_contacts : "owns"
    dim_companies ||--o{ dim_contacts : "employs"
    dim_owners ||--o{ fct_deals : "owns"
    dim_companies ||--o{ fct_deals : "associated_with"
    dim_contacts ||--o{ fct_deals : "attributes"
    dim_pipeline_stages ||--o{ fct_deals : "classifies"
    fct_deals ||--o{ fct_deal_stage_transitions : "records"
    dim_pipeline_stages ||--o{ fct_deal_stage_transitions : "describes"
    dim_pipeline_stages ||--o{ fct_pipeline_daily : "groups"
    dim_owners ||--o{ fct_sales_activities : "performs"
    dim_owners ||--o{ fct_sales_performance_quarterly : "measured_in"
```

*(Note: `fct_funnel_monthly` aggregates canonical contacts from `dim_contacts` + `int_contact_funnel_milestones` at the `cohort_month` grain; `snap_deals` tracks prospective SCD Type 2 changes on `stg_hubspot__deals`.)*

## Run it locally in 5 minutes

Prerequisites: Python 3.12 and [`uv`](https://docs.astral.sh/uv/) (no Databricks account, Docker, or HubSpot token required for the local DuckDB run).

### PowerShell (Windows)

```powershell
# 1. Create the locked Python 3.12 environment
uv venv .venv --python 3.12
uv pip install --python .venv/Scripts/python.exe -r requirements.txt -r requirements-dev.txt

# 2. Lint, run ingestion tests, and generate 3 deterministic synthetic Parquet batches
& .venv/Scripts/ruff.exe check .
& .venv/Scripts/pytest.exe -q
& .venv/Scripts/python.exe -m ingestion synth

# 3. Build, test, validate MetricFlow, and generate dbt docs on DuckDB (ci target)
$env:LANDING_DIR = (Resolve-Path data/landing).Path
Set-Location dbt
& ../.venv/Scripts/dbt.exe deps
& ../.venv/Scripts/dbt.exe parse --target databricks --no-partial-parse --show-all-deprecations --warn-error-options '{"error": ["Deprecations"]}'
& ../.venv/Scripts/dbt.exe parse --target ci --no-partial-parse --show-all-deprecations --warn-error-options '{"error": ["Deprecations"]}'
& ../.venv/Scripts/dbt.exe run-operation stage_landing --target ci
& ../.venv/Scripts/dbt.exe seed --target ci
& ../.venv/Scripts/dbt.exe run --empty --target ci
& ../.venv/Scripts/dbt.exe build --target ci
$env:DBT_PROFILES_DIR = "."
$env:DBT_TARGET = "ci"
& ../.venv/Scripts/mf.exe validate-configs
& ../.venv/Scripts/mf.exe query --metrics bookings,win_rate,quota_attainment --group-by metric_time__quarter
& ../.venv/Scripts/dbt.exe docs generate --target ci
Set-Location ..

# 4. Offline Databricks SQL compile + sqlglot static gate + KPI snapshot
$dbxTarget = Join-Path (Get-Location).Path "dbt/target/databricks"
& .venv/Scripts/python.exe scripts/dbx_offline_compile.py --project-dir dbt --profiles-dir dbt --target databricks --target-path $dbxTarget
& .venv/Scripts/python.exe scripts/check_databricks_sql.py dbt/target/databricks/compiled
& .venv/Scripts/python.exe scripts/kpi_snapshot.py
```

> **Windows notes:** Run MetricFlow (`mf`) from PowerShell, not Git Bash. If Windows long paths are disabled (`LongPathsEnabled=0`) and the clone sits in a deeply nested folder, enable [Win32 long paths](https://learn.microsoft.com/en-us/windows/win32/fileio/maximum-file-path-limitation#enable-long-paths-in-windows-10-version-1607-and-later) or clone under a short path such as `C:\src\`, because a MetricFlow dependency ships a module path longer than 260 characters.

### Bash (Linux / macOS)

```bash
# 1. Create the locked Python 3.12 environment
uv venv .venv --python 3.12
uv pip install --python .venv/bin/python -r requirements.txt -r requirements-dev.txt

# 2. Lint, test, and generate synthetic Parquet batches
.venv/bin/ruff check .
.venv/bin/pytest -q
.venv/bin/python -m ingestion synth

# 3. Build, test, validate MetricFlow, and generate dbt docs on DuckDB (ci target)
export LANDING_DIR="$(pwd)/data/landing"
(
  cd dbt
  ../.venv/bin/dbt deps
  ../.venv/bin/dbt parse --target databricks --no-partial-parse --show-all-deprecations --warn-error-options '{"error": ["Deprecations"]}'
  ../.venv/bin/dbt parse --target ci --no-partial-parse --show-all-deprecations --warn-error-options '{"error": ["Deprecations"]}'
  ../.venv/bin/dbt run-operation stage_landing --target ci
  ../.venv/bin/dbt seed --target ci
  ../.venv/bin/dbt run --empty --target ci
  ../.venv/bin/dbt build --target ci
  DBT_PROFILES_DIR=. DBT_TARGET=ci ../.venv/bin/mf validate-configs
  DBT_PROFILES_DIR=. DBT_TARGET=ci ../.venv/bin/mf query --metrics bookings,win_rate,quota_attainment --group-by metric_time__quarter
  ../.venv/bin/dbt docs generate --target ci
)

# 4. Offline Databricks SQL compile + sqlglot static gate + KPI snapshot
.venv/bin/python scripts/dbx_offline_compile.py --project-dir dbt --profiles-dir dbt --target databricks --target-path "$(pwd)/dbt/target/databricks"
.venv/bin/python scripts/check_databricks_sql.py dbt/target/databricks/compiled
.venv/bin/python scripts/kpi_snapshot.py
```

*(Linux/macOS users with `make` installed can also run `make setup && make ci`.)*

## Run it on Databricks Free Edition

Databricks Free Edition is non-commercial and all data loaded into it should be synthetic. The deployment uses **Declarative Automation Bundles (formerly Databricks Asset Bundles)**: `databricks.yml` + `resources/revenue_analytics.yml` provision `workspace.revenue_analytics_raw`, the `landing` Unity Catalog Volume, and a serverless **Lakeflow Job** (`revenue_analytics_dbt_build`) executing `stage_landing` (`COPY INTO`) and `dbt build --exclude-resource-type unit_test`.

High-level order (exact sequence in `.github/workflows/pipeline.yml`):
1. `dbt deps` (populates gitignored `dbt/dbt_packages/` for bundle sync)
2. `databricks bundle deploy -t free` (must run *before* the first upload so the `landing` Volume exists)
3. `python -m ingestion extract --backend local` (or `python -m ingestion synth` to test without HubSpot) and `python -m ingestion upload` (Files API upload to `/Volumes/workspace/revenue_analytics_raw/landing/hubspot/...`)
4. `databricks bundle run -t free dbt_build`

Follow the click-by-click setup, PAT / Service Key instructions, Free Edition limitations, and first-login verification checklist in [docs/databricks-free-edition.md](docs/databricks-free-edition.md).

## Quality gates (CI)

Every push and pull request runs [.github/workflows/ci.yml](.github/workflows/ci.yml) on DuckDB without touching Databricks:

| Gate | Command / tool | Verified scope & counts |
| --- | --- | --- |
| Bundle YAML & path check | `PyYAML` check on `databricks.yml` & `resources/revenue_analytics.yml` | Validates schema, target `free`, and `../dbt` project path |
| Python linting | `ruff check .` | 0 warnings / 0 errors across `ingestion/`, `scripts/`, `tests/` |
| Ingestion tests | `pytest -q` | **33 tests** (settings, HubSpot `2026-09` pagination, window and same-millisecond slicing, all-or-nothing batches, throttling, retries, `DAILY` abort, watermarks, PyArrow contracts, synthetic determinism, Volume upload) |
| Zero-deprecation parse | `dbt parse --target databricks` & `--target ci` (`--warn-error-options '{"error": ["Deprecations"]}'`) | **0 deprecations** on both targets (catches JSON-schema deprecations that only fire on Databricks) |
| Warehouse build & tests | `stage_landing` -> `dbt seed` -> `dbt run --empty` -> `dbt build --target ci` | **31 models**, **2 seeds**, **1 snapshot**, **12 sources**, **173 data tests** (incl. 7 singular reconciliation/business-rule tests & `landed_enum`), **7 dbt unit tests**, **2 enforced contracts** (`fct_deals`, `fct_sales_performance_quarterly`), **1 exposure** (`revenue_cockpit`) — 215 PASS, 0 WARN, 0 ERROR |
| Semantic layer | `mf validate-configs` + `mf query` | **4 semantic models** (incl. `dim_owners` for the `owner` entity), **10 metrics** (`bookings`, `win_rate`, `avg_sales_cycle_days`, `pipeline_amount`, `weighted_pipeline`, `quota_attainment`, plus supporting counts/totals) — 0 errors, 0 warnings |
| Offline Databricks SQL gate | `scripts/dbx_offline_compile.py` + `scripts/check_databricks_sql.py` | **206 compiled SQL files** parsed with `sqlglot(read="databricks")` and scanned for DuckDB-only functions — **0 problems** |
| dbt v2 readiness (non-blocking) | `dbt parse --target ci --use-v2-parser` | Passes with 1 upstream `package-lock.yml` format warning (`dbt1041` from dbt Core 1.12 `dbt deps`) |
| Documentation artifact | `dbt docs generate --target ci` | Uploads `index.html`, `manifest.json`, `catalog.json`, `graph_summary.json`, `run_results.json` |

## Design decisions and trade-offs

Key decisions are recorded as short ADRs in [docs/decisions.md](docs/decisions.md):

- **External extraction -> UC Volume -> `COPY INTO`:** Keeps ingestion portable and works within Databricks Free Edition's outbound-internet and Lakeflow Connect restrictions.
- **HubSpot `2026-09` API & Service Keys only:** Legacy `/crm/v3`, `/crm/v4`, and legacy private apps are avoided; single-sort Search window slicing handles the 10,000-result cap (with `hs_object_id` fallback if >=9,800 rows share one timestamp).
- **Raw string properties in Bronze, strict typing in Silver:** Synthetic data plants real HubSpot data-quality traps — numeric/date properties as padded strings, empty strings `""`, mixed ISO-8601 `Z` and ms-epoch timestamps, deals without a company (~3%), duplicate contacts by email casing/whitespace (~1.5%), 10-minute overlap duplicates, soft-deleted records, and backward/reopened stage moves — all cleaned and tested in staging/intermediate.
- **Explicit historical limitations:** HubSpot retains 20 property revisions on deals and 45 on contacts (and Free CRM omits `hs_v2_date_entered_*`). Because `amount` and `hubspot_owner_id` lack property history, the first observed values are carried back to earlier stage history, while close-date slips are counted only across landed batches (77 observed slips in synthetic batches; `snap_deals` adds prospective dbt SCD2 tracking).
- **Dual-engine portability:** Every SQL model runs on DuckDB (`delete+insert`) and compiles cleanly for Databricks SQL (`merge` on `fct_deals`), verified offline in CI (`dbt/target/databricks`). Note that the Databricks execution path (`COPY INTO`, `merge`, `snap_deals`, contracts) is compiled offline in CI and verified on first live workspace run per [docs/databricks-free-edition.md](docs/databricks-free-edition.md).

## Roadmap

- [ ] Run the first live verification on a Databricks Free Edition workspace (confirming `COPY INTO` on default-storage Volumes, serverless warehouse-mode `dbt_task`, `snap_deals`, and `fct_deals` `merge` per [docs/databricks-free-edition.md](docs/databricks-free-edition.md)).
- [ ] Build the **Revenue Cockpit** Databricks AI/BI dashboard in the workspace, export it via `databricks bundle generate dashboard`, and attach its URL to the `revenue_cockpit` exposure.
- [ ] Persist extractor watermarks between pipeline runs (for example `actions/cache` or a state file in the Volume).
- [ ] Add an optional live HubSpot free-portal smoke test script documenting verified Service Key scopes and enum responses.

## Repository structure

```text
revenue-analytics-hubspot-dbt-databricks/
├── .github/workflows/
│   ├── ci.yml                          # DuckDB end-to-end CI + offline Databricks SQL gate
│   └── pipeline.yml                    # workflow_dispatch: deploy bundle -> extract -> upload -> run job
├── databricks.yml                      # Declarative Automation Bundle root (target: free)
├── resources/
│   └── revenue_analytics.yml           # Raw schema, landing UC Volume, serverless dbt_task Lakeflow Job
├── ingestion/
│   ├── __main__.py                     # CLI: python -m ingestion synth | extract | upload
│   ├── config.py                       # Environment-driven Settings (2026-09 enforced)
│   ├── hubspot_client.py               # REST client: GCRA throttling, retries, DAILY abort, window slicing
│   ├── extract.py                      # Incremental Search, archived sweep, history & association batching
│   ├── schemas.py                      # 12-table PyArrow Parquet landing contract
│   ├── landing.py                      # LocalLanding & VolumeLanding (databricks-sdk Files API)
│   ├── state.py                        # Atomic JSON watermark store with overlap lookback
│   └── synthetic.py                    # Deterministic 24-month Quillfield Software generator (3 batches)
├── dbt/
│   ├── dbt_project.yml                 # dbt Core 1.12 pins & flags
│   ├── profiles.yml                    # dev/ci (DuckDB UTC) + databricks (env_var only)
│   ├── packages.yml & package-lock.yml # dbt_utils 1.4.2
│   ├── macros/                         # stage_landing (adapter.dispatch), schema naming, cross-db helpers, generic landed_enum test
│   ├── models/
│   │   ├── staging/                    # 13 views + sources + unit test
│   │   ├── intermediate/               # 8 models (intervals, canonical contacts, funnel, opening pipeline, time spine)
│   │   └── marts/
│   │       ├── sales/                  # dim_owners/companies/contacts/pipeline_stages, fct_deals, fct_deal_stage_transitions, fct_pipeline_daily, fct_sales_activities
│   │       └── revenue/                # fct_funnel_monthly, fct_sales_performance_quarterly, ratio metrics
│   ├── snapshots/                      # snap_deals (YAML SCD2 snapshot)
│   ├── seeds/                          # seed_quotas.csv, seed_stage_mapping.csv
│   └── tests/                          # 7 singular reconciliation and business-rule tests
├── scripts/
│   ├── dbx_offline_compile.py          # Offline Databricks compile without a workspace
│   ├── check_databricks_sql.py         # sqlglot(databricks) parser + DuckDB-ism static gate
│   └── kpi_snapshot.py                 # Regenerates docs/sample_results.md from DuckDB
├── tests/                              # pytest suite (33 tests: settings, client, extractor, state, synthetic)
├── docs/
│   ├── architecture.md                 # System design, medallion flow, paid-workspace alternatives
│   ├── metrics.md                      # Governed KPI & MetricFlow catalog
│   ├── databricks-free-edition.md      # Click-by-click setup, limitations, D8 checklist
│   ├── decisions.md                    # Architecture Decision Records (ADRs)
│   ├── landing_contract.md             # 12-table PyArrow Bronze contract & synthetic traps
│   └── sample_results.md               # Reproducible synthetic KPI snapshot
├── requirements.in / requirements.txt
├── requirements-dev.in / requirements-dev.txt
├── Makefile
├── pyproject.toml
├── .env.example
└── LICENSE                             # MIT
```

## Disclaimer

**Quillfield Software**, its sales reps, companies, contacts, quotas, and metrics are **100% synthetic and fictional**. All synthetic email addresses and domains use RFC 2606 reserved `.example` domains (`quillfield.example` and `<company-slug>.example`). Databricks Free Edition is for non-commercial use only; never upload confidential or production customer data to a Free Edition workspace.

## Author

**Matheus Aragão Cavalcante** — Analytics Engineer

- GitHub: [github.com/matheus-aragao-cavalcante](https://github.com/matheus-aragao-cavalcante)
- LinkedIn: [linkedin.com/in/matheus2002ac](https://www.linkedin.com/in/matheus2002ac)

## Part of a 3-repo portfolio

All three repositories share one architecture. An incremental Python extractor lands typed Parquet; `stage_landing` exposes it to the same dbt Core 1.12 project on DuckDB (local and CI) or on Databricks Free Edition (Unity Catalog Volume + `COPY INTO`); Declarative Automation Bundles (formerly Databricks Asset Bundles) run it as a Lakeflow Job; and every repo ships MetricFlow metrics, unit tests, contracts, and an offline Databricks SQL gate in CI.

| # | Repository | Source system | Fictional business | Focus |
| --- | --- | --- | --- | --- |
| 1 | [product-analytics-postgres-dbt-databricks](https://github.com/matheus-aragao-cavalcante/product-analytics-postgres-dbt-databricks) | PostgreSQL (Supabase-compatible) | Trailmint, a freemium fitness app | Activation, DAU/WAU/MAU and stickiness, retention cohorts, trial-to-paid, MRR movements, churn and NRR |
| 2 | [erp-analytics-odoo-dbt-databricks](https://github.com/matheus-aragao-cavalcante/erp-analytics-odoo-dbt-databricks) | Odoo Community ERP (JSON-2 API) | Cobaltine Wholesale, a wholesale distributor | Gross margin at order-date cost, AR aging, DSO/DIO/DPO and cash conversion cycle, inventory days of supply, ABC Pareto, vendor performance |
| 3 | **[revenue-analytics-hubspot-dbt-databricks](https://github.com/matheus-aragao-cavalcante/revenue-analytics-hubspot-dbt-databricks)** (this repo) | HubSpot Free CRM (2026-09 API) | Quillfield Software, a B2B SaaS company | Lifecycle funnel, stage conversion and time-in-stage, win rate, sales cycle, point-in-time pipeline coverage vs quota, weighted forecast, sales velocity |

## License

Released under the [MIT License](LICENSE).

Third-party: `presentation/vendor/mediabunny.min.cjs` is [Mediabunny](https://github.com/Vanilagy/mediabunny) 1.66.5, vendored unmodified under the [Mozilla Public License 2.0](presentation/vendor/LICENSE-mediabunny.txt).
