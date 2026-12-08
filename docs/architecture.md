# Architecture — `revenue_analytics`

This document describes the end-to-end architecture of `revenue-analytics-hubspot-dbt-databricks`, covering HubSpot CRM extraction, immutable Parquet landing, dual-engine dbt Core 1.12 transformations (DuckDB and Databricks Free Edition), the MetricFlow semantic layer, CI quality gates, and paid-workspace alternatives.

---

## 1. End-to-End System Flow

Extraction always runs **outside Databricks** (locally or in GitHub Actions). Databricks Free Edition restricts outbound internet access to a limited set of trusted domains and does not support CDC Lakeflow Connect connectors. Decoupling extraction from transformation through an immutable Parquet landing contract also allows the exact same dbt project to execute identically against DuckDB locally/in CI and against Delta tables on a Databricks serverless SQL warehouse.

```mermaid
flowchart LR
    subgraph External["External Ingestion (Local or GitHub Actions)"]
        HS["HubSpot CRM 2026-09 API"]
        SYN["Deterministic Synthetic Generator"]
        PY["Python Extractor (ingestion/)"]
        WM["JSON Watermark Store (10-min Overlap)"]
    end

    subgraph Storage["Immutable Parquet Landing"]
        FS["Local Filesystem (data/landing/hubspot)"]
        UCV["Databricks UC Volume (/Volumes/workspace/revenue_analytics_raw/landing/hubspot)"]
    end

    subgraph Compute["Warehouse Transformation (dbt Core 1.12)"]
        DUCK["DuckDB 2.0 (dev / ci targets)"]
        DBX["Databricks Free Edition (Serverless SQL Warehouse)"]
    end

    subgraph Delivery["Governance and Consumption"]
        MF["MetricFlow Semantic Layer (10 Metrics)"]
        EXP["Exposure: Revenue Cockpit (planned AI/BI dashboard)"]
    end

    HS -->|"Service Key Bearer Auth"| PY
    SYN --> FS
    WM <--> PY
    PY -->|"Snappy Parquet (12 Tables)"| FS
    FS -->|"databricks-sdk Files API"| UCV
    FS -->|"stage_landing: read_parquet views"| DUCK
    UCV -->|"stage_landing: COPY INTO Delta"| DBX
    DUCK --> MF
    DBX --> MF
    MF --> EXP
```

---

## 2. Ingestion Layer (`ingestion/`)

The Python extractor implements the 12-table Bronze landing contract documented in [docs/landing_contract.md](landing_contract.md).

### HubSpot `2026-09` API Strategy
- **Date-versioned endpoints only:** Every HTTP request uses `/crm/.../2026-09/...` (`HUBSPOT_API_VERSION=2026-09`). Legacy `/crm/v3` and `/crm/v4` paths are rejected in configuration validation.
- **Authentication:** HubSpot **Service Key** (`HUBSPOT_ACCESS_TOKEN`, sent as `Authorization: Bearer`), with a `2026.09` static-auth private project app as fallback. Legacy private apps are never used.
- **Throttling & retries (`hubspot_client.py`):** A monotonic-clock GCRA token bucket enforces `<= 9 req/s` overall and `<= 4 req/s` on Search endpoints. HTTP `429` (non-daily), `502`, `503`, `504`, and connection errors retry with exponential backoff and jitter (honoring `Retry-After` if present). HTTP `429` with `policyName == "DAILY"` aborts immediately without retrying.
- **Incremental Search & 10,000-result cap:** Incremental objects (`companies`, `contacts`, `deals`, `calls`, `meetings`) query `POST /crm/objects/2026-09/{obj}/search` filtered `GTE` the watermark minus a 10-minute lookback overlap (`lastmodifieddate` for contacts; `hs_lastmodifieddate` for all other objects), with **one ascending sort** on the cursor. Before reaching HubSpot's 10,000-result cap per query (default threshold `9,800`), the client advances the lower bound to a new time window; if `>= 9,800` records share an identical millisecond timestamp, it slices that instant by `hs_object_id`.
- **Soft-delete sweep:** Each run performs a list sweep with `archived=true` to capture soft-deleted records (`archived`, `archived_at`). Permanent GDPR purges remove records from both active and archived endpoints and are a documented source limitation.
- **Property histories & associations:** For **active** IDs extracted in the batch, the extractor calls `POST /crm/objects/2026-09/{deals,contacts}/batch/read` (`propertiesWithHistory`, chunks of 50) to capture `deal_stage_history` (HubSpot 20-revision cap) and `contact_lifecycle_history` (45-revision cap), and `POST /crm/associations/2026-09/deals/{companies,contacts}/batch/read` (chunks of 1,000) for deal associations.
- **Full-refresh reference tables:** `owners` (`archived=false` + `true`), `pipeline_stages` (`/crm/pipelines/2026-09/deals`), and `property_definitions` (`/crm/properties/2026-09/{obj}`) refresh in full every run.
- **Typed PyArrow Parquet contract (`schemas.py`):** Every file is written atomically as an immutable `<batch_id>.parquet` Snappy file. Timestamps land as naive UTC `timestamp[us]`, typed ratios (`pipeline_stages.probability`) as `decimal128(18,2)`, and CRM object properties verbatim as `string` so dirty user input never breaks extraction. Every row carries `_extracted_at` and `_batch_id`.

---

## 3. Dual-Engine Landing & Storage

| Concern | Local / CI (`dev`, `ci` targets) | Databricks Free Edition (`databricks` target) |
| --- | --- | --- |
| Engine | DuckDB 2.0 (`dbt-duckdb` 1.11) | Serverless SQL Warehouse 2X-Small (`dbt-databricks` 1.13) |
| Catalog / Schema | Default catalog; `main`, `main_raw`, `main_staging`, `main_intermediate`, `main_seeds`, `main_snapshots` | `workspace`; `revenue_analytics`, `revenue_analytics_raw`, `revenue_analytics_staging`, `revenue_analytics_intermediate`, `revenue_analytics_seeds`, `revenue_analytics_snapshots` |
| Landing path | `data/landing/hubspot/<table>/<batch_id>.parquet` | `/Volumes/workspace/revenue_analytics_raw/landing/hubspot/<table>/<batch_id>.parquet` |
| Upload mechanism | Local filesystem write (`LocalLanding`) | `databricks-sdk` Files API (`w.files.create_directory` + `w.files.upload_from`, `VolumeLanding`) |
| `stage_landing` macro | `CREATE OR REPLACE VIEW ... AS SELECT * FROM read_parquet(..., union_by_name = true)` | `CREATE TABLE IF NOT EXISTS` + idempotent `COPY INTO` (`FILEFORMAT = PARQUET`, `mergeSchema = true`) |
| Incremental strategy (`fct_deals`) | `delete+insert` (`unique_key = deal_id`) | `merge` (`unique_key = deal_id`) |
| Session timezone | `settings: {TimeZone: UTC}` + `on-run-start` | Local `dbt-databricks` runs use `session_properties: {timezone: UTC}`; the bundle job excludes `dbt/profiles.yml` and relies on the SQL warehouse's `TIMEZONE` setting (documented default `UTC`), with `on-run-start` `SET TIME ZONE 'UTC'` as best effort |

Schema names are controlled consistently by `dbt/macros/generate_schema_name.sql` (`<target.schema>_<custom_schema_name>` when a custom schema is configured; `<target.schema>` for Gold marts).

---

## 4. Transformation DAG (Medallion Layers)

```mermaid
flowchart TD
    subgraph Bronze["Bronze (_raw) — 12 Sources"]
        RAW["owners, pipeline_stages, property_definitions, companies, contacts, deals, deal_stage_history, contact_lifecycle_history, deal_company_associations, deal_contact_associations, calls, meetings"]
        SEEDS["Seeds: seed_quotas, seed_stage_mapping"]
    end

    subgraph Staging["Silver: Staging (_staging) — 13 Views"]
        STG_REF["stg_hubspot__owners, stg_hubspot__pipeline_stages, stg_hubspot__property_definitions"]
        STG_ENT["stg_hubspot__companies, stg_hubspot__contacts, stg_hubspot__calls, stg_hubspot__meetings"]
        STG_DEAL["stg_hubspot__deal_versions -> stg_hubspot__deals"]
        STG_HIST["stg_hubspot__deal_stage_history, stg_hubspot__contact_lifecycle_history"]
        STG_ASSC["stg_hubspot__deal_companies, stg_hubspot__deal_contacts"]
    end

    subgraph Intermediate["Silver: Intermediate (_intermediate) — 8 Models"]
        INT_ID["int_contact_identities -> int_contact_funnel_milestones"]
        INT_DEAL["int_deal_observations, int_deal_stage_intervals, int_deal_attribution"]
        INT_PIPE["int_pipeline_days -> int_pipeline_opening"]
        SPINE["metricflow_time_spine (Table)"]
    end

    subgraph Gold["Gold: Marts & Snapshots — 10 Marts + 1 Snapshot"]
        DIMS["dim_owners, dim_companies, dim_contacts, dim_pipeline_stages"]
        FCT_SALES["fct_deals (Incremental + Contract), fct_deal_stage_transitions, fct_pipeline_daily, fct_sales_activities"]
        FCT_REV["fct_funnel_monthly, fct_sales_performance_quarterly (Contract)"]
        SNAP["snap_deals (SCD Type 2 Snapshot)"]
    end

    subgraph Semantic["Semantic Layer & Exposure"]
        SEM["4 Semantic Models (dim_owners, fct_deals, fct_pipeline_daily, fct_sales_performance_quarterly) + 10 Metrics"]
        DASH["Exposure: Revenue Cockpit (planned AI/BI dashboard)"]
    end

    RAW --> STG_REF
    RAW --> STG_ENT
    RAW --> STG_DEAL
    RAW --> STG_HIST
    RAW --> STG_ASSC

    STG_ENT --> INT_ID
    STG_HIST --> INT_ID
    STG_DEAL --> INT_DEAL
    STG_HIST --> INT_DEAL
    STG_ASSC --> INT_DEAL
    INT_ID --> INT_DEAL
    STG_DEAL --> INT_PIPE
    INT_DEAL --> INT_PIPE
    SEEDS --> DIMS
    SEEDS --> FCT_REV

    STG_REF --> DIMS
    STG_ENT --> DIMS
    INT_ID --> DIMS
    STG_DEAL --> SNAP

    DIMS --> FCT_SALES
    INT_DEAL --> FCT_SALES
    INT_PIPE --> FCT_SALES
    STG_ENT --> FCT_SALES

    DIMS --> FCT_REV
    INT_ID --> FCT_REV
    FCT_SALES --> FCT_REV
    INT_PIPE --> FCT_REV

    FCT_SALES --> SEM
    FCT_REV --> SEM
    SPINE --> SEM
    FCT_SALES --> DASH
    FCT_REV --> DASH
```

### Key Modeling Patterns
- **Staging (13 views):** Explicitly trims and casts every column, turns empty strings `""` into `NULL`, parses both millisecond-epoch and ISO-8601 `Z`/offset timestamps to naive UTC, deduplicates CDC batches (`updated_at DESC, _extracted_at DESC, archived DESC`), lower-cases emails/domains, and validates enum values dynamically against landed `property_definitions` via the custom `landed_enum` generic test. `stg_hubspot__deal_versions` preserves batch-level deal observations so close-date slips and owner/amount edits can be reconstructed.
- **Intermediate (7 views + 1 table):**
  - `int_contact_identities` merges duplicate contacts sharing a normalized email (keeping the oldest active contact ID as canonical) while keeping blank-email contacts separate.
  - `int_contact_funnel_milestones` computes each canonical contact's earliest qualifying timestamp at each funnel stage (`lead`, `mql`, `sql`, `opportunity`, `customer`) or any later funnel stage across all aliases.
  - `int_deal_stage_intervals` constructs contiguous stage intervals, preserving stage skips, backward moves, reopens from `closedlost`, and archive boundaries.
  - `int_deal_observations` builds validity windows for amount and owner across landed batches and carries the first observed values back to earlier stage history.
  - `int_pipeline_days` and `int_pipeline_opening` materialize daily UTC midnight opening pipeline snapshots across open stages and owners.
  - `metricflow_time_spine` provides the daily calendar spine required by dbt Core 1.12 / MetricFlow.
- **Gold Marts (10 tables) & Snapshot:**
  - `fct_deals` is incremental with a `row_fingerprint` change check and an enforced model contract (`contract: {enforced: true}`, `on_schema_change: append_new_columns`).
  - `fct_sales_performance_quarterly` also carries an enforced model contract.
  - `snap_deals` is a YAML SCD Type 2 snapshot (`strategy: check` on `dealstage`, `amount`, `closedate`, `hubspot_owner_id`, `archived`) with portable `dbt_valid_to_current: "cast('9999-12-31' as timestamp)"`.
- **Semantic Layer (dbt Core 1.12 spec):** `semantic_model: {enabled: true}` is enabled on `dim_owners` (primary `owner` entity with `team_id` / `team_name` dimensions, no metrics), and semantic models plus simple metrics are defined directly on `fct_deals`, `fct_pipeline_daily` (with `non_additive_dimension: {name: snapshot_date, window_agg: max}`), and `fct_sales_performance_quarterly`; ratio metrics (`win_rate`, `quota_attainment`) are declared at top-level `metrics:`.

---

## 5. Orchestration & CI Verification

### Databricks Declarative Automation Bundle
- `databricks.yml` defines bundle `revenue_analytics` and default target `free` (no `mode:` so resource names remain predictable). `sync.include` ships `dbt/dbt_packages/**` (populated by `dbt deps` before deploy) and `sync.exclude` excludes `dbt/profiles.yml` so the serverless `dbt_task` uses its generated warehouse-mode profile.
- `resources/revenue_analytics.yml` declares the raw schema (`${var.schema}_raw`), the `landing` UC Volume, and one Lakeflow Job (`revenue_analytics_dbt_build`) running `dbt run-operation stage_landing` and `dbt build --exclude-resource-type unit_test` on serverless environment version `"5"` with pinned `dbt-core>=1.12.0,<1.13` and `dbt-databricks>=1.13.1,<1.14`. `resources.catalogs` is omitted because catalog creation is unsupported on Free Edition.
- `.github/workflows/pipeline.yml` executes the S4 deployment order: `dbt deps` -> `databricks bundle deploy -t free` -> `python -m ingestion extract --backend local` -> `python -m ingestion upload` -> `databricks bundle run -t free dbt_build`.

### Offline Databricks CI Gate
`.github/workflows/ci.yml` never connects to Databricks yet still verifies Databricks compatibility on every commit:
1. Parses the dbt project with `--target databricks` and `--target ci` under `--warn-error-options '{"error": ["Deprecations"]}'` (critical because JSON-schema deprecations only fire on Databricks/warehouse targets, not DuckDB).
2. Builds and tests everything end-to-end on DuckDB (`stage_landing`, `dbt seed`, `dbt run --empty`, `dbt build`, `mf validate-configs`, `mf query`, `dbt docs generate`).
3. Runs `scripts/dbx_offline_compile.py --target databricks --target-path dbt/target/databricks`, which stubs the Databricks SQL connector in memory and renders every model and test to Databricks SQL in an isolated directory.
4. Runs `scripts/check_databricks_sql.py dbt/target/databricks/compiled`, parsing every compiled SQL file with `sqlglot(read="databricks")` and failing if any DuckDB-only function leaks into Databricks SQL.

---

## 6. Production Alternatives (Paid Workspace; Not Runnable on Free Edition)

On a paid Databricks workspace (AWS, Azure, or GCP) with account-level administration and unrestricted egress, teams can evolve this architecture without rewriting the dbt Silver/Gold layers:

- **Managed HubSpot ingestion:** Replace the external Python extractor with the managed **Databricks Lakeflow Connect HubSpot connector** (browser OAuth only; unsupported on Databricks Free Edition, where CDC Lakeflow Connect connectors are unavailable).
- **Workload identity (OIDC):** Replace Personal Access Tokens (`DATABRICKS_TOKEN`, 90-day idle revocation) with GitHub Actions OIDC token federation configured at the Databricks Account Console.
- **Dedicated compute & multi-environment bundles:** Add `dev`/`staging`/`prod` targets in `databricks.yml`, attach a native Lakeflow Jobs schedule trigger instead of GitHub Actions `workflow_dispatch`, and configure per-environment Unity Catalog catalogs (`dev`, `prod`) with fine-grained grants and Lakehouse Monitoring on `fct_deals` and `fct_pipeline_daily`.
