# Architecture Decision Records (ADRs)

Short records of the key engineering decisions and trade-offs made in `revenue-analytics-hubspot-dbt-databricks`.

---

## ADR-001: External Python Ingestion -> UC Volume Files API -> `COPY INTO`

- **Context:** Databricks Free Edition restricts outbound internet access to a limited set of trusted domains (external CRM APIs fail) and does not support CDC Lakeflow Connect connectors.
- **Decision:** Run extraction externally (locally or in GitHub Actions) using a Python package (`ingestion/`) that validates records against PyArrow schemas, writes immutable Snappy Parquet batches (`<batch_id>.parquet`), and uploads them to `/Volumes/<catalog>/<schema>_raw/landing/hubspot/<table>/` via `databricks-sdk`'s Files API. Inside Databricks, `dbt run-operation stage_landing` runs `CREATE TABLE IF NOT EXISTS` and idempotent `COPY INTO` (`mergeSchema = true`).
- **Consequences:** Works identically on DuckDB (local `read_parquet` views) and Databricks Free Edition with zero third-party SaaS connectors. Trade-off: an external runner (GitHub Actions) must hold the HubSpot Service Key, and because GitHub-hosted runners are ephemeral without persisted `data/state/hubspot_watermarks.json`, each dispatch re-extracts from the beginning (staging deduplicates overlapping batches and `COPY INTO` skips already-loaded files) until watermark state is persisted.

---

## ADR-002: HubSpot `2026-09` Date-Versioned REST API & Service Keys Only

- **Context:** HubSpot sunset creation of legacy private apps in late 2026 and scheduled legacy `/crm/v3` and `/crm/v4` paths for deprecation/end-of-support (2027). HubSpot's Search API caps queries at 10,000 results, allows only one sort field, and rate-limits at 5 req/s per account without rate-limit headers.
- **Decision:** Enforce `HUBSPOT_API_VERSION=2026-09` across all endpoints (`/crm/objects/2026-09/...`, `/crm/associations/2026-09/...`, `/crm/pipelines/2026-09/...`, `/crm/owners/2026-09`, `/crm/properties/2026-09/...`). Authenticate with a HubSpot Service Key (`Authorization: Bearer`). Implement a GCRA token bucket (`<= 9 req/s` overall, `<= 4 req/s` Search), abort immediately on HTTP `429` with `policyName == "DAILY"`, and slice Search windows under `9,800` records using a single ascending sort (falling back to `hs_object_id` slicing if `>= 9,800` records share one millisecond timestamp).
- **Consequences:** Future-proof against HubSpot v3/v4 sunset and resilient to 10k-result truncation. Trade-off: Service Keys are in public beta and engagement scopes (`calls`/`meetings`) should be confirmed on the target HubSpot account during first live setup (see [docs/databricks-free-edition.md](databricks-free-edition.md)).

---

## ADR-003: Dual-Engine DuckDB + Databricks with Offline SQL Gate

- **Context:** Contributors and CI pipelines need fast, free, zero-credential end-to-end verification, while the production target is Databricks SQL on Delta Lake. DuckDB accepts syntax (e.g., `read_parquet`, `epoch_ms`, `arg_max`) that fails on Databricks, and dbt JSON-schema deprecations only fire on warehouse adapters such as Databricks.
- **Decision:** Maintain two dbt targets (`dev`/`ci` on DuckDB 2.0; `databricks` on Databricks SQL), use dbt cross-database macros and `adapter.dispatch` (`stage_landing`, timestamp/date helpers), switch `fct_deals` incremental strategy by `target.type` (`merge` on Databricks vs `delete+insert` on DuckDB), and enforce both `--target databricks` deprecation parsing and offline compilation (`scripts/dbx_offline_compile.py` -> `dbt/target/databricks`) + `sqlglot(read="databricks")` validation (`scripts/check_databricks_sql.py`) in CI.
- **Consequences:** CI runs end to end on a free GitHub-hosted runner without Databricks credentials and prevents DuckDB-isms from leaking into Databricks SQL. Trade-off: compiling to a separate target path (`dbt/target/databricks`) is required so DuckDB-compiled unit-test SQL does not pollute the Databricks SQL check, and live Databricks runtime behavior (`COPY INTO`, `merge`, `snap_deals`, contracts) still requires one live workspace verification (D8).

---

## ADR-004: Raw String Properties in Bronze, Explicit Casting in Silver

- **Context:** HubSpot CRM object properties (`amount`, `closedate`, `annualrevenue`, `numberofemployees`, `hs_call_duration`) arrive as strings, frequently mixing empty strings `""`, padded whitespace, ISO-8601 `Z`/offset timestamps, and millisecond-epoch numeric strings.
- **Decision:** Preserve CRM object properties verbatim as `string` in the PyArrow Parquet landing contract while typing record envelopes (`created_at`, `updated_at`, `archived_at`, `_extracted_at` as naive UTC `timestamp[us]`) and reference tables (`pipeline_stages.probability` as `decimal128(18,2)`). Perform all trimming, `"" -> NULL` conversion, timestamp normalization, and numeric casting in `dbt/models/staging/stg_hubspot__*`, guarded by unit tests and dynamic `landed_enum` tests backed by `stg_hubspot__property_definitions`.
- **Consequences:** Ingestion never crashes on malformed CRM user input, and bad values remain auditable in Bronze. Trade-off: Silver staging SQL is slightly more verbose because every property is explicitly parsed and cast.

---

## ADR-005: Point-in-Time Pipeline Reconstruction & Carry-Back Trade-Off

- **Context:** HubSpot Free CRM does not expose calculated stage entry properties (`hs_v2_date_entered_*`), retains at most 20 revisions for deal properties (`dealstage`), and provides no property revision history for `amount` or `hubspot_owner_id`.
- **Decision:** Reconstruct deal stage intervals (`int_deal_stage_intervals`) from `deal_stage_history` (preserving stage skips, backward moves, reopens out of `closedlost`, and archive exits), and combine them with batch-level deal observations (`int_deal_observations`) to build daily UTC midnight opening pipeline snapshots (`int_pipeline_opening` -> `fct_pipeline_daily`). For stage intervals preceding the first landed observation, carry back the earliest observed `amount` and `hubspot_owner_id`; later edits take effect from their `_extracted_at` timestamp.
- **Consequences:** Enables historical daily pipeline reporting and quarter-opening pipeline coverage even on HubSpot Free CRM. Trade-off: pre-extraction amount/owner edits cannot be observed retrospectively (they appear as the first observed value), and deals with >20 stage revisions lose their oldest transitions in HubSpot.

---

## ADR-006: Canonical Contact Deduplication & Monotonic Funnel Milestones

- **Context:** CRM exports routinely contain duplicate contact records differing only in email casing or surrounding whitespace (planted at ~1.5% in synthetic data), and contacts often jump directly to later lifecycle stages (e.g., `customer`) or regress to earlier stages.
- **Decision:** Map source contact IDs to a canonical identity (`int_contact_identities`) by trimmed lower-case email, preferring the oldest active record (stable ID tie-break) while keeping blank emails separate. Compute funnel milestones (`int_contact_funnel_milestones`) across all aliases of a canonical contact as the **earliest event at that stage or any later funnel stage** (`lead` -> `mql` -> `sql` -> `opportunity` -> `customer`). `subscriber` precedes `lead`; `other` and `evangelist` add no milestones.
- **Consequences:** Guarantees a strictly non-increasing cohort funnel (`leads >= mqls >= sqls >= opportunities >= customers`, enforced by a singular test), ensures customer-only or stage-skipping contacts are counted at every passed milestone, and prevents duplicate emails from inflating cohort sizes. Trade-off: milestones sharing the same qualifying timestamp contribute `0` days to stage-to-stage elapsed medians.

---

## ADR-007: Close-Date Slip Tracking Across Batches + `snap_deals` SCD2

- **Context:** HubSpot does not expose revision history for `closedate` on Free CRM.
- **Decision:** Combine two mechanisms: (1) `stg_hubspot__deal_versions` and `int_deal_observations` compare successive non-stale landed batches and count every positive `closedate` move while both observations are in open stages (`slipped_count` in `fct_deals`); (2) `snap_deals` (YAML SCD Type 2 snapshot checking `dealstage`, `amount`, `closedate`, `hubspot_owner_id`, and `archived`) captures prospective changes across dbt runs.
- **Consequences:** Captures close-date slips even between dbt runs when multiple Parquet batches land, while `snap_deals` maintains an auditable SCD2 history table. Trade-off: slips occurring and reverting between two extractions are unobservable (yielding 77 observed slips in the 3-batch synthetic dataset vs 130 planted intermediate edits).

---

## ADR-008: dbt Core 1.12 New Semantic Layer Spec & Fusion/v2 Readiness

- **Context:** Legacy `semantic_models:` and `measures:` YAML keys are deprecated in dbt v2 (`dbt-oss` / proprietary `dbt`), and generic test kwargs outside `arguments:` or configs outside `config:` trigger deprecation warnings.
- **Decision:** Pin `dbt-core>=1.12.0,<1.13`, `dbt-duckdb>=1.11.1,<1.12`, `dbt-databricks>=1.13.1,<1.14`, `dbt-metricflow>=0.16.0,<0.17`, and `dbt_utils>=1.4.2,<2.0.0`. Author all semantic models and simple metrics directly on model entries (`semantic_model: {enabled: true}`), declare ratio metrics under top-level `metrics:`, define `metricflow_time_spine` in YAML, enforce zero deprecations on both `databricks` and `ci` targets, and run a non-blocking `dbt parse --target ci --use-v2-parser` check in CI.
- **Consequences:** Zero deprecation warnings on dbt Core 1.12, validated with the dbt v2 parser (`dbt-oss` is the Apache-2.0 v2 option, though the standalone v2 binary is not executed in CI). Trade-off: `dbt deps` in dbt Core 1.12 writes `package-lock.yml` without package names, producing one harmless non-blocking v2 parser warning (`dbt1041`).

---

## ADR-009: Bundle Without `resources.catalogs` or `mode:`; Seed Before `run --empty`

- **Context:** On Databricks Free Edition, declaring `resources.catalogs` in a bundle fails (`Metastore storage root URL does not exist`), `mode: development` prefixes resource names unexpectedly, and scheduled triggers can exhaust the daily serverless quota. In dbt CI on a fresh warehouse, `dbt run --empty` fails if models reference seeds that have not yet been loaded.
- **Decision:** Omit `resources.catalogs`, `mode:`, and job schedules from `databricks.yml` / `resources/revenue_analytics.yml` (targeting the existing `workspace` catalog and running jobs on demand via `databricks bundle run -t free dbt_build`). In local/CI fresh-warehouse runs, execute `dbt seed` immediately between `stage_landing` and `dbt run --empty`.
- **Consequences:** Predictable Unity Catalog object names, zero unintended quota burn, and reliable cold-start CI builds with unit-test relation metadata intact.
