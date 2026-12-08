# Running on Databricks Free Edition (Click-by-Click Guide)

This guide walks through deploying and running `revenue-analytics-hubspot-dbt-databricks` on **Databricks Free Edition** using **Declarative Automation Bundles (formerly Databricks Asset Bundles)**, Unity Catalog Volumes, and a serverless **Lakeflow Job**.

---

## 1. Free Edition Terms & Limitations (Read First)

Databricks Free Edition replaced the retired Community Edition (2025) and is `"Forever free with daily limits"` under the following verified constraints:

- **Non-commercial use & data policy:** Free Edition is for personal, educational, and non-commercial use only. Per Databricks' Free Edition terms, `"Databricks reserves the right to train on your data"`, there is no SLA, and inactive accounts may be deleted. **Never upload real or confidential customer data — use synthetic data only.**
- **Compute & concurrency caps:** Serverless compute only; **1 SQL warehouse (`2X-Small`)**; at most **5 concurrent job tasks**; **1 active pipeline per type**; no Account Console or account APIs; no private networking. When the daily quota is exceeded, compute turns off for the rest of the day (stored data is kept).
- **Restricted egress & no CDC connectors:** Per Databricks' limitations page, `"outbound internet access is restricted to a limited set of trusted domains"` (external CRM APIs fail from inside Free Edition), and **CDC Lakeflow Connect connectors are unsupported**. That is why extraction runs externally (locally or in GitHub Actions) and lands Parquet files into a Unity Catalog Volume via the Files API.
- **No bundle catalog creation:** Declaring `resources.catalogs` in a bundle fails on Free Edition (`Metastore storage root URL does not exist`). This repository uses the pre-existing default catalog (`workspace`) and creates only `workspace.revenue_analytics_raw`, the `landing` Volume, and the dbt Lakeflow Job.
- **Included analytics tools:** Serverless SQL, Unity Catalog default storage, **AI/BI dashboards**, and **Genie Agents (formerly Genie Spaces)** are included; Power BI and Tableau can also query default-storage tables over ODBC/JDBC.

---

## 2. Step-by-Step Workspace Setup

### Step 1: Create your workspace and collect identifiers
1. Sign up and log into **Databricks Free Edition**.
2. Open the **SQL Editor** and confirm the default catalog name:
   ```sql
   SELECT current_catalog(), current_schema();
   ```
   Expected default catalog: `workspace` (if your workspace returns a different name, override `DATABRICKS_CATALOG` / `BUNDLE_VAR_catalog`).
3. Go to **Compute > SQL Warehouses**, open the default serverless `2X-Small` warehouse, and click **Connection details**:
   - Copy **Server hostname** -> save with `https://` prefix as `DATABRICKS_HOST` (e.g., `https://dbc-xxxxxxxx-xxxx.cloud.databricks.com`). One `https://` URL works across the Databricks CLI, `databricks-sdk`, and `dbt-databricks`.
   - Copy **HTTP path** -> save as `DATABRICKS_HTTP_PATH` (e.g., `/sql/1.0/warehouses/0123456789abcdef`; used for local `dbt-databricks` runs).
   - Copy the trailing 16-character **Warehouse ID** (`0123456789abcdef`) -> save as `DATABRICKS_WAREHOUSE_ID` (exported as `BUNDLE_VAR_warehouse_id` for bundle deployment).

### Step 2: Create a Personal Access Token (PAT)
1. In Databricks, click your profile icon -> **Settings > Developer > Access tokens > Manage > Generate new token**.
2. Give it a descriptive name (e.g., `revenue-analytics-ci`) and save the token as `DATABRICKS_TOKEN`.
3. **Important auth notes:**
   - PATs unused for **90 days** are automatically revoked by Databricks.
   - Default PATs (`"scopes": []`) carry `all-apis` permissions.
   - GitHub Actions OIDC token federation requires an account-level federation policy (unavailable on Free Edition) and is an upgrade path for paid workspaces. OAuth U2M is optional and unverified on Free Edition hosts.

### Step 3: Create a HubSpot Service Key (only if extracting from a real HubSpot portal)
*(Skip this step if you only want to test Databricks Free Edition with synthetic Parquet batches via `python -m ingestion synth`.)*

1. In your HubSpot portal, navigate to **Development > Keys > Service keys** (requires Super Admin or Developer tools access; Service Keys are in public beta). Never use legacy private apps (new creation is sunset).
2. Grant read scopes:
   - `crm.objects.contacts.read`, `crm.objects.companies.read`, `crm.objects.deals.read`, `crm.objects.owners.read`
   - `crm.schemas.contacts.read`, `crm.schemas.companies.read`, `crm.schemas.deals.read`
   - `crm.objects.calls.read`, `crm.objects.meetings.read` (select if offered by the scope picker; `crm.objects.contacts.read` covers engagements on portals where separate activity scopes are absent)
3. Copy the token as `HUBSPOT_ACCESS_TOKEN`.
4. **Fallback:** If Service Keys are not enabled on your free portal, create a `2026.09` HubSpot project app with `auth.type: static` and `distribution: private` and store its bearer token in `HUBSPOT_ACCESS_TOKEN`.

### Step 4: Configure GitHub Actions Secrets and Variables
In your GitHub repository, open **Settings > Secrets and variables > Actions**:

- **Repository Secrets:**
  - `DATABRICKS_TOKEN`: your Databricks PAT
  - `HUBSPOT_ACCESS_TOKEN`: your HubSpot Service Key (for `.github/workflows/pipeline.yml`)
- **Repository Variables:**
  - `DATABRICKS_HOST`: `https://dbc-xxxxxxxx-xxxx.cloud.databricks.com`
  - `DATABRICKS_WAREHOUSE_ID`: your 16-character SQL Warehouse ID
  - *(Optional)* `DATABRICKS_CATALOG`: defaults to `workspace`
  - *(Optional)* `DATABRICKS_SCHEMA`: defaults to `revenue_analytics`

---

## 3. Deploy and Run

### Option A: Local CLI (works with synthetic data OR real HubSpot)

Install the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install.html) v1.20.0 or later (v1.30.0 was the latest when this was written), set your `.env` / shell environment variables (`DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `BUNDLE_VAR_warehouse_id`, `DATABRICKS_CATALOG=workspace`, `DATABRICKS_SCHEMA=revenue_analytics`), and run in exact **S4 order** (deploy **before** the first upload so the `landing` Volume exists):

```bash
# 1. Populate gitignored dbt/dbt_packages/ for bundle sync
(cd dbt && ../.venv/bin/dbt deps)

# 2. Validate and deploy bundle (creates workspace.revenue_analytics_raw + landing Volume + Lakeflow Job)
databricks bundle summary -t free
databricks bundle deploy -t free

# 3. Produce Parquet batches (synthetic for zero-account demo, OR `extract --backend local` with HUBSPOT_ACCESS_TOKEN)
.venv/bin/python -m ingestion synth
# .venv/bin/python -m ingestion extract --backend local

# 4. Upload immutable Parquet batches to /Volumes/workspace/revenue_analytics_raw/landing/hubspot/
.venv/bin/python -m ingestion upload

# 5. Execute the serverless dbt_task Lakeflow Job (stage_landing via COPY INTO + dbt build excluding unit tests)
databricks bundle run -t free dbt_build
```

*(On Windows PowerShell, replace `.venv/bin/...` with `.venv/Scripts/python.exe` and `.venv/Scripts/dbt.exe`.)*

### Option B: GitHub Actions (`pipeline.yml`)
1. Open the **Actions** tab -> select **Pipeline (HubSpot to Databricks Free Edition)** -> click **Run workflow**.
2. **Watermark state on GitHub runners:** GitHub-hosted runners are ephemeral and `.github/workflows/pipeline.yml` does not persist `data/state/hubspot_watermarks.json`, so without persisted state every dispatch re-extracts from the beginning (dbt staging deduplicates overlapping batches and `COPY INTO` skips already-loaded Parquet files). The `full_refresh` input therefore only changes behavior for local runs or once watermark state is persisted between runs.
3. The workflow installs `requirements.txt`, runs `dbt deps`, installs the Databricks CLI via `databricks/setup-cli` (pinned to the `v1.30.0` commit SHA `1bca69a5e7bb003a1e8185ee32366bf05d3acbad`), deploys the bundle, extracts from HubSpot `2026-09`, uploads Parquet files to the UC Volume, and triggers `databricks bundle run -t free dbt_build`.
4. **Portfolio quota tip:** If you run all three portfolio repositories against the same Free Edition workspace, trigger them **one after another** (never simultaneously) to respect the single `2X-Small` warehouse, 5-concurrent-task cap, and daily quota.

---

## 4. First-Login Verification Checklist (D8)

Because CI verifies Databricks SQL offline (`scripts/dbx_offline_compile.py` + `scripts/check_databricks_sql.py`) without a live workspace, verify these items on your first real run:

### Databricks Free Edition checks
- [ ] **Default catalog & warehouse ID:** Confirm `SELECT current_catalog()` returns `workspace` and `BUNDLE_VAR_warehouse_id` matches your `2X-Small` serverless warehouse.
- [ ] **Warehouse session timezone:** Run `SELECT current_timezone()` on the SQL warehouse and expect `UTC`. Because `databricks.yml` excludes `dbt/profiles.yml`, the Lakeflow `dbt_task` uses the Databricks-generated profile (`session_properties` in `profiles.yml` never applies there) and `on-run-start` `SET TIME ZONE 'UTC'` is session-scoped. If `current_timezone()` is not `UTC`, set the `TIMEZONE` SQL configuration parameter to `UTC` for the workspace's SQL warehouses in workspace admin settings, because all landed timestamps are naive UTC.
- [ ] **Resource names without `mode:`:** Run `databricks bundle summary -t free` and verify the raw schema is `revenue_analytics_raw`, the Volume is `landing`, and the job is `revenue_analytics_dbt_build` (no unexpected `dev_` prefixes).
- [ ] **Package sync:** Confirm `sync.include: [dbt/dbt_packages/**]` uploads `dbt_utils` installed by `dbt deps` to the workspace bundle directory (without shipping `dbt/profiles.yml`).
- [ ] **Serverless warehouse-mode `dbt_task`:** Confirm `databricks bundle run -t free dbt_build` accepts `warehouse_id` + `catalog` + `schema` on serverless environment version `"5"` and generates a valid profile automatically. *(Fallback if warehouse mode is rejected: switch to a `profiles_directory`-based profile template without `warehouse_id`.)*
- [ ] **Volume upload & `COPY INTO`:** After `python -m ingestion upload` and `stage_landing`, run an ad-hoc check in the SQL Editor:
  ```sql
  SELECT count(*), max(_extracted_at)
  FROM read_files('/Volumes/workspace/revenue_analytics_raw/landing/hubspot/deals', format => 'parquet');

  SELECT count(*), max(_extracted_at)
  FROM workspace.revenue_analytics_raw.deals;
  ```
- [ ] **All 12 raw tables materialized:** After the first upload and `stage_landing`, confirm all 12 raw tables under `workspace.revenue_analytics_raw` exist with their expected columns (the first run must be a full extract so every table folder exists in the Volume, even if a table has 0 rows).
- [ ] **Warehouse runtime features:** Confirm `on-run-start` (`SET TIME ZONE 'UTC'`), `snap_deals` SCD2 snapshot, `fct_deals` incremental `merge`, and enforced contracts on `fct_deals` and `fct_sales_performance_quarterly` all succeed on the live SQL warehouse.

### HubSpot Free CRM checks (when connecting a live portal)
- [ ] **Service Key availability:** Confirm **Development > Keys > Service keys** is available on your free HubSpot portal (or switch to a `2026.09` static-auth private project app).
- [ ] **Engagement scopes:** Verify whether `crm.objects.calls.read` and `crm.objects.meetings.read` appear in the scope picker or are covered by `crm.objects.contacts.read`.
- [ ] **Stage metadata & history payload:** Confirm `GET /crm/pipelines/2026-09/deals` returns `metadata.isClosed` (otherwise the extractor falls back to `probability IN (0.00, 1.00)`) and `POST /crm/objects/2026-09/deals/batch/read` accepts `propertiesWithHistory`.
- [ ] **Enum drift:** Inspect `workspace.revenue_analytics_staging.stg_hubspot__property_definitions` for any new HubSpot enum values (such as newer `hs_analytics_source` options) verified by the case-insensitive dynamic `landed_enum` test. Note that `hs_call_disposition` is configured with `severity: warn` because HubSpot's Properties API may return empty options for call dispositions on real portals (call outcomes are configured separately).

---

## 5. Next Step: Exporting the "Revenue Cockpit" AI/BI Dashboard

The dbt exposure `revenue_cockpit` (`dbt/models/marts/_hubspot__exposures.yml`) intentionally omits a `url` until a dashboard exists in your workspace. Never hand-write `.lvdash.json`:

1. Create the **Revenue Cockpit** AI/BI dashboard in the Databricks UI backed by `workspace.revenue_analytics.{fct_deals, fct_deal_stage_transitions, fct_pipeline_daily, fct_sales_activities, fct_funnel_monthly, fct_sales_performance_quarterly}`.
2. Export it cleanly into your bundle with `databricks bundle generate dashboard` (Databricks CLI >= 0.283.0 supports `dataset_catalog` and `dataset_schema`; use `--force` when overwriting remote edits).
3. Add the live dashboard URL to `dbt/models/marts/_hubspot__exposures.yml`.
