# Metric Catalog & Business Glossary (`revenue_analytics`)

This catalog defines every governed MetricFlow metric and mart-level KPI in `revenue-analytics-hubspot-dbt-databricks`. All demo records for **Quillfield Software** are synthetic and fictional. Calendar boundaries use **UTC**, and monetary measures include deals recorded in **USD**.

---

## 1. MetricFlow Semantic Layer Metrics (10 Metrics across 4 Semantic Models)

All semantic models follow the **dbt Core 1.12 semantic-layer spec** (`semantic_model: {enabled: true}` and simple metrics declared on each mart; ratio metrics declared at top-level `metrics:`; daily calendar backed by `metricflow_time_spine`).

| Metric name | Label | Type | Definition | Formula / Expression | Grain & Time Dimension | dbt Model / Metric | Caveats |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `bookings` | Bookings | `simple` (`sum`) | Total known USD booked on active deals currently classified as won, attributed to close date. | `sum(case when is_won then coalesce(amount_usd, 0) else 0 end)` | Deal (`deal_id`), `agg_time_dimension: reporting_date` (day) | `fct_deals` -> `bookings` | Excludes archived deals and non-USD currencies; booking credit follows the latest deal owner. When CRM `closedate` is null on a closed deal, `closed_at` and `reporting_date` fall back to the current closed stage's `entered_at` from `int_deal_stage_intervals`, then `updated_at`. |
| `won_deal_count` | Won deals | `simple` (`sum`) | Count of active deals currently in a won stage. | `sum(case when is_won then 1 else 0 end)` | Deal (`deal_id`), `reporting_date` (day) | `fct_deals` -> `won_deal_count` | Supporting numerator for `win_rate`. |
| `closed_deal_count` | Closed deals | `simple` (`sum`) | Count of active deals in any closed stage (won or lost). | `sum(case when is_won or is_lost then 1 else 0 end)` | Deal (`deal_id`), `reporting_date` (day) | `fct_deals` -> `closed_deal_count` | Excludes open, archived, and unclassified deals; supporting denominator for `win_rate`. |
| `win_rate` | Win rate | `ratio` | Share of closed active deals that were won, attributed to close date. | `won_deal_count / closed_deal_count` | Query-time ratio over `fct_deals` (`reporting_date`) | Top-level `win_rate` (`dbt/models/marts/revenue/_hubspot__models.yml`) | Open and archived deals are strictly excluded from the denominator. Closed deals missing CRM `closedate` (common for closed-lost deals in HubSpot) fall back to their current closed stage's `entered_at`, then `updated_at`, so they remain in their close period. Returns `NULL` when no deals closed in the period. |
| `avg_sales_cycle_days` | Average sales cycle days | `simple` (`average`) | Mean elapsed calendar days from deal creation to close among active won deals. | `avg(case when is_won then sales_cycle_days end)` | Deal (`deal_id`), `reporting_date` (day) | `fct_deals` -> `avg_sales_cycle_days` | Only won deals with known `created_at` and `closed_at` contribute; lost and open deals are excluded. |
| `pipeline_amount` | Open pipeline | `simple` (`sum`, semi-additive) | Known USD value of deals in an open stage immediately before the UTC opening of `snapshot_date`. | `sum(pipeline_usd)` with `non_additive_dimension: {name: snapshot_date, window_agg: max}` | UTC date x stage (`pipeline_day_key`), `snapshot_date` (day) | `fct_pipeline_daily` -> `pipeline_amount` | Semi-additive across time: querying a week/month/quarter selects the latest available `snapshot_date` in the period rather than summing days. |
| `weighted_pipeline` | Weighted pipeline | `simple` (`sum`, semi-additive) | Open USD pipeline multiplied by current HubSpot stage probability (`0.00` to `1.00`). | `sum(weighted_pipeline_usd)` with `non_additive_dimension: {name: snapshot_date, window_agg: max}` | UTC date x stage (`pipeline_day_key`), `snapshot_date` (day) | `fct_pipeline_daily` -> `weighted_pipeline` | Guaranteed `<= pipeline_amount` (enforced by singular test `pipeline_weights_within_amount`). Unknown amounts or probabilities contribute `0`. Uses current stage probability metadata. |
| `quota_bookings` | Bookings for owners with quota | `simple` (`sum`) | Quarterly won USD bookings restricted to owner-quarters that have an assigned quota. | `sum(case when quota_usd is not null then bookings_usd else 0 end)` | Owner x quarter (`owner_quarter_key`), `quarter_start` (quarter) | `fct_sales_performance_quarterly` -> `quota_bookings` | Keeps aggregate `quota_attainment` aligned with assigned quota holders so unquotad/unassigned bookings do not inflate team attainment. |
| `sales_quota` | Sales quota | `simple` (`sum`) | Assigned fictional quarterly sales target in USD. | `sum(quota_usd)` | Owner x quarter (`owner_quarter_key`), `quarter_start` (quarter) | `fct_sales_performance_quarterly` -> `sales_quota` | Sourced from `seed_quotas` (14 active synthetic reps across 8 quarters). |
| `quota_attainment` | Quota attainment | `ratio` | Assigned-owner bookings divided by assigned quota. | `quota_bookings / sales_quota` | Query-time ratio over `fct_sales_performance_quarterly` (`quarter_start`) | Top-level `quota_attainment` (`dbt/models/marts/revenue/_hubspot__models.yml`) | Returns `NULL` when `sales_quota` is `0` or unavailable. |

### Available Semantic Entities & Dimensions

| Semantic model | Primary / Foreign Entities | Categorical Dimensions | Time Dimension |
| --- | --- | --- | --- |
| `dim_owners` | `owner` (PK) | `team_id`, `team_name` | *(dimension model)* |
| `fct_deals` | `deal` (PK), `owner` (FK) | `pipeline_id`, `original_source`, `team_name` | `reporting_date` (`day`) |
| `fct_pipeline_daily` | `pipeline_day` (PK) | `pipeline_id`, `stage_id`, `forecast_category` | `snapshot_date` (`day`) |
| `fct_sales_performance_quarterly` | `owner_quarter` (PK), `owner` (FK) | *(joinable via `owner`, e.g. `owner__team_name`, `owner__team_id`)* | `quarter_start` (`quarter`) |

### Example MetricFlow Queries

Run from `dbt/` after a `--target ci` build (from PowerShell on Windows, or any shell on Linux/macOS):

```bash
DBT_PROFILES_DIR=. DBT_TARGET=ci mf validate-configs
DBT_PROFILES_DIR=. DBT_TARGET=ci mf query --metrics bookings,win_rate,quota_attainment --group-by metric_time__quarter
DBT_PROFILES_DIR=. DBT_TARGET=ci mf query --metrics bookings,win_rate,avg_sales_cycle_days --group-by deal__team_name
DBT_PROFILES_DIR=. DBT_TARGET=ci mf query --metrics quota_attainment --group-by owner__team_name
DBT_PROFILES_DIR=. DBT_TARGET=ci mf query --metrics pipeline_amount,weighted_pipeline --group-by pipeline_day__forecast_category
```

> **Note on ad-hoc `mf query` grouped by `metric_time`:** Only archived deals (and any deals lacking a mapped stage), which are neither won, lost, nor open, have `reporting_date = NULL` in `fct_deals`. When grouping by `metric_time__quarter`, MetricFlow emits one row with a `NULL` quarter showing `bookings = 0` and `win_rate = NULL` (because `closed_deal_count = 0`); filter `metric_time__quarter IS NOT NULL` in downstream dashboards.

---

## 2. Mart-Level KPIs & Analytical Measures

These metrics live directly as typed columns on the Gold marts for BI slicing and SQL analysis:

| KPI / Column | Definition | Formula | Grain | dbt Model | Caveats |
| --- | --- | --- | --- | --- | --- |
| `opening_pipeline_usd` | Total open USD pipeline held by an owner at the opening (`00:00:00 UTC`) of the calendar quarter. | `sum(pipeline_usd)` from `int_pipeline_opening` where `snapshot_date = date_trunc('quarter', snapshot_date)` | Owner x quarter | `fct_sales_performance_quarterly` | Uses the owner and amount active at the opening boundary (earliest observed values carried back when history precedes the first extraction). Reconciled against `fct_pipeline_daily` via singular test `reconcile_quarter_opening_pipeline`. |
| `pipeline_coverage` | Quarter-opening pipeline multiple against quarterly quota. | `opening_pipeline_usd / nullif(quota_usd, 0)` | Owner x quarter | `fct_sales_performance_quarterly` | `NULL` when quota is absent or zero. |
| `avg_deal_size_usd` | Average won USD deal value in the quarter. | `avg(case when is_won then amount_usd end)` | Owner x quarter | `fct_sales_performance_quarterly` | Only active won deals with a known USD `amount_usd` contribute. |
| `sales_velocity_usd_per_day` | Expected daily revenue generation rate for an owner-quarter. | `(opportunities * win_rate * avg_deal_size_usd) / nullif(avg_sales_cycle_days, 0)` | Owner x quarter | `fct_sales_performance_quarterly` | `opportunities` counts active deals closed in the quarter plus currently open deals created in the quarter (`reporting_date` in quarter). `NULL` if win rate, deal size, or average cycle is zero/unavailable. |
| `slipped_count` | Count of observed close-date push-outs while a deal stayed open. | Count of successive non-stale landed observations where `not archived`, both current and previous stages are open, and `cast(closedate as date) > cast(previous_closedate as date)` | Deal (`deal_id`) | `fct_deals` | Because HubSpot Free CRM has no property history for `closedate`, slips are observable only across landed batches (77 observed across 3 synthetic batches). `snap_deals` records prospective changes across dbt runs. |
| `days_in_stage` | Fractional UTC days a deal spent in a stage interval. | `elapsed_days(entered_at, exited_at)` | Stage entry (`transition_id`) | `fct_deal_stage_transitions` | `NULL` for current open intervals (`is_current = true`), which have no exit timestamp and do not assume an as-of clock. |
| `is_backward_move` | Whether a transition moved between two open stages in reverse display order. | `not curr.is_closed and not prev.is_closed and curr.stage_display_order < prev.stage_display_order` | Stage entry (`transition_id`) | `fct_deal_stage_transitions` | Evaluated using current pipeline stage display order. |
| `is_reopened` | Whether a transition moved from a closed stage back into an open stage. | `prev.is_closed and not curr.is_closed` | Stage entry (`transition_id`) | `fct_deal_stage_transitions` | Returning to an open stage creates a fresh stage interval and restores the deal to daily opening pipeline from that event forward. |
| Funnel cohort counts (`leads`, `mqls`, `sqls`, `opportunities`, `customers`) | Count of active canonical contacts created in `cohort_month` that reached each funnel stage or any later funnel stage. | Monotonic milestone timestamp `min(entered_at)` across all canonical aliases for stage `>= s` | Contact creation month (`cohort_month`) | `fct_funnel_monthly` | Enforced non-increasing (`leads >= mqls >= sqls >= opportunities >= customers`) by singular test `funnel_counts_are_non_increasing`. `subscriber` precedes `lead`; `other` and `evangelist` add no milestones. |
| Funnel conversion rates (`lead_to_mql_rate`, `mql_to_sql_rate`, `sql_to_opportunity_rate`, `opportunity_to_customer_rate`, `lead_to_customer_rate`) | Stage-to-stage and end-to-end cohort conversion ratios. | `next_stage_count / nullif(prev_stage_count, 0)` | Contact creation month (`cohort_month`) | `fct_funnel_monthly` | Recent cohorts have had less time to mature and naturally show lower late-stage conversion. |
| Funnel elapsed medians (`median_days_lead_to_mql`, `median_days_mql_to_sql`, `median_days_sql_to_opportunity`, `median_days_opportunity_to_customer`) | Median UTC elapsed days between consecutive funnel milestones for contacts reaching both stages. | `percentile_cont(0.5)` of `elapsed_days(stage_a_at, stage_b_at)` | Contact creation month (`cohort_month`) | `fct_funnel_monthly` | When a contact skips a stage (e.g., enters directly at `customer`), skipped milestones share that timestamp and contribute `0` days to the median. |
| Weekly sales activities (`calls`, `meetings`, `completed_calls`, `completed_meetings`, `call_seconds`) | Weekly rep outreach counts and known call talk time. | Counts of active records grouped by `owner_id` and UTC Monday `week_start`; `sum(hs_call_duration / 1000.0)` | Owner x UTC week (`owner_week_key`) | `fct_sales_activities` | Excludes archived calls/meetings; null call durations contribute `0` seconds. |

---

## 3. Cross-Cutting Attribution & History Rules

1. **Canonical contact deduplication (`int_contact_identities`):** Email addresses are trimmed and lower-cased; matching emails collapse onto the oldest active contact ID (with a stable ID tie-break). Blank emails retain their individual source IDs.
2. **Deal attribution (`int_deal_attribution`):** Company attribution prefers the HubSpot primary association (`type_id = 5`) and falls back deterministically among associated companies (~3% of synthetic deals intentionally have no company). Contact attribution prefers an explicitly labeled primary contact and otherwise selects the earliest-created active canonical contact; the deal's `original_source` comes from that contact.
3. **History retention limits:** HubSpot retains at most **20** revisions per deal property and **45** per contact property, and permanent GDPR purges are invisible to both active and archived endpoints.
4. **Stage interval & observation fallback (`int_deal_stage_intervals`, `int_deal_observations`):** If a deal's current stage lacks a matching history event, its record modification timestamp supplies an observed entry bound. Archive timestamps close the last open interval. Historical stage probabilities and pipeline membership use current stage metadata.

*(See also the concise narrative notes in [docs/metric_definitions.md](metric_definitions.md) and the Bronze contract in [docs/landing_contract.md](landing_contract.md).)*
