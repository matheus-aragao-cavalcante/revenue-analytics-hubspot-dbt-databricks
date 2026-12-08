{{ config(
    materialized='incremental',
    incremental_strategy='merge' if target.type == 'databricks' else 'delete+insert',
    unique_key='deal_id',
    on_schema_change='append_new_columns'
) }}

with slips as (
    select observations.deal_id, count(*) as slipped_count
    from {{ ref('int_deal_observations') }} as observations
    inner join {{ ref('dim_pipeline_stages') }} as stage
        on observations.pipeline = stage.pipeline_id and observations.dealstage = stage.stage_id
    inner join {{ ref('dim_pipeline_stages') }} as previous
        on observations.previous_pipeline = previous.pipeline_id and observations.previous_stage = previous.stage_id
    where not observations.archived
      and not stage.is_closed
      and not previous.is_closed
      and cast(observations.closedate as date) > cast(observations.previous_closedate as date)
    group by observations.deal_id
),

current_stage as (
    -- At most one current interval per deal (enforced by singular test).
    select
        deal_id,
        entered_at as current_stage_entered_at
    from {{ ref('int_deal_stage_intervals') }}
    where is_current
),

classified as (
    select
        deals.*,
        stages.pipeline_stage_key,
        owners.team_name,
        attribution.company_id,
        attribution.contact_id,
        attribution.original_source,
        coalesce(slips.slipped_count, 0) as slipped_count,
        not deals.archived and coalesce(stages.is_won, false) as is_won,
        not deals.archived and coalesce(stages.is_closed and not stages.is_won, false) as is_lost,
        not deals.archived and coalesce(not stages.is_closed, false) as is_open,
        -- HubSpot does not require closedate on closed-lost deals; fall back to the
        -- current closed stage's entry timestamp, then updated_at, so closed deals
        -- remain attributed to a reporting period.
        coalesce(deals.closedate, current_stage.current_stage_entered_at, deals.updated_at) as effective_closed_at
    from {{ ref('stg_hubspot__deals') }} as deals
    left join {{ ref('dim_pipeline_stages') }} as stages
        on deals.pipeline = stages.pipeline_id and deals.dealstage = stages.stage_id
    left join {{ ref('dim_owners') }} as owners on deals.hubspot_owner_id = owners.owner_id
    left join {{ ref('int_deal_attribution') }} as attribution on deals.deal_id = attribution.deal_id
    left join current_stage on deals.deal_id = current_stage.deal_id
    left join slips on deals.deal_id = slips.deal_id
),

typed as (
    select
        cast(deal_id as {{ dbt.type_string() }}) as deal_id,
        cast(dealname as {{ dbt.type_string() }}) as deal_name,
        cast(pipeline as {{ dbt.type_string() }}) as pipeline_id,
        cast(dealstage as {{ dbt.type_string() }}) as stage_id,
        cast(pipeline_stage_key as {{ dbt.type_string() }}) as pipeline_stage_key,
        cast(dealtype as {{ dbt.type_string() }}) as deal_type,
        cast(deal_currency_code as {{ dbt.type_string() }}) as currency_code,
        cast(case when deal_currency_code = 'USD' then amount end as decimal(18,2)) as amount_usd,
        cast(company_id as {{ dbt.type_string() }}) as company_id,
        cast(contact_id as {{ dbt.type_string() }}) as contact_id,
        cast(original_source as {{ dbt.type_string() }}) as original_source,
        cast(hubspot_owner_id as {{ dbt.type_string() }}) as owner_id,
        cast(team_name as {{ dbt.type_string() }}) as team_name,
        cast(coalesce(created_at, createdate) as timestamp) as created_at,
        cast(case when is_won or is_lost then effective_closed_at end as timestamp) as closed_at,
        cast(case when is_open then closedate end as timestamp) as expected_close_at,
        cast(
            case
                when is_won or is_lost then effective_closed_at
                when is_open then coalesce(created_at, createdate)
            end as date
        ) as reporting_date,
        cast(is_won as boolean) as is_won,
        cast(is_lost as boolean) as is_lost,
        cast(is_open as boolean) as is_open,
        cast(archived as boolean) as archived,
        cast(archived_at as timestamp) as archived_at,
        cast(case when is_won or is_lost
            then {{ elapsed_days('coalesce(created_at, createdate)', 'effective_closed_at') }}
        end as double) as sales_cycle_days,
        cast(slipped_count as bigint) as slipped_count
    from classified
),

fingerprinted as (
    select
        typed.*,
        cast({{ dbt_utils.generate_surrogate_key([
            'deal_id', 'deal_name', 'pipeline_id', 'stage_id', 'pipeline_stage_key', 'deal_type',
            'currency_code', 'amount_usd', 'company_id', 'contact_id', 'original_source', 'owner_id',
            'team_name', 'created_at', 'closed_at', 'expected_close_at', 'reporting_date',
            'is_won', 'is_lost', 'is_open', 'archived', 'archived_at', 'sales_cycle_days', 'slipped_count'
        ]) }} as {{ dbt.type_string() }}) as row_fingerprint
    from typed
)

select *
from fingerprinted as incoming
{% if is_incremental() %}
-- Recompute upstream state so metadata and association changes can invalidate a row.
where not exists (
    select 1
    from {{ this }} as existing
    where existing.deal_id = incoming.deal_id and existing.row_fingerprint = incoming.row_fingerprint
)
{% endif %}
