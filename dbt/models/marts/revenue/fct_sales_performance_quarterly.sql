with deal_quarters as (
    select
        owner_id,
        cast({{ dbt.date_trunc('quarter', 'reporting_date') }} as date) as quarter_start,
        is_won,
        is_lost,
        amount_usd,
        sales_cycle_days
    from {{ ref('fct_deals') }}
    where reporting_date is not null and (is_won or is_lost or is_open)
),

outcomes as (
    select
        owner_id,
        quarter_start,
        count(*) as opportunities,
        sum(case when is_won then 1 else 0 end) as won_deals,
        sum(case when is_lost then 1 else 0 end) as lost_deals,
        sum(case when is_won then coalesce(amount_usd, 0) else 0 end) as bookings_usd,
        avg(case when is_won then amount_usd end) as avg_deal_size_usd,
        avg(case when is_won then sales_cycle_days end) as avg_sales_cycle_days
    from deal_quarters
    group by owner_id, quarter_start
),

opening as (
    select
        owner_id,
        snapshot_date as quarter_start,
        sum(pipeline_usd) as opening_pipeline_usd
    from {{ ref('int_pipeline_opening') }}
    where snapshot_date = cast({{ dbt.date_trunc('quarter', 'snapshot_date') }} as date)
    group by owner_id, snapshot_date
),

quotas as (
    select owner_id, quarter_start, quota_usd
    from {{ ref('seed_quotas') }}
),

owner_quarters as (
    select owner_id, quarter_start from outcomes
    union
    select owner_id, quarter_start from opening
    union
    select owner_id, quarter_start from quotas
),

joined as (
    select
        quarters.owner_id,
        quarters.quarter_start,
        coalesce(outcomes.opportunities, 0) as opportunities,
        coalesce(outcomes.won_deals, 0) as won_deals,
        coalesce(outcomes.lost_deals, 0) as lost_deals,
        coalesce(outcomes.bookings_usd, 0) as bookings_usd,
        quotas.quota_usd,
        outcomes.avg_deal_size_usd,
        outcomes.avg_sales_cycle_days,
        coalesce(opening.opening_pipeline_usd, 0) as opening_pipeline_usd
    from owner_quarters as quarters
    left join outcomes on quarters.quarter_start = outcomes.quarter_start
        and (quarters.owner_id = outcomes.owner_id or (quarters.owner_id is null and outcomes.owner_id is null))
    left join opening on quarters.quarter_start = opening.quarter_start
        and (quarters.owner_id = opening.owner_id or (quarters.owner_id is null and opening.owner_id is null))
    left join quotas on quarters.quarter_start = quotas.quarter_start and quarters.owner_id = quotas.owner_id
),

ratios as (
    select
        *,
        {{ safe_ratio('won_deals', 'won_deals + lost_deals') }} as win_rate,
        {{ safe_ratio('bookings_usd', 'quota_usd') }} as quota_attainment,
        {{ safe_ratio('opening_pipeline_usd', 'quota_usd') }} as pipeline_coverage
    from joined
)

select
    cast({{ dbt_utils.generate_surrogate_key(['owner_id', 'quarter_start']) }} as {{ dbt.type_string() }})
        as owner_quarter_key,
    cast(owner_id as {{ dbt.type_string() }}) as owner_id,
    cast(quarter_start as date) as quarter_start,
    cast(opportunities as bigint) as opportunities,
    cast(won_deals as bigint) as won_deals,
    cast(lost_deals as bigint) as lost_deals,
    cast(bookings_usd as decimal(18,2)) as bookings_usd,
    cast(quota_usd as decimal(18,2)) as quota_usd,
    cast(quota_attainment as double) as quota_attainment,
    cast(win_rate as double) as win_rate,
    cast(avg_deal_size_usd as double) as avg_deal_size_usd,
    cast(avg_sales_cycle_days as double) as avg_sales_cycle_days,
    cast(opening_pipeline_usd as decimal(18,2)) as opening_pipeline_usd,
    cast(pipeline_coverage as double) as pipeline_coverage,
    cast({{ safe_ratio('opportunities * win_rate * avg_deal_size_usd', 'avg_sales_cycle_days') }} as double)
        as sales_velocity_usd_per_day
from ratios
