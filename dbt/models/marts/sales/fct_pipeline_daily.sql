with stage_totals as (
    select
        snapshot_date,
        pipeline_stage_key,
        sum(open_deals) as open_deals,
        sum(pipeline_usd) as pipeline_usd,
        sum(weighted_pipeline_usd) as weighted_pipeline_usd
    from {{ ref('int_pipeline_opening') }}
    group by snapshot_date, pipeline_stage_key
)

select
    {{ dbt_utils.generate_surrogate_key(['days.snapshot_date', 'stages.pipeline_stage_key']) }} as pipeline_day_key,
    days.snapshot_date,
    stages.pipeline_stage_key,
    stages.pipeline_id,
    stages.pipeline_label,
    stages.stage_id,
    stages.stage_label,
    stages.forecast_category,
    cast(coalesce(stage_totals.open_deals, 0) as bigint) as open_deals,
    cast(coalesce(stage_totals.pipeline_usd, 0) as decimal(18,2)) as pipeline_usd,
    cast(coalesce(stage_totals.weighted_pipeline_usd, 0) as decimal(18,2)) as weighted_pipeline_usd
from {{ ref('int_pipeline_days') }} as days
cross join {{ ref('dim_pipeline_stages') }} as stages
left join stage_totals
    on days.snapshot_date = stage_totals.snapshot_date
    and stages.pipeline_stage_key = stage_totals.pipeline_stage_key
where not stages.is_closed
