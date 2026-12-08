with daily as (
    select snapshot_date, sum(pipeline_usd) as pipeline_usd
    from {{ ref('fct_pipeline_daily') }}
    where snapshot_date = cast({{ dbt.date_trunc('quarter', 'snapshot_date') }} as date)
    group by snapshot_date
),

quarterly as (
    select quarter_start, sum(opening_pipeline_usd) as pipeline_usd
    from {{ ref('fct_sales_performance_quarterly') }}
    group by quarter_start
)

select coalesce(daily.snapshot_date, quarterly.quarter_start) as quarter_start
from daily
full outer join quarterly on daily.snapshot_date = quarterly.quarter_start
where coalesce(daily.pipeline_usd, 0) <> coalesce(quarterly.pipeline_usd, 0)
