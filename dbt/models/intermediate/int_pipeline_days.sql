with bounds as (
    select
        min(cast(coalesce(created_at, createdate) as date)) as first_day,
        max(cast(_extracted_at as date)) as last_day
    from {{ ref('stg_hubspot__deal_versions') }}
)

select
    spine.date_day as snapshot_date,
    cast(spine.date_day as timestamp) as opening_at
from {{ ref('metricflow_time_spine') }} as spine
cross join bounds
where spine.date_day between bounds.first_day and bounds.last_day
