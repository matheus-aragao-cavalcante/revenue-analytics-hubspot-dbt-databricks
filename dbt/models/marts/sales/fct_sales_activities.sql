with activities as (
    select
        hubspot_owner_id as owner_id,
        coalesce(hs_timestamp, created_at) as activity_at,
        'call' as activity_type,
        hs_call_status = 'COMPLETED' as is_completed,
        {{ safe_ratio('hs_call_duration', '1000') }} as call_seconds
    from {{ ref('stg_hubspot__calls') }}
    where not archived

    union all

    select
        hubspot_owner_id as owner_id,
        coalesce(hs_meeting_start_time, hs_timestamp, created_at) as activity_at,
        'meeting' as activity_type,
        hs_meeting_outcome = 'COMPLETED' as is_completed,
        cast(null as double) as call_seconds
    from {{ ref('stg_hubspot__meetings') }}
    where not archived
),

weekly as (
    select
        owner_id,
        cast({{ dbt.date_trunc('week', 'activity_at') }} as date) as week_start,
        activity_type,
        is_completed,
        call_seconds
    from activities
    where activity_at is not null
)

select
    {{ dbt_utils.generate_surrogate_key(['owner_id', 'week_start']) }} as owner_week_key,
    owner_id,
    week_start,
    sum(case when activity_type = 'call' then 1 else 0 end) as calls,
    sum(case when activity_type = 'meeting' then 1 else 0 end) as meetings,
    sum(case when activity_type = 'call' and is_completed then 1 else 0 end) as completed_calls,
    sum(case when activity_type = 'meeting' and is_completed then 1 else 0 end) as completed_meetings,
    coalesce(sum(call_seconds), 0.0) as call_seconds
from weekly
group by owner_id, week_start
