with current_intervals as (
    select
        deal_id,
        count(*) as current_count,
        max(stage_id) as stage_id
    from {{ ref('int_deal_stage_intervals') }}
    where is_current
    group by deal_id
)

select deals.deal_id, deals.dealstage, current_intervals.current_count
from {{ ref('stg_hubspot__deals') }} as deals
left join current_intervals on deals.deal_id = current_intervals.deal_id
where (deals.archived and current_intervals.current_count is not null)
   or (not deals.archived and deals.dealstage is not null
       and (coalesce(current_intervals.current_count, 0) <> 1 or current_intervals.stage_id <> deals.dealstage))
