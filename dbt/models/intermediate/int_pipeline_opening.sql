-- Each observation is the state just before UTC midnight. Stage history uses
-- event time. Amount and owner use observations available at the boundary.
select
    days.snapshot_date,
    stages.pipeline_stage_key,
    observations.hubspot_owner_id as owner_id,
    count(*) as open_deals,
    sum(case when observations.deal_currency_code = 'USD' then coalesce(observations.amount, 0) else 0 end)
        as pipeline_usd,
    sum(case when observations.deal_currency_code = 'USD'
        then coalesce(observations.amount, 0) * coalesce(stages.probability, 0)
        else 0
    end) as weighted_pipeline_usd
from {{ ref('int_pipeline_days') }} as days
inner join {{ ref('int_deal_stage_intervals') }} as intervals
    on intervals.entered_at < days.opening_at
    and (intervals.exited_at >= days.opening_at or intervals.exited_at is null)
inner join {{ ref('dim_pipeline_stages') }} as stages
    on intervals.pipeline_id = stages.pipeline_id and intervals.stage_id = stages.stage_id
inner join {{ ref('int_deal_observations') }} as observations
    on intervals.deal_id = observations.deal_id
    and (observations.observed_from < days.opening_at or observations.observed_from is null)
    and (observations.observed_until >= days.opening_at or observations.observed_until is null)
where not stages.is_closed and not observations.archived
group by days.snapshot_date, stages.pipeline_stage_key, observations.hubspot_owner_id
