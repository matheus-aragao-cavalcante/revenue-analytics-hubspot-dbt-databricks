with ordered as (
    select
        *,
        max(coalesce(updated_at, _extracted_at)) over (
            partition by deal_id order by _extracted_at, _batch_id
            rows between unbounded preceding and 1 preceding
        ) as newest_prior_update
    from {{ ref('stg_hubspot__deal_versions') }}
),

accepted as (
    select *
    from ordered
    where newest_prior_update is null
       or coalesce(updated_at, _extracted_at) >= newest_prior_update
)

select
    deal_id,
    amount,
    deal_currency_code,
    hubspot_owner_id,
    pipeline,
    dealstage,
    closedate,
    archived,
    _extracted_at,
    lag(closedate) over (partition by deal_id order by _extracted_at, _batch_id) as previous_closedate,
    lag(dealstage) over (partition by deal_id order by _extracted_at, _batch_id) as previous_stage,
    lag(pipeline) over (partition by deal_id order by _extracted_at, _batch_id) as previous_pipeline,
    case when row_number() over (partition by deal_id order by _extracted_at, _batch_id) > 1
        then _extracted_at
    end as observed_from,
    lead(_extracted_at) over (partition by deal_id order by _extracted_at, _batch_id) as observed_until
from accepted
