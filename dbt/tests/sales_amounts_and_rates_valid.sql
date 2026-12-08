select deal_id as invalid_key, 'deal' as model_name
from {{ ref('fct_deals') }}
where amount_usd < 0 or sales_cycle_days < 0
    or (not archived and not (is_won or is_lost or is_open))

union all

select owner_quarter_key as invalid_key, 'owner_quarter' as model_name
from {{ ref('fct_sales_performance_quarterly') }}
where bookings_usd < 0 or quota_usd <= 0 or opening_pipeline_usd < 0
    or win_rate < 0 or win_rate > 1 or sales_velocity_usd_per_day < 0

union all

select pipeline_stage_key as invalid_key, 'stage' as model_name
from {{ ref('dim_pipeline_stages') }}
where probability < 0 or probability > 1
