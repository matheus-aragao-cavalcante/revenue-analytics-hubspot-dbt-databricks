select pipeline_day_key, pipeline_usd, weighted_pipeline_usd
from {{ ref('fct_pipeline_daily') }}
where weighted_pipeline_usd < 0 or pipeline_usd < 0 or weighted_pipeline_usd > pipeline_usd
