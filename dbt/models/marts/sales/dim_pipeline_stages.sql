select
    {{ dbt_utils.generate_surrogate_key(['stages.pipeline_id', 'stages.stage_id']) }} as pipeline_stage_key,
    stages.pipeline_id,
    stages.pipeline_label,
    stages.pipeline_display_order,
    stages.stage_id,
    stages.stage_label,
    stages.stage_display_order,
    stages.probability,
    stages.is_closed,
    stages.is_won,
    stages.pipeline_archived,
    stages.stage_archived,
    mapping.funnel_step,
    mapping.forecast_category
from {{ ref('stg_hubspot__pipeline_stages') }} as stages
left join {{ ref('seed_stage_mapping') }} as mapping
    on stages.pipeline_id = mapping.pipeline_id and stages.stage_id = mapping.stage_id
