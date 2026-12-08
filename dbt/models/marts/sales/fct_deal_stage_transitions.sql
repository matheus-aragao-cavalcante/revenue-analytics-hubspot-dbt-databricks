select
    intervals.transition_id,
    intervals.deal_id,
    intervals.pipeline_id,
    intervals.stage_id,
    stages.pipeline_stage_key,
    intervals.previous_stage_id,
    intervals.source_type,
    intervals.entered_at,
    intervals.exited_at,
    intervals.days_in_stage,
    intervals.is_current,
    previous.is_closed and not stages.is_closed as is_reopened,
    not previous.is_closed and not stages.is_closed
        and stages.stage_display_order < previous.stage_display_order as is_backward_move
from {{ ref('int_deal_stage_intervals') }} as intervals
left join {{ ref('dim_pipeline_stages') }} as stages
    on intervals.pipeline_id = stages.pipeline_id and intervals.stage_id = stages.stage_id
left join {{ ref('dim_pipeline_stages') }} as previous
    on intervals.pipeline_id = previous.pipeline_id and intervals.previous_stage_id = previous.stage_id
