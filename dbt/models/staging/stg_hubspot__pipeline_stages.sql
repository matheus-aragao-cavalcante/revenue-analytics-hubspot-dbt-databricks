with typed as (
    select
        {{ clean_string('pipeline_id') }} as pipeline_id,
        {{ clean_string('pipeline_label') }} as pipeline_label,
        cast(pipeline_display_order as int) as pipeline_display_order,
        cast(pipeline_archived as boolean) as pipeline_archived,
        {{ clean_string('stage_id') }} as stage_id,
        {{ clean_string('stage_label') }} as stage_label,
        cast(stage_display_order as int) as stage_display_order,
        cast(probability as decimal(18,2)) as probability,
        cast(is_closed as boolean) as is_closed,
        cast(is_won as boolean) as is_won,
        cast(stage_archived as boolean) as stage_archived,
        cast(created_at as timestamp) as created_at,
        cast(updated_at as timestamp) as updated_at,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'pipeline_stages') }}
)

select *
from typed
qualify row_number() over (
    partition by pipeline_id, stage_id
    order by _extracted_at desc, _batch_id desc
) = 1
