with typed as (
    select
        {{ clean_string('deal_id') }} as deal_id,
        {{ clean_string('stage') }} as stage,
        cast(entered_at as timestamp) as entered_at,
        {{ clean_string('source_type') }} as source_type,
        {{ clean_string('source_id') }} as source_id,
        cast(updated_by_user_id as bigint) as updated_by_user_id,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'deal_stage_history') }}
)

select *
from typed
qualify row_number() over (
    partition by deal_id, entered_at, stage
    order by _extracted_at desc, _batch_id desc
) = 1
