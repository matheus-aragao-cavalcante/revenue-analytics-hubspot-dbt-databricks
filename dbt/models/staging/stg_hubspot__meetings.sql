with typed as (
    select
        {{ clean_string('meeting_id') }} as meeting_id,
        {{ property_timestamp('hs_timestamp') }} as hs_timestamp,
        {{ clean_string('hs_meeting_title') }} as hs_meeting_title,
        upper({{ clean_string('hs_meeting_outcome') }}) as hs_meeting_outcome,
        {{ property_timestamp('hs_meeting_start_time') }} as hs_meeting_start_time,
        {{ property_timestamp('hs_meeting_end_time') }} as hs_meeting_end_time,
        {{ clean_string('hubspot_owner_id') }} as hubspot_owner_id,
        {{ property_timestamp('hs_lastmodifieddate') }} as hs_lastmodifieddate,
        cast(created_at as timestamp) as created_at,
        cast(updated_at as timestamp) as updated_at,
        cast(archived as boolean) as archived,
        cast(archived_at as timestamp) as archived_at,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'meetings') }}
)

select *
from typed
qualify row_number() over (
    partition by meeting_id
    order by updated_at desc nulls last, _extracted_at desc, archived desc, _batch_id desc
) = 1
