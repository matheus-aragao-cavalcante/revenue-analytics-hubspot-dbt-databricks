with typed as (
    select
        {{ clean_string('call_id') }} as call_id,
        {{ property_timestamp('hs_timestamp') }} as hs_timestamp,
        {{ clean_string('hs_call_title') }} as hs_call_title,
        upper({{ clean_string('hs_call_direction') }}) as hs_call_direction,
        {{ clean_string('hs_call_disposition') }} as hs_call_disposition,
        {{ property_number('hs_call_duration', 'bigint') }} as hs_call_duration,
        upper({{ clean_string('hs_call_status') }}) as hs_call_status,
        {{ clean_string('hubspot_owner_id') }} as hubspot_owner_id,
        {{ property_timestamp('hs_lastmodifieddate') }} as hs_lastmodifieddate,
        cast(created_at as timestamp) as created_at,
        cast(updated_at as timestamp) as updated_at,
        cast(archived as boolean) as archived,
        cast(archived_at as timestamp) as archived_at,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'calls') }}
)

select *
from typed
qualify row_number() over (
    partition by call_id
    order by updated_at desc nulls last, _extracted_at desc, archived desc, _batch_id desc
) = 1
