with typed as (
    select
        {{ clean_string('deal_id') }} as deal_id,
        {{ clean_string('dealname') }} as dealname,
        {{ clean_string('pipeline') }} as pipeline,
        {{ clean_string('dealstage') }} as dealstage,
        {{ clean_string('dealtype') }} as dealtype,
        {{ property_number('amount', 'decimal(18,2)') }} as amount,
        upper({{ clean_string('deal_currency_code') }}) as deal_currency_code,
        {{ property_timestamp('closedate') }} as closedate,
        {{ property_timestamp('createdate') }} as createdate,
        {{ property_timestamp('hs_lastmodifieddate') }} as hs_lastmodifieddate,
        {{ clean_string('hubspot_owner_id') }} as hubspot_owner_id,
        {{ clean_string('hs_closed_lost_reason') }} as hs_closed_lost_reason,
        cast(created_at as timestamp) as created_at,
        cast(updated_at as timestamp) as updated_at,
        cast(archived as boolean) as archived,
        cast(archived_at as timestamp) as archived_at,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'deals') }}
)

select *
from typed
qualify row_number() over (
    partition by deal_id, _batch_id
    order by updated_at desc nulls last, _extracted_at desc, archived desc, _batch_id desc
) = 1
