with typed as (
    select
        {{ clean_string('company_id') }} as company_id,
        {{ clean_string('name') }} as name,
        lower({{ clean_string('domain') }}) as domain,
        {{ clean_string('industry') }} as industry,
        {{ clean_string('country') }} as country,
        {{ clean_string('city') }} as city,
        {{ property_number('annualrevenue', 'decimal(18,2)') }} as annualrevenue,
        {{ property_number('numberofemployees', 'int') }} as numberofemployees,
        lower({{ clean_string('lifecyclestage') }}) as lifecyclestage,
        {{ clean_string('hubspot_owner_id') }} as hubspot_owner_id,
        {{ property_timestamp('createdate') }} as createdate,
        {{ property_timestamp('hs_lastmodifieddate') }} as hs_lastmodifieddate,
        cast(created_at as timestamp) as created_at,
        cast(updated_at as timestamp) as updated_at,
        cast(archived as boolean) as archived,
        cast(archived_at as timestamp) as archived_at,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'companies') }}
)

select *
from typed
qualify row_number() over (
    partition by company_id
    order by updated_at desc nulls last, _extracted_at desc, archived desc, _batch_id desc
) = 1
