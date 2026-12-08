with typed as (
    select
        {{ clean_string('contact_id') }} as contact_id,
        lower({{ clean_string('email') }}) as email,
        {{ clean_string('firstname') }} as firstname,
        {{ clean_string('lastname') }} as lastname,
        {{ clean_string('jobtitle') }} as jobtitle,
        lower({{ clean_string('lifecyclestage') }}) as lifecyclestage,
        upper({{ clean_string('hs_lead_status') }}) as hs_lead_status,
        upper({{ clean_string('hs_analytics_source') }}) as hs_analytics_source,
        {{ clean_string('hubspot_owner_id') }} as hubspot_owner_id,
        {{ clean_string('associatedcompanyid') }} as associatedcompanyid,
        {{ property_timestamp('createdate') }} as createdate,
        {{ property_timestamp('lastmodifieddate') }} as lastmodifieddate,
        cast(created_at as timestamp) as created_at,
        cast(updated_at as timestamp) as updated_at,
        cast(archived as boolean) as archived,
        cast(archived_at as timestamp) as archived_at,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'contacts') }}
)

select *
from typed
qualify row_number() over (
    partition by contact_id
    order by updated_at desc nulls last, _extracted_at desc, archived desc, _batch_id desc
) = 1
