with typed as (
    select
        {{ clean_string('deal_id') }} as deal_id,
        {{ clean_string('company_id') }} as company_id,
        cast(type_id as int) as type_id,
        {{ clean_string('label') }} as label,
        {{ clean_string('category') }} as category,
        cast(is_primary as boolean) as is_primary,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'deal_company_associations') }}
),

latest_active_extract as (
    -- Invariant enforced by ingestion/extract.py: every deals batch is written atomically
    -- with its association reads, so a deal's latest active batch always carries its
    -- association read (even when zero associations were returned).
    select deal_id, _batch_id
    from {{ source('hubspot', 'deals') }}
    where not archived
    qualify row_number() over (
        partition by deal_id order by _extracted_at desc, _batch_id desc
    ) = 1
)

select typed.*
from typed
inner join latest_active_extract as latest
    on typed.deal_id = latest.deal_id and typed._batch_id = latest._batch_id
qualify row_number() over (
    partition by typed.deal_id, typed.company_id, typed.type_id
    order by typed._extracted_at desc
) = 1
