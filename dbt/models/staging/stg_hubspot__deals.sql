select *
from {{ ref('stg_hubspot__deal_versions') }}
qualify row_number() over (
    partition by deal_id
    order by updated_at desc nulls last, _extracted_at desc, archived desc, _batch_id desc
) = 1
