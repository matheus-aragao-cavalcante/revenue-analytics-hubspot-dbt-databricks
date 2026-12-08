with typed as (
    select
        {{ clean_string('object_type') }} as object_type,
        {{ clean_string('property_name') }} as property_name,
        {{ clean_string('property_label') }} as property_label,
        {{ clean_string('property_type') }} as property_type,
        {{ clean_string('field_type') }} as field_type,
        {{ clean_string('group_name') }} as group_name,
        cast(trim(option_value) as {{ dbt.type_string() }}) as option_value,
        {{ clean_string('option_label') }} as option_label,
        cast(option_display_order as int) as option_display_order,
        cast(option_hidden as boolean) as option_hidden,
        cast(archived as boolean) as archived,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'property_definitions') }}
),

latest as (
    select *
    from typed
    qualify dense_rank() over (
        partition by object_type order by _extracted_at desc, _batch_id desc
    ) = 1
)

select *
from latest
qualify row_number() over (
    partition by object_type, property_name, option_value
    order by _extracted_at desc, _batch_id desc
) = 1
