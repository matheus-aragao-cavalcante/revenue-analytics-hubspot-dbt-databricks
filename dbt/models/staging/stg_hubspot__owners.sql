with typed as (
    select
        {{ clean_string('owner_id') }} as owner_id,
        lower({{ clean_string('email') }}) as email,
        {{ clean_string('first_name') }} as first_name,
        {{ clean_string('last_name') }} as last_name,
        cast(user_id as bigint) as user_id,
        {{ clean_string('team_id') }} as team_id,
        {{ clean_string('team_name') }} as team_name,
        cast(archived as boolean) as archived,
        cast(created_at as timestamp) as created_at,
        cast(updated_at as timestamp) as updated_at,
        cast(_extracted_at as timestamp) as _extracted_at,
        {{ clean_string('_batch_id') }} as _batch_id
    from {{ source('hubspot', 'owners') }}
)

select *
from typed
qualify row_number() over (
    partition by owner_id
    order by _extracted_at desc, _batch_id desc
) = 1
