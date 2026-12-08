select
    owner_id,
    email,
    first_name,
    last_name,
    user_id,
    team_id,
    team_name,
    archived,
    created_at,
    updated_at
from {{ ref('stg_hubspot__owners') }}
