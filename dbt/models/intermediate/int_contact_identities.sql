select
    contact_id,
    first_value(contact_id) over (
        partition by email, case when email is null then contact_id end
        order by archived, coalesce(created_at, createdate) asc nulls last, contact_id
    ) as canonical_contact_id
from {{ ref('stg_hubspot__contacts') }}
