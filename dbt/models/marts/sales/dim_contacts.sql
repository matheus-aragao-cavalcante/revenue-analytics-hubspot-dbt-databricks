select
    contacts.contact_id,
    contacts.email,
    contacts.firstname as first_name,
    contacts.lastname as last_name,
    contacts.jobtitle as job_title,
    contacts.lifecyclestage as lifecycle_stage,
    contacts.hs_lead_status as lead_status,
    contacts.hs_analytics_source as original_source,
    contacts.hubspot_owner_id as owner_id,
    contacts.associatedcompanyid as company_id,
    coalesce(contacts.created_at, contacts.createdate) as created_at,
    contacts.archived
from {{ ref('stg_hubspot__contacts') }} as contacts
inner join {{ ref('int_contact_identities') }} as identities
    on contacts.contact_id = identities.contact_id and contacts.contact_id = identities.canonical_contact_id
