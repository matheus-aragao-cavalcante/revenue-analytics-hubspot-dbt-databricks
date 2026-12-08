with companies as (
    select deal_id, company_id
    from {{ ref('stg_hubspot__deal_companies') }}
    qualify row_number() over (
        partition by deal_id order by is_primary desc, company_id, type_id
    ) = 1
),

contacts as (
    select
        associations.deal_id,
        contacts.contact_id,
        contacts.hs_analytics_source as original_source
    from {{ ref('stg_hubspot__deal_contacts') }} as associations
    inner join {{ ref('int_contact_identities') }} as identities on associations.contact_id = identities.contact_id
    inner join {{ ref('stg_hubspot__contacts') }} as contacts on identities.canonical_contact_id = contacts.contact_id
    where not contacts.archived
    qualify row_number() over (
        partition by associations.deal_id
        order by case when lower(associations.label) = 'primary' then 0 else 1 end,
            coalesce(contacts.created_at, contacts.createdate) asc nulls last, contacts.contact_id, associations.type_id
    ) = 1
)

select
    deals.deal_id,
    companies.company_id,
    contacts.contact_id,
    contacts.original_source
from {{ ref('stg_hubspot__deals') }} as deals
left join companies on deals.deal_id = companies.deal_id
left join contacts on deals.deal_id = contacts.deal_id
