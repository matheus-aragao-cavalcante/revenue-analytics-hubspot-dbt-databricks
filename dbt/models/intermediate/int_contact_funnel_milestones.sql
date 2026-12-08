-- Each event qualifies for its own stage and every earlier funnel stage.
with ranked_events as (
    select
        identities.canonical_contact_id as contact_id,
        history.entered_at,
        case history.lifecyclestage
            when 'lead' then 1
            when 'marketingqualifiedlead' then 2
            when 'salesqualifiedlead' then 3
            when 'opportunity' then 4
            when 'customer' then 5
        end as funnel_rank
    from {{ ref('stg_hubspot__contact_lifecycle_history') }} as history
    inner join {{ ref('int_contact_identities') }} as identities on history.contact_id = identities.contact_id
),

milestones as (
    select
        contact_id,
        min(case when funnel_rank >= 1 then entered_at end) as lead_at,
        min(case when funnel_rank >= 2 then entered_at end) as mql_at,
        min(case when funnel_rank >= 3 then entered_at end) as sql_at,
        min(case when funnel_rank >= 4 then entered_at end) as opportunity_at,
        min(case when funnel_rank = 5 then entered_at end) as customer_at
    from ranked_events
    group by contact_id
),

contacts as (
    select canonical_contact_id as contact_id
    from {{ ref('int_contact_identities') }}
    group by canonical_contact_id
)

select
    contacts.contact_id,
    milestones.lead_at,
    milestones.mql_at,
    milestones.sql_at,
    milestones.opportunity_at,
    milestones.customer_at
from contacts
left join milestones on contacts.contact_id = milestones.contact_id
