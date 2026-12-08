with cohorts as (
    select
        cast({{ dbt.date_trunc('month', 'contacts.created_at') }} as date) as cohort_month,
        count(*) as contacts_created,
        count(milestones.lead_at) as leads,
        count(milestones.mql_at) as mqls,
        count(milestones.sql_at) as sqls,
        count(milestones.opportunity_at) as opportunities,
        count(milestones.customer_at) as customers,
        median({{ elapsed_days('milestones.lead_at', 'milestones.mql_at') }}) as median_days_lead_to_mql,
        median({{ elapsed_days('milestones.mql_at', 'milestones.sql_at') }}) as median_days_mql_to_sql,
        median({{ elapsed_days('milestones.sql_at', 'milestones.opportunity_at') }}) as median_days_sql_to_opportunity,
        median({{ elapsed_days('milestones.opportunity_at', 'milestones.customer_at') }}) as median_days_opportunity_to_customer
    from {{ ref('dim_contacts') }} as contacts
    inner join {{ ref('int_contact_funnel_milestones') }} as milestones on contacts.contact_id = milestones.contact_id
    where not contacts.archived and contacts.created_at is not null
    group by cast({{ dbt.date_trunc('month', 'contacts.created_at') }} as date)
)

select
    *,
    {{ safe_ratio('mqls', 'leads') }} as lead_to_mql_rate,
    {{ safe_ratio('sqls', 'mqls') }} as mql_to_sql_rate,
    {{ safe_ratio('opportunities', 'sqls') }} as sql_to_opportunity_rate,
    {{ safe_ratio('customers', 'opportunities') }} as opportunity_to_customer_rate,
    {{ safe_ratio('customers', 'leads') }} as lead_to_customer_rate
from cohorts
