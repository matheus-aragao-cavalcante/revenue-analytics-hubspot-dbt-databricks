select
    company_id,
    name as company_name,
    domain,
    industry,
    country,
    city,
    annualrevenue as annual_revenue,
    numberofemployees as employee_count,
    lifecyclestage as lifecycle_stage,
    hubspot_owner_id as owner_id,
    coalesce(created_at, createdate) as created_at,
    archived,
    archived_at
from {{ ref('stg_hubspot__companies') }}
