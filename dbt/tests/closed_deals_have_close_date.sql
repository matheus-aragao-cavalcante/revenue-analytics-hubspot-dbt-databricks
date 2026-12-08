select deal_id
from {{ ref('fct_deals') }}
where (is_won or is_lost)
  and (closed_at is null or reporting_date is null)
