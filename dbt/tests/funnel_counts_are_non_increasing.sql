select *
from {{ ref('fct_funnel_monthly') }}
where contacts_created < leads or leads < mqls or mqls < sqls or sqls < opportunities or opportunities < customers
