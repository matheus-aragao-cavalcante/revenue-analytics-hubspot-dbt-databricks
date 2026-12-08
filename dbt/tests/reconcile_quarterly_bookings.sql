with expected as (
    select
        cast({{ dbt.date_trunc('quarter', 'closed_at') }} as date) as quarter_start,
        sum(case when is_won then coalesce(amount_usd, 0) else 0 end) as bookings_usd,
        sum(case when is_won then 1 else 0 end) as wins,
        sum(case when is_lost then 1 else 0 end) as losses
    from {{ ref('fct_deals') }}
    where is_won or is_lost
    group by cast({{ dbt.date_trunc('quarter', 'closed_at') }} as date)
),

reported as (
    select quarter_start, sum(bookings_usd) as bookings_usd, sum(won_deals) as wins, sum(lost_deals) as losses
    from {{ ref('fct_sales_performance_quarterly') }}
    group by quarter_start
)

select coalesce(expected.quarter_start, reported.quarter_start) as quarter_start
from expected
full outer join reported on expected.quarter_start = reported.quarter_start
where coalesce(expected.bookings_usd, 0) <> coalesce(reported.bookings_usd, 0)
   or coalesce(expected.wins, 0) <> coalesce(reported.wins, 0)
   or coalesce(expected.losses, 0) <> coalesce(reported.losses, 0)
