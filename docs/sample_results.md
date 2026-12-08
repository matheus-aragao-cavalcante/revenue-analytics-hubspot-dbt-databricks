# Sample revenue analytics results

All data and results are synthetic and fictional. Amounts are in USD. The latest
pipeline snapshot represents the start of 2026-12-06 UTC. The quarter
starting 2026-10-01 is reported through the latest landed data.

| Metric | Scope | Value |
| --- | --- | --- |
| Bookings | All active won deals | $13,371,450 |
| Win rate | All active closed deals | 33.1% |
| Average sales cycle, days | All active won deals | 50.4 |
| Open deals | Latest CRM records | 1,122 |
| Observed close-date slips | Active deals across landed batches | 77 |
| Open pipeline | UTC opening on 2026-12-06 | $22,479,971 |
| Weighted pipeline | UTC opening on 2026-12-06 | $8,475,293 |
| Quota attainment | Quarter starting 2026-10-01, owners with quotas | 97.0% |
| Opening pipeline coverage | Quarter starting 2026-10-01, owners with quotas | 2.09× |

## Recent contact cohorts

| Created month | Leads | MQLs | SQLs | Opportunities | Customers | Lead → customer |
| --- | --- | --- | --- | --- | --- | --- |
| 2026-11-01 | 1,580 | 1,051 | 600 | 355 | 128 | 8.1% |
| 2026-10-01 | 1,206 | 794 | 483 | 282 | 139 | 11.5% |
| 2026-09-01 | 816 | 529 | 289 | 157 | 66 | 8.1% |

## Owners with the highest bookings in the latest quarter

| Owner ID | Team | Bookings | Quota | Win rate | Sales velocity per day |
| --- | --- | --- | --- | --- | --- |
| 114 | Expansion | $752,535 | $545,000 | 84.4% | $45,233 |
| 113 | Expansion | $541,020 | $491,000 | 68.3% | $35,656 |
| 111 | Mid-Market | $393,582 | $360,000 | 36.7% | $15,692 |

Regenerate from the built DuckDB warehouse with `python scripts/kpi_snapshot.py`.
