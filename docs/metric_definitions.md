# Revenue metric definitions

Quillfield Software and all demo records are fictional. Calendar boundaries use UTC
and monetary measures include deals recorded in USD.

| Metric | Definition |
| --- | --- |
| Bookings | Sum of the known USD amounts on active deals currently classified as won, attributed to the effective close date (CRM `closedate`, falling back to current closed stage entry time, then `updated_at`). |
| Win rate | Won deals divided by won plus lost deals, attributed to the effective close date (`coalesce(closedate, current stage entered_at, updated_at)` so closed-lost deals without a CRM `closedate` are included). Open and archived deals are outside the denominator. A period without a closed outcome has a null rate. |
| Average sales cycle | Mean elapsed days from creation to close among active won deals. |
| Open pipeline | Sum of known USD amounts on deals in an open stage just before the start of the UTC snapshot date. |
| Weighted pipeline | Open deal amount in USD multiplied by current stage probability. Unknown amounts or probabilities contribute zero to the weighted balance. The semantic metrics select the latest available snapshot in a period. |
| Quota attainment | Bookings divided by assigned fictional quota. Aggregate attainment uses bookings and quotas for the same set of assigned owners. |
| Opening pipeline coverage | USD pipeline at the start of the calendar quarter divided by assigned quota. |
| Sales velocity | Opportunities multiplied by win rate and average won USD deal size, divided by average won cycle days. Quarterly opportunities include deals closed in the quarter and currently open deals created in the quarter. |
| Close-date slips | Count of observed close dates moving to a later UTC date across successive landed records while both stages are open. |

Quarterly booking credit uses the current deal owner. Pipeline coverage uses the
owner from the deal observation available at the opening boundary. Average deal
size and cycle use only won deals with a known value for the corresponding
measure. Coverage, attainment, and velocity are null when their denominator is
zero or unavailable.

The quota seed assigns targets to all 14 active synthetic reps. Quotas rise
across the demo timeline and vary by team and owner.

## History and attribution

Stage intervals use recorded event timestamps. Returning to a stage creates a
new interval, and reopening a deal restores it to the pipeline from that event.
An archive timestamp ends the last known interval. When the current stage lacks
a matching history event, the record modification time supplies an observed
entry bound. Stage history availability follows the source revision caps, and a
CRM purge may be invisible to the extractor.

Historical stage probabilities and pipeline membership use the available stage
metadata and current pipeline assignment. The first observed owner and amount
are carried back to earlier known stage history. Later owner and amount edits
take effect from their extraction timestamp. The snapshot captures prospective
dbt observations, while the landed batches can reveal additional edits between
dbt runs.

Contact cohorts use the creation month of the canonical contact. Case and
surrounding spaces are normalized in email addresses. Matching emails share one
identity. The oldest active contact wins with a stable ID tie break, and blank
emails retain separate IDs. Each milestone uses the earliest recorded event
across the contact's aliases at that stage or later. The funnel runs from lead
through MQL, SQL, and opportunity to customer. Subscriber precedes lead. Other
and evangelist are outside the funnel and contribute no milestones.

A contact whose first event is customer reaches all five milestones at that
event's timestamp. A contact that moves directly from lead to SQL reaches MQL
and SQL at the SQL timestamp. Later regressions leave the earliest milestones
in place. Equal milestone timestamps contribute zero days to the elapsed-time
median. Recent cohorts have had less time to mature.

Deal attribution prefers a primary company association. Contact attribution
prefers an explicitly labeled primary contact and otherwise uses the earliest
created active canonical contact among the associations. A deal can lack either
association. The original source comes from the selected contact.
