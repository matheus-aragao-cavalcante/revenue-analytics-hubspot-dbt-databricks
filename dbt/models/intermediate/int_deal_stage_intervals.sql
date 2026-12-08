with deals as (
    select
        deal_id,
        pipeline as pipeline_id,
        dealstage,
        coalesce(created_at, createdate) as created_at,
        updated_at,
        archived,
        archived_at,
        _extracted_at
    from {{ ref('stg_hubspot__deals') }}
),

history as (
    select
        history.deal_id,
        deals.pipeline_id,
        history.stage as stage_id,
        history.entered_at,
        history.source_type
    from {{ ref('stg_hubspot__deal_stage_history') }} as history
    inner join deals on history.deal_id = deals.deal_id
    where deals.archived_at is null or history.entered_at < deals.archived_at
    qualify row_number() over (
        partition by history.deal_id, history.entered_at
        order by case when history.stage = deals.dealstage then 0 else 1 end,
            history._extracted_at desc, history.stage
    ) = 1
),

latest_history as (
    select deal_id, stage_id, entered_at
    from history
    qualify row_number() over (partition by deal_id order by entered_at desc) = 1
),

events as (
    select deal_id, pipeline_id, stage_id, entered_at, source_type
    from history

    union all

    -- A conflicting current record, or a deal without history, gives a lower bound
    -- for when the current stage became known.
    select
        deals.deal_id,
        deals.pipeline_id,
        deals.dealstage as stage_id,
        greatest(
            coalesce(deals.updated_at, deals._extracted_at),
            latest_history.entered_at,
            deals.created_at
        ) as entered_at,
        cast('RECORD_FALLBACK' as {{ dbt.type_string() }}) as source_type
    from deals
    left join latest_history on deals.deal_id = latest_history.deal_id
    where not deals.archived
      and deals.dealstage is not null
      and (latest_history.stage_id is null or latest_history.stage_id <> deals.dealstage)
),

ordered as (
    select
        *,
        lag(stage_id) over (
            partition by deal_id order by entered_at, case when source_type = 'RECORD_FALLBACK' then 1 else 0 end
        ) as previous_stage_id
    from events
),

changes as (
    select *
    from ordered
    where previous_stage_id is null or stage_id <> previous_stage_id
),

intervals as (
    select
        changes.deal_id,
        changes.pipeline_id,
        changes.stage_id,
        changes.previous_stage_id,
        changes.source_type,
        changes.entered_at,
        coalesce(
            lead(changes.entered_at) over (
                partition by changes.deal_id
                order by changes.entered_at, case when changes.source_type = 'RECORD_FALLBACK' then 1 else 0 end
            ),
            case when deals.archived then coalesce(deals.archived_at, deals.updated_at, deals._extracted_at) end
        ) as exited_at
    from changes
    inner join deals on changes.deal_id = deals.deal_id
)

select
    {{ dbt_utils.generate_surrogate_key(['deal_id', 'stage_id', 'entered_at']) }} as transition_id,
    deal_id,
    pipeline_id,
    stage_id,
    previous_stage_id,
    source_type,
    entered_at,
    exited_at,
    {{ elapsed_days('entered_at', 'exited_at') }} as days_in_stage,
    exited_at is null as is_current
from intervals
