-- Give every Bronze row exactly one outcome: duplicate, quarantined or accepted.
with ranked as (
    select
        *,
        -- Across days the first report wins. If one day's file was republished,
        -- the newest copy of that file wins.
        row_number() over (
            partition by message_id
            order by report_date, ingested_at desc, file_sha256, row_number_in_file
        ) as copy_number
    from {{ ref('stg_messages') }}
),

checked as (
    select
        *,
        list_filter([
            case when message_id is null then 'missing_dissemination_id' end,
            case when action_type is null or action_type not in
                ('NEWT', 'MODI', 'CORR', 'TERM', 'EROR', 'REVI', 'PRTO')
                then 'unknown_action_type' end,
            case when event_at is null then 'invalid_event_timestamp' end,
            case when action_type in ('MODI', 'CORR', 'TERM', 'EROR', 'REVI')
                and original_message_id is null then 'missing_original_id' end,
            -- Zero is valid when a trade ends: nothing is left of it.
            case when notional < 0
                or (notional = 0 and action_type is distinct from 'TERM')
                -- An amount known to be unknown is valid. Refusing it could lose a trade's ending.
                or (notional is null and notional_raw is not null and not is_notional_unknown)
                or (notional is null and quantity is null and action_type = 'NEWT'
                    and not is_notional_unknown and not is_quantity_unknown)
                then 'invalid_notional' end,
            case when notional is not null and currency is null then 'missing_currency' end,
            case when expiration_date < effective_date then 'expiration_before_effective' end,
            -- Both are UTC. A trade cannot be in a day's file before it was executed.
            case when executed_at >= report_date + interval 1 day
                then 'execution_after_report_date' end
        ], lambda reason : reason is not null) as reasons
    from ranked
)

select
    * exclude (copy_number),
    case
        when message_id is not null and copy_number > 1 then 'duplicate'
        when len(reasons) > 0 then 'quarantined'
        else 'accepted'
    end as outcome
from checked
