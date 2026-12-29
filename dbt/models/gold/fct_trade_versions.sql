-- SCD Type 2: one row per version of a trade, with the report dates it was true for.
-- valid_to is exclusive. A NULL valid_to is the current version.
with messages as (
    select m.*, c.trade_id
    from {{ ref('message_outcomes') }} as m
    inner join {{ ref('message_chains') }} as c using (message_id)
    where m.outcome = 'accepted'
),

versions as (
    select
        *,
        row_number() over trade as version_number,
        lead(report_date) over trade as valid_to,
        first_value(action_type) over trade not in ('NEWT', 'PRTO') as is_orphan,
        -- A late change or correction does not open an ended trade again. Only a revive does:
        -- CFTC technical specification for parts 43 and 45, appendix F.
        case last_value(case when action_type in ('EROR', 'TERM', 'REVI') then action_type end
                        ignore nulls) over (trade rows between unbounded preceding and current row)
            when 'EROR' then 'ERRORED'
            when 'TERM' then 'TERMINATED'
            else 'ACTIVE'
        end as trade_status,
        last_value(currency ignore nulls) over (
            trade rows between unbounded preceding and current row) as last_currency
    from messages
    -- Message IDs rise in the order messages were published. Event times do not: a message
    -- sent today can describe an event from years ago.
    window trade as (
        partition by trade_id
        order by report_date, try_cast(message_id as hugeint), message_id
    )
)

select
    trade_id,
    version_number,
    message_id,
    action_type,
    trade_status,
    is_orphan,
    {{ "md5(asset_class || '|' || product_name)" }} as product_key,
    asset_class,
    -- A change without an amount may have no currency either. It is still the same trade.
    case when trade_status = 'ACTIVE' then last_currency else currency end as currency,
    cleared,
    executed_at,
    event_at,
    effective_date,
    expiration_date,
    notional,
    is_notional_capped,
    -- The message has the official code for "not available", or no amount at all.
    notional is null as is_notional_unknown,
    -- A trade reported in error never existed, and an ended trade is over. Both count as zero.
    -- An unknown amount adds nothing either, but is_notional_unknown says that it is missing.
    case when trade_status = 'ACTIVE' then coalesce(notional, 0) else 0 end
        as effective_notional,
    report_date as valid_from,
    valid_to,
    valid_to is null as is_current,
    source_file
from versions
