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
        case action_type
            when 'EROR' then 'ERRORED'
            when 'TERM' then 'TERMINATED'
            else 'ACTIVE'
        end as trade_status
    from messages
    window trade as (
        partition by trade_id
        order by report_date, disseminated_at, try_cast(message_id as hugeint), message_id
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
    currency,
    cleared,
    executed_at,
    event_at,
    effective_date,
    expiration_date,
    notional,
    is_notional_capped,
    -- A trade reported in error never existed, so it counts as zero.
    case when trade_status = 'ERRORED' then 0 else coalesce(notional, 0) end
        as effective_notional,
    report_date as valid_from,
    valid_to,
    valid_to is null as is_current,
    source_file
from versions
