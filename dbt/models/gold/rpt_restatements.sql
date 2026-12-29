-- What did we report on the day, what do we know now, and what explains the gap?
-- original + corrections + errors + ended + lifecycle = current
select
    first_reported_on as report_date,
    asset_class,
    currency,
    count(distinct trade_id) as trades,
    count(distinct trade_id) filter (where step <> 'reported' and change <> 0)
        as trades_changed_later,
    coalesce(sum(change) filter (where step = 'reported'), 0) as original_notional,
    coalesce(sum(change) filter (where step = 'correction'), 0) as correction_change,
    coalesce(sum(change) filter (where step = 'error'), 0) as error_change,
    coalesce(sum(change) filter (where step = 'ended'), 0) as ended_change,
    coalesce(sum(change) filter (where step = 'real_change'), 0) as lifecycle_change,
    sum(change) as current_notional,
    -- Trades whose amount is unknown. The totals leave them out.
    coalesce(sum(unknown_change) filter (where step = 'reported'), 0)::int as trades_unknown_then,
    sum(unknown_change)::int as trades_unknown_now
from {{ ref('fct_notional_changes') }}
group by all
