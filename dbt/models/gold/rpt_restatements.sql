-- What did we report on the day, what do we know now, and what explains the gap?
-- original_notional + corrections + errors + lifecycle = current_notional
with ordered as (
    select
        *,
        min(valid_from) over (partition by trade_id) as trade_report_date,
        first_value(currency) over trade as original_currency,
        effective_notional - coalesce(lag(effective_notional) over trade, 0) as change
    from {{ ref('fct_trade_versions') }}
    where not is_orphan  -- an orphan's original value is unknown
    window trade as (partition by trade_id order by version_number)
)

select
    trade_report_date as report_date,
    asset_class,
    original_currency as currency,
    count(distinct trade_id) as trades,
    count(distinct trade_id) filter (where valid_from > trade_report_date and change <> 0)
        as trades_changed_later,
    coalesce(sum(change) filter (where valid_from = trade_report_date), 0) as original_notional,
    coalesce(sum(change) filter (
        where valid_from > trade_report_date and action_type = 'CORR'), 0) as correction_change,
    coalesce(sum(change) filter (
        where valid_from > trade_report_date and action_type = 'EROR'), 0) as error_change,
    coalesce(sum(change) filter (
        where valid_from > trade_report_date and action_type not in ('CORR', 'EROR')), 0)
        as lifecycle_change,
    coalesce(sum(effective_notional) filter (where is_current), 0) as current_notional
from ordered
group by all
