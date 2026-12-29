-- Messages accepted per day. Notional is never added across currencies.
select
    valid_from as report_date,
    asset_class,
    currency,
    count(*) filter (where action_type = 'NEWT') as new_trades,
    count(*) filter (where action_type = 'NEWT' and is_notional_unknown)
        as new_trades_amount_unknown,
    count(*) filter (where action_type = 'CORR') as corrections,
    count(*) filter (where action_type = 'MODI') as modifications,
    count(*) filter (where action_type = 'TERM') as terminations,
    count(*) filter (where action_type = 'EROR') as errors,
    count(*) as messages,
    coalesce(sum(notional) filter (where action_type = 'NEWT'), 0) as new_notional
from {{ ref('fct_trade_versions') }}
group by all
