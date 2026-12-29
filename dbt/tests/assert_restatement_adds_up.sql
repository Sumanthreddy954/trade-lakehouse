-- Reported then + every step must equal known now. Both ends are counted here again from the trade
-- versions, one currency at a time, so a step that is lost or counted twice is found. The same holds for the
-- trades that a total leaves out because their amount is unknown.
with versions as (
    select
        *,
        min(valid_from) over (partition by trade_id) as report_date,
        trade_status = 'ACTIVE' and is_notional_unknown as left_out
    from {{ ref('fct_trade_versions') }}
    where not is_orphan
),

counted as (
    select
        report_date, asset_class, currency,
        coalesce(sum(effective_notional) filter (
            where valid_from = report_date and (valid_to is null or valid_to > valid_from)), 0)
            as original_notional,
        coalesce(sum(effective_notional) filter (where is_current), 0) as current_notional,
        count(*) filter (where left_out and valid_from = report_date
            and (valid_to is null or valid_to > valid_from)) as unknown_then,
        count(*) filter (where left_out and is_current) as unknown_now
    from versions
    group by all
),

reported as (
    select
        report_date, asset_class, currency, original_notional,
        original_notional + correction_change + error_change + ended_change + lifecycle_change
            as current_notional,
        trades_unknown_then as unknown_then, trades_unknown_now as unknown_now
    from {{ ref('rpt_restatements') }}
)

-- Every group with an amount must be in both, with the same two totals.
(select * from counted where original_notional <> 0 or current_notional <> 0 or unknown_then + unknown_now > 0
 except select * from reported)
union all
(select * from reported where original_notional <> 0 or current_notional <> 0 or unknown_then + unknown_now > 0
 except select * from counted)
