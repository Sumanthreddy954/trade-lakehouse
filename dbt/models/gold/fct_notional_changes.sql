-- Every movement of a total: one row when a trade is first reported, then one for each later
-- version, with the step that explains it. Reports only add these rows up.
-- An amount belongs to its currency. If the currency changes later, the old amount leaves its own
-- currency and the new amount enters the new one. The two are never added together. The same holds
-- for the asset class, because totals are kept for each.
-- change adds up to a total, and unknown_change to the number of trades that total leaves out.
with known as (
    select
        *,
        -- The end of a trade may be reported without an amount and a currency.
        last_value(currency ignore nulls) over (
            partition by trade_id order by version_number
            rows between unbounded preceding and current row
        ) as known_currency,
        min(valid_from) over (partition by trade_id) as first_reported_on,
        (trade_status = 'ACTIVE' and is_notional_unknown)::int as left_out
    from {{ ref('fct_trade_versions') }}
    where not is_orphan  -- an orphan's original value is unknown
),

with_previous as (
    select
        *,
        lag(effective_notional) over trade as previous_notional,
        lag(left_out) over trade as previous_left_out,
        lag(known_currency) over trade as previous_currency,
        lag(asset_class) over trade as previous_asset_class,
        lag(trade_status) over trade as previous_status
    from known
    window trade as (partition by trade_id order by version_number)
),

steps as (
    select
        *,
        -- What a mistake or an ending took away, a revive gives back in the same step.
        case
            when 'ERRORED' in (trade_status, previous_status) then 'error'
            when 'TERMINATED' in (trade_status, previous_status) then 'ended'
            when action_type = 'CORR' then 'correction'
            else 'real_change'
        end as step,
        known_currency is distinct from previous_currency
            or asset_class <> previous_asset_class as moved
    from with_previous
    where valid_from > first_reported_on
),

movements as (
    -- What was reported at the end of the first day.
    select trade_id, version_number, first_reported_on, valid_from as known_from, asset_class,
           known_currency as currency, 'reported' as step, effective_notional as change,
           left_out as unknown_change
    from known
    where valid_from = first_reported_on and (valid_to is null or valid_to > valid_from)
    union all
    select trade_id, version_number, first_reported_on, valid_from, asset_class,
           known_currency, step,
           effective_notional - case when moved then 0 else previous_notional end,
           left_out - case when moved then 0 else previous_left_out end
    from steps
    union all
    select trade_id, version_number, first_reported_on, valid_from, previous_asset_class,
           previous_currency, step, -previous_notional, -previous_left_out
    from steps
    where moved
)

select * from movements
