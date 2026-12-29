-- Each version must end exactly when the next one begins, and only the last stays open.
select * from (
    select
        trade_id, version_number, valid_from, valid_to,
        lead(valid_from) over (partition by trade_id order by version_number) as next_from
    from {{ ref('fct_trade_versions') }}
)
where valid_to is distinct from next_from or valid_to < valid_from
