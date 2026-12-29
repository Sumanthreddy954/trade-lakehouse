-- A correction points to an earlier message, which may itself be a correction.
-- Walk each chain forward from its start so all messages of a trade share one trade_id.
with recursive accepted as (
    -- Some real messages name themselves as their original. Treat that as "original unknown",
    -- or the walk below would never reach them.
    select message_id, nullif(original_message_id, message_id) as original_message_id
    from {{ ref('message_outcomes') }}
    where outcome = 'accepted'
),

chains as (
    -- Start: a new trade, or an update whose original is not in our data (an orphan).
    select
        a.message_id,
        coalesce(a.original_message_id, a.message_id) as trade_id,
        0 as depth
    from accepted as a
    left join accepted as original on a.original_message_id = original.message_id
    where original.message_id is null

    union all

    select a.message_id, c.trade_id, c.depth + 1
    from accepted as a
    inner join chains as c on a.original_message_id = c.message_id
)

select message_id, trade_id, depth from chains
