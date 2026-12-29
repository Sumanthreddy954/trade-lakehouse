-- An update must be a later version of the same trade as the message it updates.
-- Messages that name themselves have no earlier message to follow.
select u.trade_id, u.message_id, m.original_message_id, u.version_number,
    o.version_number as original_version_number
from {{ ref('message_outcomes') }} as m
inner join {{ ref('fct_trade_versions') }} as u on u.message_id = m.message_id
inner join {{ ref('fct_trade_versions') }} as o on o.message_id = m.original_message_id
where m.outcome = 'accepted'
    and m.message_id <> m.original_message_id
    and (u.trade_id <> o.trade_id or u.version_number <= o.version_number)
