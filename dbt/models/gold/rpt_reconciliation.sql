-- Every row in every file must be accounted for. source_rows was counted by Python
-- while loading; the other columns are counted here, from the finished tables.
with outcomes as (
    select
        source_file, file_sha256, report_date, asset_class,
        max(source_row_count) as source_rows,
        count(*) filter (where outcome = 'duplicate') as duplicate_rows,
        count(*) filter (where outcome = 'quarantined') as quarantined_rows
    from {{ ref('message_outcomes') }}
    group by all
),

accepted as (
    select m.source_file, m.file_sha256, count(*) as accepted_rows
    from {{ ref('fct_trade_versions') }} as f
    inner join {{ ref('message_outcomes') }} as m
        on f.message_id = m.message_id and m.outcome = 'accepted'
    group by all
)

select
    o.*,
    coalesce(a.accepted_rows, 0) as accepted_rows,
    o.source_rows - o.duplicate_rows - o.quarantined_rows - coalesce(a.accepted_rows, 0)
        as row_break
from outcomes as o
left join accepted as a using (source_file, file_sha256)
