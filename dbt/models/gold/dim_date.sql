select
    cast(day as date) as date_day,
    year(day) as year,
    month(day) as month,
    strftime(day, '%A') as day_name,
    isodow(day) < 6 as is_weekday
from (
    select unnest(generate_series(min(report_date), max(report_date), interval 1 day)) as day
    from {{ ref('message_outcomes') }}
)
