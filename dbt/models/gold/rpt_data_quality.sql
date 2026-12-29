-- A row that breaks two rules is counted once under each, so this can exceed row counts.
with failures as (
    select report_date, asset_class, unnest(reasons) as reason
    from {{ ref('quarantine') }}
)

select report_date, asset_class, reason, count(*) as failures
from failures
group by all
