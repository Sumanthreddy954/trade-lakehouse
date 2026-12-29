-- Rejected rows, with every reason, and where to find each one in the source file.
select
    source_file, row_number_in_file, report_date, asset_class,
    message_id, original_message_id, action_type, notional_raw, currency,
    effective_date, expiration_date, reasons
from {{ ref('message_outcomes') }}
where outcome = 'quarantined'
