-- Rename and convert types only. A value that cannot be converted becomes NULL here
-- and is caught by the rules in message_outcomes. No rows are removed.
select
    nullif(trim("Dissemination Identifier"), '') as message_id,
    nullif(trim("Original Dissemination Identifier"), '') as original_message_id,
    upper(nullif(trim("Action type"), '')) as action_type,
    upper(nullif(trim("Event type"), '')) as event_type,
    {{ to_utc('"Event timestamp"') }} as event_at,
    {{ to_utc('"Execution Timestamp"') }} as executed_at,
    _asset_class as asset_class,
    coalesce(nullif(trim("Product name"), ''), nullif(trim("UPI FISN"), ''), 'UNKNOWN')
        as product_name,
    upper(nullif(trim("Cleared"), '')) as cleared,
    try_cast("Effective Date" as date) as effective_date,
    try_cast("Expiration Date" as date) as expiration_date,
    nullif(trim("Notional amount-Leg 1"), '') as notional_raw,
    {{ to_number('"Notional amount-Leg 1"') }} as notional,
    {{ is_unknown_amount('"Notional amount-Leg 1"') }} as is_notional_unknown,
    coalesce(trim("Notional amount-Leg 1") like '%+', false) as is_notional_capped,
    upper(nullif(trim("Notional currency-Leg 1"), '')) as currency,
    {{ to_number('"Notional quantity-Leg 1"') }} as quantity,
    {{ is_unknown_amount('"Notional quantity-Leg 1"') }} as is_quantity_unknown,
    _report_date as report_date,
    _source_file as source_file,
    _file_sha256 as file_sha256,
    _row_number as row_number_in_file,
    _source_row_count as source_row_count,
    _ingested_at as ingested_at
from read_parquet('{{ env_var("LAKEHOUSE_BRONZE") }}/*/*/*.parquet',
                  union_by_name = true, hive_partitioning = false)
