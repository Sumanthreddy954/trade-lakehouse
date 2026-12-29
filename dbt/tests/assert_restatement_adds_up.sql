select * from {{ ref('rpt_restatements') }}
where original_notional + correction_change + error_change + lifecycle_change
    <> current_notional
