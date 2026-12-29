select * from {{ ref('rpt_reconciliation') }} where row_break <> 0
