select distinct
    md5(asset_class || '|' || product_name) as product_key,
    asset_class,
    product_name
from {{ ref('message_outcomes') }}
where outcome = 'accepted'
