-- SCD Type 2 product dimension: one row per version, joined from facts on product_sk.
select
    product_sk,
    product_id,
    product_name,
    category,
    brand,
    mrp,
    selling_price,
    round(100.0 * (mrp - selling_price) / nullif(mrp, 0), 1) as discount_pct,
    version_number,
    valid_from,
    valid_to,
    is_current
from {{ ref('stg_products') }}
