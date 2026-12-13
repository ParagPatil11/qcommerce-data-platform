-- Product versions (SCD2). The first version of each product is stretched back to its
-- creation time: Silver started tracking history at its first load, but the product
-- existed (with these attributes, as far as we know) before that.
with versions as (
    select
        *,
        row_number() over (partition by product_id order by valid_from) as version_number
    from {{ source('silver', 'products') }}
)

select
    {{ surrogate_key(['product_id', 'valid_from']) }}                        as product_sk,
    product_id,
    product_name,
    category,
    brand,
    mrp,
    selling_price,
    is_active,
    version_number,
    case when version_number = 1 then least(created_at, valid_from) else valid_from end as valid_from,
    coalesce(valid_to, cast('9999-12-31' as timestamp))                      as valid_to,
    is_current
from versions
