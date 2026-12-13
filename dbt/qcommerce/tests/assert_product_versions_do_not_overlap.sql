-- SCD2 integrity: for one product, at most one version is valid at any moment,
-- and exactly one version is current.
with ordered as (
    select
        product_id,
        valid_from,
        valid_to,
        lead(valid_from) over (partition by product_id order by valid_from) as next_valid_from
    from {{ ref('dim_product') }}
)
select product_id, valid_from, valid_to, next_valid_from
from ordered
where next_valid_from is not null and valid_to > next_valid_from

union all

select product_id, null, null, null
from {{ ref('dim_product') }}
group by product_id
having count(*) filter (where is_current) <> 1
