-- Q5: units sold per day under each price version of a product (needs SCD2 history).
with sales as (
    select
        product_sk,
        sum(case when is_fulfilled then quantity else 0 end)  as units_sold,
        count(distinct order_date_ist)                        as days_with_sales
    from {{ ref('fct_order_items') }}
    group by 1
)

select
    p.product_id,
    p.product_name,
    p.category,
    p.version_number,
    p.selling_price,
    p.mrp,
    p.discount_pct,
    p.valid_from,
    case when p.is_current then null else p.valid_to end      as valid_to,
    p.is_current,
    coalesce(s.units_sold, 0)                                 as units_sold,
    s.days_with_sales,
    round(coalesce(s.units_sold, 0) / nullif(s.days_with_sales, 0), 2) as units_per_selling_day,
    lag(p.selling_price) over (partition by p.product_id order by p.version_number) as previous_price
from {{ ref('dim_product') }} p
left join sales s using (product_sk)
