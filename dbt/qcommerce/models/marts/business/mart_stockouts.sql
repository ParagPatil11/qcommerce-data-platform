-- Q2: which products run out where, and the revenue lost to out-of-stock order lines.
with lost as (
    select
        store_id,
        product_id,
        order_date_ist                                as date_ist,
        count(*)                                      as out_of_stock_lines,
        sum(quantity)                                 as units_not_sold,
        sum(lost_revenue)                             as lost_revenue
    from {{ ref('fct_order_items') }}
    where not is_fulfilled
    group by 1, 2, 3
)

select
    l.store_id,
    s.city,
    l.product_id,
    p.product_name,
    p.category,
    l.date_ist,
    l.out_of_stock_lines,
    l.units_not_sold,
    l.lost_revenue,
    coalesce(i.is_stocked_out, false)             as closed_day_at_zero,
    i.par_level
from lost l
join {{ ref('dim_store') }} s using (store_id)
left join {{ ref('dim_product') }} p on p.product_id = l.product_id and p.is_current
left join {{ ref('fct_inventory_daily') }} i
    on i.store_id = l.store_id and i.product_id = l.product_id and i.snapshot_date = l.date_ist
