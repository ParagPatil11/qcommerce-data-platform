-- Q1 + Q3: delivery SLA and store performance, per dark store per IST day.
with orders as (
    select
        store_id,
        order_date_ist,
        count(*)                                                   as orders_placed,
        count(*) filter (where is_delivered)                       as orders_delivered,
        count(*) filter (where is_cancelled)                       as orders_cancelled,
        sum(gmv)                                                   as gmv,
        round(avg(case when is_delivered then order_amount end), 2) as avg_order_value,
        round(avg(delivery_minutes), 2)                            as avg_delivery_minutes,
        round(quantile_cont(delivery_minutes, 0.9), 2)             as p90_delivery_minutes,
        round(avg(pick_minutes), 2)                                as avg_pick_minutes,
        round(100.0 * avg(case when is_sla_met then 1.0 when is_delivered then 0.0 end), 1) as sla_met_pct
    from {{ ref('fct_orders') }}
    group by 1, 2
),

lines as (
    select
        store_id,
        order_date_ist,
        count(*) filter (where not is_fulfilled)  as out_of_stock_lines,
        sum(lost_revenue)                         as lost_revenue
    from {{ ref('fct_order_items') }}
    group by 1, 2
)

select
    o.store_id,
    s.store_name,
    s.city,
    o.order_date_ist,
    o.orders_placed,
    o.orders_delivered,
    o.orders_cancelled,
    round(100.0 * o.orders_cancelled / nullif(o.orders_placed, 0), 1) as cancel_rate_pct,
    o.gmv,
    o.avg_order_value,
    o.avg_delivery_minutes,
    o.p90_delivery_minutes,
    o.avg_pick_minutes,
    o.sla_met_pct,
    coalesce(l.out_of_stock_lines, 0)  as out_of_stock_lines,
    coalesce(l.lost_revenue, 0)        as lost_revenue
from orders o
join {{ ref('dim_store') }} s using (store_id)
left join lines l using (store_id, order_date_ist)
