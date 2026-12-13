-- Q6: does rain change order volume and delivery time? One row per city per IST day.
with daily as (
    select
        s.city,
        o.order_date_ist                                          as date_ist,
        count(*)                                                  as orders_placed,
        round(avg(o.delivery_minutes), 2)                         as avg_delivery_minutes,
        round(100.0 * avg(case when o.is_sla_met then 1.0 when o.is_delivered then 0.0 end), 1) as sla_met_pct
    from {{ ref('fct_orders') }} o
    join {{ ref('dim_store') }} s using (store_id)
    group by 1, 2
)

select
    d.city,
    d.date_ist,
    dd.is_weekend,
    d.orders_placed,
    d.avg_delivery_minutes,
    d.sla_met_pct,
    w.precipitation_mm,
    w.avg_temperature_c,
    coalesce(w.is_rainy_day, false)                               as is_rainy_day,
    w.city is not null                                            as has_weather_data
from daily d
left join {{ ref('int_weather_daily') }} w using (city, date_ist)
left join {{ ref('dim_date') }} dd on dd.date_day = d.date_ist
