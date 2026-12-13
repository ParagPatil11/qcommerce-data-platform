-- Q4: rider productivity per IST day. "Active hours" = first dispatch to last delivery.
select
    d.rider_id,
    r.store_id,
    r.city,
    r.vehicle_type,
    d.order_date_ist,
    count(*)                                                       as deliveries,
    count(*) filter (where not d.is_sla_met)                       as late_deliveries,
    round(avg(d.travel_minutes), 2)                                as avg_travel_minutes,
    round({{ minutes_between('min(o.dispatched_ts)', 'max(o.delivered_ts)') }} / 60.0, 2) as active_hours,
    round(count(*) / nullif({{ minutes_between('min(o.dispatched_ts)', 'max(o.delivered_ts)') }} / 60.0, 0), 2)
                                                                   as deliveries_per_active_hour
from {{ ref('fct_deliveries') }} d
join {{ ref('fct_orders') }} o using (order_id)
join {{ ref('dim_rider') }} r on r.rider_id = d.rider_id
group by 1, 2, 3, 4, 5
