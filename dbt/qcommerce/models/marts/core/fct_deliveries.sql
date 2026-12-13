-- One row per delivered order: where the 10 minutes went.
select
    order_id,
    store_id,
    rider_id,
    order_date_ist,
    order_hour_ist,
    pick_minutes,
    handover_minutes,
    travel_minutes,
    delivery_minutes,
    is_sla_met
from {{ ref('fct_orders') }}
where is_delivered and delivery_minutes is not null
