-- Order header + lifecycle from events. Event-based status is the source of truth;
-- the app database status is the fallback for orders whose events have not arrived yet.
select
    o.order_id,
    o.customer_id,
    o.store_id,
    coalesce(o.rider_id, null)                                          as rider_id,
    o.order_ts,
    o.order_ts_ist,
    o.order_date_ist,
    o.order_hour_ist,
    coalesce(s.current_status, o.oltp_status)                           as order_status,
    o.item_count,
    o.order_amount,
    o.payment_method,
    o.promo_code,
    o.cancel_reason,
    s.placed_ts,
    s.packed_ts,
    s.dispatched_ts,
    s.delivered_ts,
    s.cancelled_ts,
    {{ minutes_between('s.placed_ts', 's.packed_ts') }}                 as pick_minutes,
    {{ minutes_between('s.packed_ts', 's.dispatched_ts') }}             as handover_minutes,
    {{ minutes_between('s.dispatched_ts', 's.delivered_ts') }}          as travel_minutes,
    s.delivery_minutes,
    coalesce(s.has_gap, false)                                          as has_event_gap,
    greatest(o._ingested_at, coalesce(s._rebuilt_at, o._ingested_at))  as _source_updated_at
from {{ ref('stg_orders') }} o
left join {{ ref('stg_order_status') }} s using (order_id)
