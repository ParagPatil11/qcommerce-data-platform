-- Lifecycle timestamps per order, built from events by event time (late events included).
select
    order_id,
    current_status,
    placed_ts,
    packed_ts,
    dispatched_ts,
    delivered_ts,
    cancelled_ts,
    delivery_minutes,
    is_complete,
    has_gap,
    event_count,
    _rebuilt_at
from {{ source('silver', 'order_status_current') }}
