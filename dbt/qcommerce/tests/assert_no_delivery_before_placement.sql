-- An order can not be delivered before it was placed (or before it was dispatched).
select order_id, placed_ts, dispatched_ts, delivered_ts
from {{ ref('fct_orders') }}
where delivered_ts < placed_ts
   or delivered_ts < dispatched_ts
