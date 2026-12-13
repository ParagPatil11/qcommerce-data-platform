-- One row per order as the app database last saw it. Times converted to IST for reporting.
select
    order_id,
    customer_id,
    store_id,
    rider_id,
    order_ts,
    {{ to_ist('order_ts') }}                               as order_ts_ist,
    cast({{ to_ist('order_ts') }} as date)                 as order_date_ist,
    extract(hour from {{ to_ist('order_ts') }})            as order_hour_ist,
    status                                                 as oltp_status,
    item_count,
    order_amount,
    payment_method,
    promo_code,
    cancel_reason,
    updated_at,
    _ingested_at
from {{ source('silver', 'orders') }}
