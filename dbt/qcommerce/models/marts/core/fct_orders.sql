{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns'
) }}
-- One row per order. Incremental: only orders whose Silver row or event-based status
-- changed since the last run are rebuilt, so a late event updates an old order.
select
    order_id,
    customer_id,
    store_id,
    rider_id,
    order_ts,
    order_ts_ist,
    order_date_ist,
    order_hour_ist,
    order_status,
    order_status = 'DELIVERED'                                        as is_delivered,
    order_status = 'CANCELLED'                                        as is_cancelled,
    item_count,
    order_amount,
    case when order_status = 'DELIVERED' then order_amount else 0 end as gmv,
    payment_method,
    promo_code,
    cancel_reason,
    placed_ts,
    packed_ts,
    dispatched_ts,
    delivered_ts,
    pick_minutes,
    handover_minutes,
    travel_minutes,
    delivery_minutes,
    case when order_status = 'DELIVERED'
         then delivery_minutes <= {{ var('sla_minutes') }} end        as is_sla_met,
    has_event_gap,
    _source_updated_at
from {{ ref('int_orders_enriched') }}
{% if is_incremental() %}
where _source_updated_at > (select max(_source_updated_at) from {{ this }})
{% endif %}
