-- Each order line joined to the product VERSION that was valid when the order was placed
-- (point-in-time join on the SCD2 dimension).
select
    i.order_item_id,
    i.order_id,
    o.store_id,
    o.order_ts,
    o.order_date_ist,
    i.product_id,
    p.product_sk,
    p.category,
    i.quantity,
    i.unit_price,
    i.line_amount,
    i.item_status,
    i.is_fulfilled,
    case when i.is_fulfilled then i.line_amount else 0 end                    as fulfilled_amount,
    case when not i.is_fulfilled then i.quantity * i.unit_price else 0 end    as lost_revenue,
    i._ingested_at
from {{ ref('stg_order_items') }} i
join {{ ref('stg_orders') }} o using (order_id)
left join {{ ref('stg_products') }} p
    on  p.product_id = i.product_id
    and o.order_ts >= p.valid_from
    and o.order_ts <  p.valid_to
