select
    order_item_id,
    order_id,
    product_id,
    quantity,
    unit_price,
    line_amount,
    item_status,
    item_status = 'fulfilled'      as is_fulfilled,
    _ingested_at
from {{ source('silver', 'order_items') }}
