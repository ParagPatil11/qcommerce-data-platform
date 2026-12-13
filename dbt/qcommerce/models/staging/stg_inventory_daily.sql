select
    store_id,
    product_id,
    snapshot_date,
    on_hand_qty,
    par_level,
    on_hand_qty = 0                                        as is_stocked_out
from {{ source('silver', 'inventory_daily') }}
