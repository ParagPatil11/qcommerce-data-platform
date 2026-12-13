-- Periodic snapshot fact: closing stock per store x product x day.
select
    {{ surrogate_key(['store_id', 'product_id', 'snapshot_date']) }} as inventory_key,
    store_id,
    product_id,
    snapshot_date,
    on_hand_qty,
    par_level,
    is_stocked_out
from {{ ref('stg_inventory_daily') }}
