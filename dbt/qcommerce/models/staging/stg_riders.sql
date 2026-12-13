select rider_id, full_name, store_id, vehicle_type, joined_date, is_active, updated_at
from {{ source('silver', 'riders') }}
