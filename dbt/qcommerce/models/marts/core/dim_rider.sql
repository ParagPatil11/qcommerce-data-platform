select r.rider_id, r.full_name, r.store_id, s.city, r.vehicle_type, r.joined_date, r.is_active
from {{ ref('stg_riders') }} r
left join {{ ref('stg_dark_stores') }} s using (store_id)
