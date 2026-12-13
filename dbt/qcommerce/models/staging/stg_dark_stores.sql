select store_id, store_name, city, area, latitude, longitude, opened_date, status, updated_at
from {{ source('silver', 'dark_stores') }}
