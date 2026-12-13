select store_id, store_name, city, area, latitude, longitude, opened_date, status
from {{ ref('stg_dark_stores') }}
