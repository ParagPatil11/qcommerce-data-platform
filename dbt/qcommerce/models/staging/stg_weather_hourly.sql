select
    city,
    observed_hour_utc,
    cast({{ to_ist('observed_hour_utc') }} as date)        as date_ist,
    temperature_2m,
    coalesce(precipitation, 0)                             as precipitation_mm,
    weather_code
from {{ source('silver', 'weather_hourly') }}
