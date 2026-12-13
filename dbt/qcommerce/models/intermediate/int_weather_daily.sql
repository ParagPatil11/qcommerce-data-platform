select
    city,
    date_ist,
    round(sum(precipitation_mm), 1)                    as precipitation_mm,
    round(avg(temperature_2m), 1)                      as avg_temperature_c,
    sum(precipitation_mm) >= {{ var('rainy_day_mm') }} as is_rainy_day
from {{ ref('stg_weather_hourly') }}
group by 1, 2
