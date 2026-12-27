-- Keep the newest load of each city and hour.
select
    city,
    cast(observed_at as timestamp) as observed_at,
    cast(observed_at as date) as weather_date,
    cast(temperature_c as double) as temperature_c,
    cast(precipitation_mm as double) as precipitation_mm,
    cast(loaded_at as timestamp) as loaded_at
from {{ source('raw', 'weather_hourly') }}
where temperature_c between -40 and 45
    and precipitation_mm between 0 and 200
qualify row_number() over (partition by city, observed_at order by loaded_at desc) = 1
