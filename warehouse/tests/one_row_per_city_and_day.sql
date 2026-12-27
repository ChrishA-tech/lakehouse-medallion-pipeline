select city, weather_date, count(*) as copies
from {{ ref('fct_weather_daily') }}
group by city, weather_date
having count(*) > 1
