-- Rainfall must survive the roll-up from hours to days.
with hourly as (select sum(precipitation_mm) as total from {{ ref('stg_weather_hourly') }}),
daily as (select sum(precipitation_mm) as total from {{ ref('fct_weather_daily') }})
select hourly.total as hourly_total, daily.total as daily_total
from hourly cross join daily
where abs(hourly.total - daily.total) > 0.01 * greatest(hourly.total, 1)
