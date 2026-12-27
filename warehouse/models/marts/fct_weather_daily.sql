{{ config(materialized='incremental', unique_key=['city', 'weather_date'], incremental_strategy='delete+insert') }}

with hourly as (

    select * from {{ ref('stg_weather_hourly') }}
    {% if is_incremental() %}
    where weather_date >= (
        select {{ dbt.dateadd('day', -var('revision_days'), 'max(weather_date)') }} from {{ this }}
    )
    {% endif %}

),

daily as (

    select
        city,
        weather_date,
        count(*) as hours_observed,
        min(temperature_c) as temperature_min_c,
        max(temperature_c) as temperature_max_c,
        round(avg(temperature_c), 3) as temperature_mean_c,
        round(sum(precipitation_mm), 2) as precipitation_mm
    from hourly
    group by city, weather_date

)

select
    daily.*,
    round(greatest({{ var('heating_base_c') }} - daily.temperature_mean_c, 0), 3) as heating_degrees,
    daily.hours_observed = 24 as is_complete_day,
    holidays.title is not null as is_bank_holiday,
    holidays.title as bank_holiday
from daily
inner join {{ ref('dim_city') }} as cities on daily.city = cities.city
left join {{ ref('stg_bank_holidays') }} as holidays
    on cities.nation = holidays.nation and daily.weather_date = holidays.holiday_date
