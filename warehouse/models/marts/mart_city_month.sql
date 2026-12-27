-- Heating demand by city and month, from complete days only.
with monthly as (

    select
        city,
        cast({{ dbt.date_trunc('month', 'weather_date') }} as date) as month_start,
        count(*) as days_observed,
        round(sum(heating_degrees), 1) as heating_degree_days,
        round(avg(temperature_mean_c), 2) as temperature_mean_c,
        round(sum(precipitation_mm), 1) as precipitation_mm
    from {{ ref('fct_weather_daily') }}
    where is_complete_day
    group by 1, 2

)

select
    *,
    round(
        heating_degree_days - lag(heating_degree_days) over (partition by city order by month_start), 1
    ) as change_from_previous_month,
    rank() over (partition by month_start order by heating_degree_days desc) as heating_rank
from monthly
