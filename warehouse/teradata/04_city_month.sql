WITH monthly AS
(
    SELECT city,
           EXTRACT(YEAR FROM weather_date) * 100 + EXTRACT(MONTH FROM weather_date) AS month_key,
           COUNT(*) AS days_observed,
           ROUND(SUM(heating_degrees), 1) AS heating_degree_days
    FROM weather.weather_daily
    WHERE hours_observed = 24
    GROUP BY city, EXTRACT(YEAR FROM weather_date) * 100 + EXTRACT(MONTH FROM weather_date)
)
SELECT city, month_key, days_observed, heating_degree_days,
       RANK() OVER (PARTITION BY month_key ORDER BY heating_degree_days DESC) AS heating_rank
FROM monthly
QUALIFY RANK() OVER (PARTITION BY month_key ORDER BY heating_degree_days DESC) <= 5
ORDER BY month_key, heating_rank;
