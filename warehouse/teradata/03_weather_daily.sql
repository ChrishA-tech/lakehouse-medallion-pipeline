INSERT INTO weather.weather_daily
WITH latest AS
(
    SELECT city, observed_at, temperature_c, precipitation_mm
    FROM weather.weather_hourly
    WHERE temperature_c BETWEEN -40 AND 45
      AND precipitation_mm BETWEEN 0 AND 200
    QUALIFY ROW_NUMBER() OVER (PARTITION BY city, observed_at ORDER BY loaded_at DESC) = 1
),
daily AS
(
    SELECT city,
           CAST(observed_at AS DATE) AS weather_date,
           COUNT(*) AS hours_observed,
           ROUND(AVG(temperature_c), 3) AS temperature_mean_c,
           ROUND(SUM(precipitation_mm), 2) AS precipitation_mm
    FROM latest
    GROUP BY city, CAST(observed_at AS DATE)
)
SELECT city, weather_date, hours_observed, temperature_mean_c, precipitation_mm,
       CASE WHEN temperature_mean_c < 15.5 THEN ROUND(15.5 - temperature_mean_c, 3) ELSE 0 END
FROM daily;
