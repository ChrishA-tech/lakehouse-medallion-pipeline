-- The primary index is the natural key. City alone would put every row on five AMPs and skew the system.
-- MULTISET because reloads append; duplicates are resolved in 03_weather_daily.sql.
CREATE MULTISET TABLE weather.weather_hourly
(
    city             VARCHAR(40) CHARACTER SET LATIN NOT NULL,
    observed_at      TIMESTAMP(0) NOT NULL,
    temperature_c    FLOAT,
    precipitation_mm FLOAT,
    loaded_at        TIMESTAMP(0) NOT NULL
)
PRIMARY INDEX (city, observed_at);

CREATE MULTISET TABLE weather.weather_daily
(
    city               VARCHAR(40) CHARACTER SET LATIN NOT NULL,
    weather_date       DATE NOT NULL,
    hours_observed     INTEGER NOT NULL,
    temperature_mean_c FLOAT,
    precipitation_mm   FLOAT,
    heating_degrees    FLOAT
)
PRIMARY INDEX (city, weather_date);
