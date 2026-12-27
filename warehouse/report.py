"""Print the headline numbers of a built warehouse as JSON (written to a file when a path is given)."""

import json
import sys
from pathlib import Path

import duckdb

QUERIES = {
    "raw_rows": "select count(*) from raw.weather_hourly",
    "daily_rows": "select count(*) from analytics_marts.fct_weather_daily",
    "first_day": "select min(weather_date) from analytics_marts.fct_weather_daily",
    "last_day": "select max(weather_date) from analytics_marts.fct_weather_daily",
    "incomplete_days": "select count(*) from analytics_marts.fct_weather_daily where not is_complete_day",
    "rejected_readings": "select (select count(distinct (city, observed_at)) from raw.weather_hourly) "
    "- (select count(*) from analytics_staging.stg_weather_hourly)",
}
RANKING = (
    "select city, round(sum(heating_degrees), 0), round(avg(temperature_mean_c), 1), round(sum(precipitation_mm), 0) "
    "from analytics_marts.fct_weather_daily group by city order by 2 desc"
)


def main(database="data/warehouse.duckdb", out=None):
    with duckdb.connect(database, read_only=True) as c:
        report = {name: c.execute(sql).fetchone()[0] for name, sql in QUERIES.items()}
        report["cities"] = [
            {"city": a, "heating_degree_days": h, "mean_temperature_c": t, "precipitation_mm": p}
            for a, h, t, p in c.execute(RANKING).fetchall()
        ]
    text = json.dumps(report, indent=2, default=str)
    print(text)
    if out:
        Path(out).write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main(*sys.argv[1:])
