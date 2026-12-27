"""Fetch a year of live hourly weather for five UK cities into the warehouse's raw tables.

python warehouse/load.py [database]    (default data/warehouse.duckdb)
"""

import csv
import json
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from lakehouse.errors import SchemaDriftError  # noqa: E402
from lakehouse.fetch import fetch_bytes, parse_json  # noqa: E402

HOLIDAYS_URL = "https://www.gov.uk/bank-holidays.json"
SEED = Path(__file__).with_name("seeds") / "dim_city.csv"
ARCHIVE_LAG_DAYS = 7  # the archive needs a few days to settle


def cities():
    with SEED.open(encoding="utf-8") as f:
        return list(csv.DictReader(f))


def weather_url(places, last_day, days=365):
    first_day = last_day - timedelta(days=days - 1)
    return (
        "https://archive-api.open-meteo.com/v1/archive"
        f"?latitude={','.join(p['latitude'] for p in places)}"
        f"&longitude={','.join(p['longitude'] for p in places)}"
        f"&start_date={first_day}&end_date={last_day}"
        "&hourly=temperature_2m,precipitation&timezone=GMT"
    )


def weather_rows(payload, places, loaded_at):
    payload = payload if isinstance(payload, list) else [payload]
    if len(payload) != len(places):
        raise SchemaDriftError(f"asked for {len(places)} cities, got {len(payload)}")
    rows = []
    for place, answer in zip(places, payload):
        hourly = answer.get("hourly", {})
        columns = [hourly.get(k) for k in ("time", "temperature_2m", "precipitation")]
        if None in columns or len({len(c) for c in columns}) != 1:
            raise SchemaDriftError(f"hourly data for {place['city']} is missing or uneven")
        rows += [(place["city"], t.replace("T", " ") + ":00", c, p, loaded_at) for t, c, p in zip(*columns)]
    return rows


def holiday_rows(payload, loaded_at):
    rows = [
        (nation, event["date"], event["title"], loaded_at)
        for nation, division in payload.items()
        for event in division["events"]
    ]
    if not rows:
        raise SchemaDriftError("GOV.UK returned no bank holidays")
    return rows


def write_raw(connection, weather, holidays):
    connection.execute("create schema if not exists raw")
    connection.execute(
        "create table if not exists raw.weather_hourly (city varchar, observed_at timestamp, "
        "temperature_c double, precipitation_mm double, loaded_at timestamp)"
    )
    connection.execute(
        "create table if not exists raw.bank_holidays "
        "(nation varchar, holiday_date date, title varchar, loaded_at timestamp)"
    )
    connection.executemany("insert into raw.weather_hourly values (?, ?, ?, ?, ?)", weather)
    connection.executemany("insert into raw.bank_holidays values (?, ?, ?, ?)", holidays)


def main(database="data/warehouse.duckdb"):
    places = cities()
    now = datetime.now(UTC)
    loaded_at = now.strftime("%Y-%m-%d %H:%M:%S")
    url = weather_url(places, date(now.year, now.month, now.day) - timedelta(days=ARCHIVE_LAG_DAYS))
    weather = weather_rows(parse_json(fetch_bytes(url, timeout=60), url), places, loaded_at)
    holidays = holiday_rows(parse_json(fetch_bytes(HOLIDAYS_URL), HOLIDAYS_URL), loaded_at)
    Path(database).parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(database) as connection:
        write_raw(connection, weather, holidays)
    print(json.dumps({"weather_rows": len(weather), "holiday_rows": len(holidays), "loaded_at": loaded_at}))


if __name__ == "__main__":
    main(*sys.argv[1:])
