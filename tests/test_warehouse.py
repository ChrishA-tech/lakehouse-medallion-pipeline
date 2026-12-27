"""The dbt project and the Teradata SQL, run on a small test-only dataset."""

import math
import os
import shutil
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "warehouse"))
pytest.importorskip("dbt.adapters.duckdb")
import load  # noqa: E402
import sqlglot  # noqa: E402

TERADATA = ROOT / "warehouse" / "teradata"


def fixture_rows(days, loaded_at, offset=0.0, start=date(2026, 1, 1)):
    rows = []
    for c, place in enumerate(load.cities()):
        for h in range(days * 24):
            at = datetime(start.year, start.month, start.day) + timedelta(hours=h)
            temperature = round(8 + 2 * c + 6 * math.sin(h / 24 * 2 * math.pi) + h / 400 + offset, 1)
            rows.append((place["city"], str(at), temperature, 0.1 if h % 7 == 0 else 0.0, loaded_at))
    return rows


def dbt(*args, database):
    env = {**os.environ, "WAREHOUSE_DB": str(database), "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    done = subprocess.run(
        [shutil.which("dbt", path=str(Path(sys.executable).parent)) or "dbt", *args,
         "--project-dir", "warehouse", "--profiles-dir", "warehouse",
         "--target-path", str(database.parent / "target"), "--log-path", str(database.parent / "logs")],
        cwd=ROOT, env=env, capture_output=True, text=True,
    )  # fmt: skip
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-2000:]
    return done.stdout


@pytest.fixture(scope="module")
def database(tmp_path_factory):
    path = tmp_path_factory.mktemp("warehouse") / "test.duckdb"
    holidays = [("scotland", "2026-01-02", "2nd January", "2026-03-10 00:00:00")]
    with duckdb.connect(str(path)) as c:
        load.write_raw(c, fixture_rows(59, "2026-03-10 00:00:00"), holidays)
    dbt("build", database=path)
    return path


def query(path, sql):
    with duckdb.connect(str(path), read_only=True) as c:
        return c.execute(sql).fetchall()


def test_build_gives_one_row_per_city_and_day(database):
    assert query(database, "select count(*), count(distinct city) from analytics_marts.fct_weather_daily") == [
        (59 * 5, 5)
    ]


def test_holidays_follow_the_nation(database):
    sql = "select city from analytics_marts.fct_weather_daily where is_bank_holiday"
    assert query(database, sql) == [("Edinburgh",)]


def test_incremental_run_equals_a_full_refresh(database, tmp_path):
    copy = tmp_path / "incremental.duckdb"
    shutil.copy(database, copy)
    revised = fixture_rows(12, "2026-03-20 00:00:00", offset=1.5, start=date(2026, 2, 25))
    with duckdb.connect(str(copy)) as c:
        load.write_raw(c, revised, [("scotland", "2026-03-20", "Test day", "2026-03-20 00:00:00")])
    dbt("build", database=copy)
    everything = "select * from analytics_marts.fct_weather_daily order by city, weather_date"
    incremental = query(copy, everything)
    dbt("build", "--full-refresh", database=copy)
    assert incremental == query(copy, everything)
    assert len(incremental) == 67 * 5


def statements(name):
    """Parse Teradata SQL strictly and translate it for DuckDB, dropping storage options it does not have."""
    parsed = sqlglot.parse((TERADATA / name).read_text(), read="teradata", error_level=sqlglot.ErrorLevel.RAISE)
    for statement in parsed:
        for constraint in list(statement.find_all(sqlglot.exp.CharacterSetColumnConstraint)):
            constraint.parent.pop()
        if isinstance(statement, sqlglot.exp.Create):
            statement.set("properties", None)
            statement.set("indexes", None)
    return [s.sql(dialect="duckdb") for s in parsed]


def test_teradata_sql_gives_the_same_numbers_as_dbt(database):
    with duckdb.connect(str(database), read_only=True) as c:
        raw = c.execute("select * from raw.weather_hourly").fetchall()
    with duckdb.connect() as c:
        c.execute("create schema weather")
        for statement in statements("01_tables.sql"):
            c.execute(statement)
        c.executemany("insert into weather.weather_hourly values (?, ?, ?, ?, ?)", raw)
        c.execute(statements("03_weather_daily.sql")[0])
        teradata = c.execute(statements("04_city_month.sql")[0]).fetchall()
    dbt_rows = query(
        database,
        "select city, year(month_start) * 100 + month(month_start), days_observed, heating_degree_days, "
        "heating_rank from analytics_marts.mart_city_month",
    )
    assert len(teradata) == 10
    for ours, theirs in zip(sorted(teradata), sorted(dbt_rows)):
        assert ours[0] == theirs[0]
        assert ours[1:] == pytest.approx(theirs[1:])


def test_loader_rejects_missing_cities_and_uneven_hours():
    places = load.cities()[:2]
    good = {"hourly": {"time": ["2026-01-01T00:00"], "temperature_2m": [1.0], "precipitation": [0.0]}}
    assert load.weather_rows([good, good], places, "x")[0] == ("Belfast", "2026-01-01 00:00:00", 1.0, 0.0, "x")
    with pytest.raises(load.SchemaDriftError):
        load.weather_rows([good], places, "x")
    uneven = {"hourly": {**good["hourly"], "precipitation": []}}
    with pytest.raises(load.SchemaDriftError):
        load.weather_rows([good, uneven], places, "x")
