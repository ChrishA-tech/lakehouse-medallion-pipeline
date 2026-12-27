"""Build the project through the real dbt Snowflake adapter against a local emulator (fakesnow).

This checks the adapter, the generated Snowflake SQL and every dbt test. It is not a Snowflake account.
Runs in its own process because the emulator patches the Snowflake connector.
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
pytest.importorskip("fakesnow")
pytest.importorskip("dbt.adapters.snowflake")

SCRIPT = """
import sys
import fakesnow
sys.path[:0] = ["warehouse", "tests"]
from test_warehouse import fixture_rows

out = sys.argv[1]
with fakesnow.patch():
    import snowflake.connector
    from dbt.cli.main import dbtRunner

    c = snowflake.connector.connect(database="WEATHER", schema="RAW").cursor()
    c.execute("create table raw.weather_hourly (city varchar, observed_at timestamp, "
              "temperature_c float, precipitation_mm float, loaded_at timestamp)")
    c.execute("create table raw.bank_holidays (nation varchar, holiday_date date, title varchar, loaded_at timestamp)")
    rows = fixture_rows(40, "2026-03-10 00:00:00")
    c.execute("insert into raw.weather_hourly values "
              + ",".join(f"('{a}','{b}',{x},{y},'{z}')" for a, b, x, y, z in rows))
    c.execute("insert into raw.bank_holidays values ('scotland','2026-01-02','2nd January','2026-03-10')")
    for _ in range(2):  # the second run takes the incremental path
        result = dbtRunner().invoke(["build", "--target", "snowflake", "--threads", "1", "--project-dir", "warehouse",
                                     "--profiles-dir", "warehouse", "--target-path", out, "--log-path", out])
        assert result.success, result.exception
    c.execute("select count(*), count_if(is_bank_holiday) from analytics_marts.fct_weather_daily")
    assert c.fetchone() == (200, 1)
"""


def test_project_builds_on_the_snowflake_adapter(tmp_path):
    fake = {f"SNOWFLAKE_{k}": "fake" for k in ("ACCOUNT", "USER", "PASSWORD", "ROLE", "WAREHOUSE")}
    env = {**os.environ, **fake, "SNOWFLAKE_DATABASE": "WEATHER", "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"}
    done = subprocess.run(
        [sys.executable, "-c", SCRIPT, str(tmp_path)], cwd=ROOT, env=env, capture_output=True, text=True
    )
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
