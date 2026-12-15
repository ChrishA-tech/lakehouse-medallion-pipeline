"""Pipeline idempotency, serving queries and CLI tests."""

from datetime import datetime, timezone

import pytest

from lakehouse.cli import main
from lakehouse.errors import ServingError
from lakehouse.pipeline import run_pipeline
from lakehouse.serving import query_daily, query_summary, validate_date

MOMENT = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)


def test_pipeline_run_and_idempotent_rerun(tmp_path, fake_fetcher):
    root = tmp_path / "data"
    first = run_pipeline(root=root, fetcher=fake_fetcher, ingested_at=MOMENT)
    assert first["rows"]["silver_total"] == 4
    assert first["rows"]["gold_daily"] == 2
    assert first["rows"]["bank_holiday_dim"] == 2
    assert first["rows"]["quarantine_total"] == 0
    assert first["merge"]["inserted"] == 4
    assert all(gate["passed"] for gate in first["quality_gates"])

    second = run_pipeline(root=root, fetcher=fake_fetcher, ingested_at=MOMENT)
    assert second["rows"]["silver_total"] == 4
    assert second["rows"]["gold_daily"] == 2
    assert second["merge"] == {
        "inserted": 0, "updated": 0, "unchanged": 4, "late_accepted": 0
    }
    assert second["sources"][0]["bronze"]["already_landed"] is True
    assert second["gold_preview"] == first["gold_preview"]


def test_serving_queries(tmp_path, fake_fetcher):
    root = tmp_path / "data"
    run_pipeline(root=root, fetcher=fake_fetcher, ingested_at=MOMENT)
    row = query_daily(root, "2026-12-15")
    assert row["hours"] == 3
    assert row["bank_holiday_title"] == "Test Day"
    assert query_daily(root, "2026-12-20") is None
    summary = query_summary(root)
    assert [item["date"] for item in summary] == ["2026-12-15", "2026-12-16"]


def test_serving_refuses_invalid_dates(tmp_path):
    for bad in ["15-12-2026", "2026-13-01", "2026-02-30", "tomorrow", ""]:
        with pytest.raises(ServingError, match="invalid date"):
            validate_date(bad)
    assert validate_date("2026-12-15") == "2026-12-15"


def test_serving_without_gold_table(tmp_path):
    with pytest.raises(ServingError, match="run the pipeline first"):
        query_summary(tmp_path / "empty")


def test_cli_summary_query_and_invalid_input(tmp_path, fake_fetcher, capsys):
    root = str(tmp_path / "data")
    run_pipeline(root=root, fetcher=fake_fetcher, ingested_at=MOMENT)
    assert main(["summary", root]) == 0
    assert "2026-12-15" in capsys.readouterr().out
    assert main(["query", "2026-12-15", root]) == 0
    assert "Test Day" in capsys.readouterr().out
    assert main(["query", "2026-12-20", root]) == 0
    assert '"found": false' in capsys.readouterr().out
    assert main(["query", "not-a-date", root]) == 2
    assert "invalid date" in capsys.readouterr().err
    assert main(["query"]) == 2
    assert main(["bogus"]) == 2
    assert main([]) == 2
    assert main(["report", root]) == 0
    assert "silver_total" in capsys.readouterr().out


def test_pipeline_quarantine_deduplicates_on_rerun(tmp_path):
    import copy
    import json

    from conftest import HOLIDAY_FIXTURE, WEATHER_FIXTURE

    weather = copy.deepcopy(WEATHER_FIXTURE)
    weather["hourly"]["temperature_2m"][0] = None
    bodies = {
        "open-meteo": json.dumps(weather).encode("utf-8"),
        "bank-holidays": json.dumps(HOLIDAY_FIXTURE).encode("utf-8"),
    }

    def fetch(url):
        return next(body for marker, body in bodies.items() if marker in url)

    root = tmp_path / "data"
    first = run_pipeline(root=root, fetcher=fetch, ingested_at=MOMENT)
    second = run_pipeline(root=root, fetcher=fetch, ingested_at=MOMENT)
    assert first["rows"]["quarantine_total"] == 1
    assert second["rows"]["quarantine_total"] == 1
    assert second["rows"]["silver_total"] == 3
