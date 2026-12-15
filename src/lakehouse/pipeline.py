"""End to end pipeline: live fetch, bronze, silver, gold, run report."""

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from .bronze import land_bronze, verify_bronze
from .fetch import fetch_bytes, parse_json
from .gold import build_gold
from .silver import (
    HOLIDAY_SCHEMA_VERSION,
    SCHEMA_VERSION,
    merge_silver,
    transform_bank_holidays,
    transform_weather,
)
from .storage import read_table, write_table

WEATHER_URL = (
    "https://api.open-meteo.com/v1/forecast?latitude=53.41&longitude=-2.98"
    "&hourly=temperature_2m,precipitation&forecast_days=2"
)
BANK_HOLIDAYS_URL = "https://www.gov.uk/bank-holidays.json"
LOCATION_LABEL = "Liverpool area, latitude 53.41, longitude -2.98"


def run_pipeline(root="data", fetcher=None, ingested_at=None):
    """Run the full medallion pipeline and return the run report dict.

    The fetcher is injectable for tests. In normal use it fetches both
    live sources at run time and any failure aborts the run loudly.
    """
    fetch = fetcher or fetch_bytes
    moment = ingested_at or datetime.now(timezone.utc)
    root_path = Path(root)

    weather_body = fetch(WEATHER_URL)
    weather_bronze = land_bronze(
        weather_body, "open_meteo_weather", WEATHER_URL, root_path,
        SCHEMA_VERSION, ingested_at=moment,
    )
    verify_bronze(weather_bronze.payload_path, weather_bronze.payload_hash)
    weather_payload = parse_json(weather_body, WEATHER_URL)

    holiday_body = fetch(BANK_HOLIDAYS_URL)
    holiday_bronze = land_bronze(
        holiday_body, "govuk_bank_holidays", BANK_HOLIDAYS_URL, root_path,
        HOLIDAY_SCHEMA_VERSION, ingested_at=moment,
    )
    verify_bronze(holiday_bronze.payload_path, holiday_bronze.payload_hash)
    holiday_payload = parse_json(holiday_body, BANK_HOLIDAYS_URL)

    incoming, quarantine, gates, drift_notes = transform_weather(
        weather_payload, weather_bronze.payload_hash
    )
    holidays, invalid_holidays = transform_bank_holidays(
        holiday_payload, holiday_bronze.payload_hash
    )

    silver_path = root_path / "silver" / "weather_hourly"
    existing = read_table(silver_path)
    silver, merge_stats = merge_silver(existing, incoming)
    silver_version = write_table(silver, silver_path, partition_by=["date"])

    quarantine_path = root_path / "silver" / "weather_quarantine"
    existing_quarantine = read_table(quarantine_path)
    if existing_quarantine is not None and not existing_quarantine.empty:
        combined = pd.concat(
            [existing_quarantine, quarantine], ignore_index=True
        )
        quarantine_all = combined.drop_duplicates().reset_index(drop=True)
    else:
        quarantine_all = quarantine
    quarantine_version = write_table(quarantine_all, quarantine_path)

    holiday_path = root_path / "silver" / "bank_holiday_dim"
    holiday_version = write_table(holidays, holiday_path)

    gold = build_gold(silver, holidays)
    gold_path = root_path / "gold" / "weather_daily"
    gold_version = write_table(gold, gold_path, partition_by=["date"])

    latest = silver["timestamp"].max() if not silver.empty else None
    earliest = silver["timestamp"].min() if not silver.empty else None
    report = {
        "run_at_utc": moment.astimezone(timezone.utc).isoformat(),
        "location": LOCATION_LABEL,
        "sources": [
            {
                "name": "Open-Meteo forecast API",
                "url": WEATHER_URL,
                "bronze": weather_bronze.as_dict(),
            },
            {
                "name": "GOV.UK bank holidays API",
                "url": BANK_HOLIDAYS_URL,
                "bronze": holiday_bronze.as_dict(),
            },
        ],
        "rows": {
            "bronze_payloads_landed": 2,
            "silver_incoming": int(len(incoming)),
            "silver_total": int(len(silver)),
            "quarantine_this_run": int(len(quarantine)),
            "quarantine_total": int(len(quarantine_all)),
            "bank_holiday_dim": int(len(holidays)),
            "bank_holiday_invalid": int(invalid_holidays),
            "gold_daily": int(len(gold)),
        },
        "merge": merge_stats,
        "quality_gates": gates,
        "schema_drift_notes": drift_notes,
        "freshness": {
            "earliest_silver_timestamp": (
                earliest.isoformat() if earliest is not None else None
            ),
            "latest_silver_timestamp": (
                latest.isoformat() if latest is not None else None
            ),
            "ingested_at_utc": moment.astimezone(timezone.utc).isoformat(),
        },
        "delta_versions": {
            "silver_weather_hourly": silver_version,
            "silver_weather_quarantine": quarantine_version,
            "silver_bank_holiday_dim": holiday_version,
            "gold_weather_daily": gold_version,
        },
        "gold_preview": gold.to_dict("records") if not gold.empty else [],
    }
    reports_dir = root_path / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    stamp = moment.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    report_path = reports_dir / f"run-{stamp}.json"
    report_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    report["report_path"] = str(report_path)
    return report
