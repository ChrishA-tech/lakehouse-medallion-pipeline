"""Silver quality gates, quarantine, merge and gold aggregation tests."""

import pytest

from lakehouse.errors import SchemaDriftError
from lakehouse.gold import build_gold
from lakehouse.silver import (
    merge_silver,
    transform_bank_holidays,
    transform_weather,
)


def test_clean_weather_passes_all_gates(weather_payload):
    silver, quarantine, gates, drift = transform_weather(weather_payload, "hash-a")
    assert len(silver) == 4
    assert quarantine.empty
    assert drift == []
    assert all(gate["passed"] for gate in gates)
    assert silver["bronze_hash"].unique().tolist() == ["hash-a"]


def test_bad_rows_are_quarantined_with_reasons(weather_payload):
    weather_payload["hourly"]["time"] = [
        "2026-12-15T00:00",
        "2026-12-15T00:00",
        "2026-12-15T01:00",
        "2026-12-15T02:00",
        "2026-12-15T03:00",
        "not-a-time",
        "2026-12-14T23:00",
    ]
    weather_payload["hourly"]["temperature_2m"] = [
        10.0, 10.0, None, 99.0, 9.0, 9.0, 9.0
    ]
    weather_payload["hourly"]["precipitation"] = [
        0.0, 0.0, 0.0, 0.0, -1.0, 0.0, 0.0
    ]
    silver, quarantine, gates, _ = transform_weather(weather_payload, "hash-a")
    assert len(silver) == 1
    reasons = sorted(quarantine["reason"].tolist())
    assert reasons == [
        "duplicate_timestamp",
        "non_monotonic_timestamp",
        "null_value",
        "out_of_range",
        "out_of_range",
        "unparseable_timestamp",
    ]
    failed = {gate["name"] for gate in gates if not gate["passed"]}
    assert "duplicate_check" in failed
    assert "range_check" in failed


def test_unit_mismatch_quarantines_every_row(weather_payload):
    weather_payload["hourly_units"]["temperature_2m"] = "F"
    silver, quarantine, gates, _ = transform_weather(weather_payload, "hash-a")
    assert silver.empty
    assert set(quarantine["reason"]) == {"unit_mismatch"}
    unit_gate = [gate for gate in gates if gate["name"] == "unit_check"][0]
    assert unit_gate["passed"] is False


def test_schema_drift_raises(weather_payload):
    del weather_payload["hourly"]["precipitation"]
    with pytest.raises(SchemaDriftError, match="missing keys"):
        transform_weather(weather_payload, "hash-a")


def test_schema_length_mismatch_raises(weather_payload):
    weather_payload["hourly"]["precipitation"] = [0.0]
    with pytest.raises(SchemaDriftError, match="mismatched lengths"):
        transform_weather(weather_payload, "hash-a")


def test_extra_hourly_key_is_a_drift_note(weather_payload):
    weather_payload["hourly"]["wind_speed_10m"] = [1.0, 2.0, 3.0, 4.0]
    silver, _, gates, drift = transform_weather(weather_payload, "hash-a")
    assert len(silver) == 4
    assert drift and "wind_speed_10m" in drift[0]
    assert gates[0]["passed"] is True


def test_merge_is_idempotent_and_handles_updates(weather_payload):
    silver, _, _, _ = transform_weather(weather_payload, "hash-a")
    merged, stats = merge_silver(None, silver)
    assert len(merged) == 4
    assert stats["inserted"] == 4
    again, stats = merge_silver(merged, silver)
    assert len(again) == 4
    assert stats == {"inserted": 0, "updated": 0, "unchanged": 4,
                     "late_accepted": 0}
    revised = silver.copy()
    revised.loc[0, "temperature_c"] = 10.5
    updated, stats = merge_silver(again, revised)
    assert len(updated) == 4
    assert stats["updated"] == 1
    assert stats["unchanged"] == 3


def test_merge_accepts_late_record(weather_payload):
    silver, _, _, _ = transform_weather(weather_payload, "hash-a")
    later = silver.iloc[2:].reset_index(drop=True)
    earlier = silver.iloc[:2].reset_index(drop=True)
    merged, _ = merge_silver(None, later)
    merged, stats = merge_silver(merged, earlier)
    assert len(merged) == 4
    assert stats["inserted"] == 2
    assert stats["late_accepted"] == 2


def test_bank_holiday_dimension(holiday_payload):
    frame, invalid = transform_bank_holidays(holiday_payload, "hash-b")
    assert len(frame) == 2
    assert invalid == 0
    holiday_payload["england-and-wales"]["events"].append(
        {"title": "Duplicate", "date": "2026-12-15"}
    )
    holiday_payload["england-and-wales"]["events"].append({"title": "Broken"})
    frame, invalid = transform_bank_holidays(holiday_payload, "hash-b")
    assert len(frame) == 2
    assert invalid == 2


def test_bank_holiday_schema_drift_raises():
    with pytest.raises(SchemaDriftError, match="england-and-wales"):
        transform_bank_holidays({}, "hash-b")


def test_gold_daily_aggregation_with_lineage(weather_payload, holiday_payload):
    silver, _, _, _ = transform_weather(weather_payload, "hash-a")
    holidays, _ = transform_bank_holidays(holiday_payload, "hash-b")
    gold = build_gold(silver, holidays)
    assert gold["date"].tolist() == ["2026-12-15", "2026-12-16"]
    first = gold.iloc[0]
    assert first["hours"] == 3
    assert first["temperature_min_c"] == 10.0
    assert first["temperature_max_c"] == 12.0
    assert first["temperature_mean_c"] == 11.0
    assert first["precipitation_total_mm"] == 2.0
    assert bool(first["is_bank_holiday"]) is True
    assert first["bank_holiday_title"] == "Test Day"
    assert first["bronze_hashes"] == "hash-a"
    assert bool(gold.iloc[1]["is_bank_holiday"]) is False


def test_gold_of_empty_silver_is_empty(weather_payload):
    weather_payload["hourly_units"]["precipitation"] = "inches"
    silver, _, _, _ = transform_weather(weather_payload, "hash-a")
    assert build_gold(silver, None).empty
