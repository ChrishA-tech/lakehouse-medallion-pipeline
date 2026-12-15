"""Silver layer: typed, deduplicated, validated records.

Schema enforcement runs before any row is trusted. Structural drift
(missing arrays, mismatched lengths, missing units) raises
SchemaDriftError. Row level quality failures are quarantined with a
reason instead of being silently dropped or silently accepted.
"""

import math
from datetime import datetime

import pandas as pd

from .errors import SchemaDriftError
from .storage import empty_frame

SCHEMA_VERSION = "weather-hourly-v1"
HOLIDAY_SCHEMA_VERSION = "govuk-bank-holidays-v1"
EXPECTED_HOURLY_KEYS = {"time", "temperature_2m", "precipitation"}
EXPECTED_UNITS = {"temperature_2m": "\u00b0C", "precipitation": "mm"}
TEMPERATURE_RANGE = (-60.0, 60.0)
PRECIPITATION_RANGE = (0.0, 500.0)

SILVER_COLUMNS = {
    "timestamp": "datetime64[ns]",
    "date": "object",
    "temperature_c": "float64",
    "precipitation_mm": "float64",
    "bronze_hash": "object",
}
QUARANTINE_COLUMNS = {
    "timestamp_text": "object",
    "temperature_raw": "object",
    "precipitation_raw": "object",
    "reason": "object",
    "bronze_hash": "object",
}
HOLIDAY_COLUMNS = {
    "date": "object",
    "title": "object",
    "notes": "object",
    "bunting": "bool",
    "bronze_hash": "object",
}


def check_weather_schema(payload):
    """Return a list of non-fatal drift notes, or raise SchemaDriftError."""
    if not isinstance(payload, dict):
        raise SchemaDriftError("weather payload is not a JSON object")
    hourly = payload.get("hourly")
    units = payload.get("hourly_units")
    if not isinstance(hourly, dict):
        raise SchemaDriftError("weather payload is missing the hourly object")
    if not isinstance(units, dict):
        raise SchemaDriftError("weather payload is missing hourly_units")
    missing = EXPECTED_HOURLY_KEYS - set(hourly)
    if missing:
        raise SchemaDriftError(
            f"weather hourly schema drift, missing keys: {sorted(missing)}"
        )
    lengths = {key: len(hourly[key]) for key in EXPECTED_HOURLY_KEYS}
    if len(set(lengths.values())) != 1:
        raise SchemaDriftError(
            f"weather hourly arrays have mismatched lengths: {lengths}"
        )
    missing_units = set(EXPECTED_UNITS) - set(units)
    if missing_units:
        raise SchemaDriftError(
            f"weather hourly_units drift, missing keys: {sorted(missing_units)}"
        )
    drift_notes = []
    extra = set(hourly) - EXPECTED_HOURLY_KEYS
    if extra:
        drift_notes.append(f"extra hourly keys ignored: {sorted(extra)}")
    return drift_notes


def _is_number(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def transform_weather(payload, bronze_hash):
    """Validate hourly weather rows into silver and quarantine frames.

    Returns (silver_frame, quarantine_frame, gates, drift_notes) where
    gates is a list of dicts with name, passed and detail.
    """
    drift_notes = check_weather_schema(payload)
    hourly = payload["hourly"]
    units = payload["hourly_units"]
    unit_problems = [
        f"{key} unit is {units[key]!r}, expected {expected!r}"
        for key, expected in EXPECTED_UNITS.items()
        if units[key] != expected
    ]

    clean_rows = []
    quarantine_rows = []
    seen_timestamps = set()
    previous = None
    counts = {
        "null_value": 0,
        "out_of_range": 0,
        "duplicate_timestamp": 0,
        "non_monotonic_timestamp": 0,
        "unparseable_timestamp": 0,
        "unit_mismatch": 0,
    }

    def quarantine(index, reason):
        counts[reason] += 1
        quarantine_rows.append(
            {
                "timestamp_text": str(hourly["time"][index]),
                "temperature_raw": str(hourly["temperature_2m"][index]),
                "precipitation_raw": str(hourly["precipitation"][index]),
                "reason": reason,
                "bronze_hash": bronze_hash,
            }
        )

    for index in range(len(hourly["time"])):
        raw_time = hourly["time"][index]
        temperature = hourly["temperature_2m"][index]
        precipitation = hourly["precipitation"][index]
        if unit_problems:
            quarantine(index, "unit_mismatch")
            continue
        try:
            moment = datetime.fromisoformat(str(raw_time))
        except ValueError:
            quarantine(index, "unparseable_timestamp")
            continue
        if moment in seen_timestamps:
            quarantine(index, "duplicate_timestamp")
            continue
        if previous is not None and moment < previous:
            quarantine(index, "non_monotonic_timestamp")
            continue
        if not _is_number(temperature) or not _is_number(precipitation):
            quarantine(index, "null_value")
            continue
        if not TEMPERATURE_RANGE[0] <= temperature <= TEMPERATURE_RANGE[1]:
            quarantine(index, "out_of_range")
            continue
        if not PRECIPITATION_RANGE[0] <= precipitation <= PRECIPITATION_RANGE[1]:
            quarantine(index, "out_of_range")
            continue
        seen_timestamps.add(moment)
        previous = moment
        clean_rows.append(
            {
                "timestamp": moment,
                "date": moment.date().isoformat(),
                "temperature_c": float(temperature),
                "precipitation_mm": float(precipitation),
                "bronze_hash": bronze_hash,
            }
        )

    silver = (
        pd.DataFrame(clean_rows, columns=list(SILVER_COLUMNS))
        if clean_rows
        else empty_frame(SILVER_COLUMNS)
    )
    if clean_rows:
        silver["timestamp"] = pd.to_datetime(silver["timestamp"])
    quarantine_frame = (
        pd.DataFrame(quarantine_rows, columns=list(QUARANTINE_COLUMNS))
        if quarantine_rows
        else empty_frame(QUARANTINE_COLUMNS)
    )
    total = len(hourly["time"])
    gates = [
        {
            "name": "schema_enforcement",
            "passed": True,
            "detail": "; ".join(drift_notes) if drift_notes else "schema as expected",
        },
        {
            "name": "unit_check",
            "passed": not unit_problems,
            "detail": "; ".join(unit_problems) if unit_problems else "units as expected",
        },
        {
            "name": "null_check",
            "passed": counts["null_value"] == 0,
            "detail": f"{counts['null_value']} rows with null or non-numeric values",
        },
        {
            "name": "range_check",
            "passed": counts["out_of_range"] == 0,
            "detail": (
                f"{counts['out_of_range']} rows outside temperature "
                f"{TEMPERATURE_RANGE} C or precipitation {PRECIPITATION_RANGE} mm"
            ),
        },
        {
            "name": "timestamp_monotonicity",
            "passed": counts["non_monotonic_timestamp"] == 0
            and counts["unparseable_timestamp"] == 0,
            "detail": (
                f"{counts['non_monotonic_timestamp']} non-monotonic, "
                f"{counts['unparseable_timestamp']} unparseable timestamps"
            ),
        },
        {
            "name": "duplicate_check",
            "passed": counts["duplicate_timestamp"] == 0,
            "detail": f"{counts['duplicate_timestamp']} duplicate timestamps",
        },
        {
            "name": "completeness",
            "passed": len(clean_rows) + len(quarantine_rows) == total,
            "detail": f"{len(clean_rows)} clean plus {len(quarantine_rows)} "
            f"quarantined of {total} source rows",
        },
    ]
    return silver, quarantine_frame, gates, drift_notes


def merge_silver(existing, incoming):
    """Upsert incoming silver rows by timestamp.

    Re-running the same fetch window is idempotent: identical rows are
    counted as unchanged and the merged row count does not grow. A
    revised forecast value for an existing timestamp replaces the old
    value and is counted as updated. A new timestamp earlier than the
    existing maximum is a late record and is counted as late_accepted.
    Returns (merged_frame, stats).
    """
    stats = {"inserted": 0, "updated": 0, "unchanged": 0, "late_accepted": 0}
    if existing is None or existing.empty:
        stats["inserted"] = len(incoming)
        merged = incoming.sort_values("timestamp").reset_index(drop=True)
        return merged, stats
    existing_max = existing["timestamp"].max()
    by_timestamp = {row.timestamp: row for row in existing.itertuples()}
    for row in incoming.itertuples():
        current = by_timestamp.get(row.timestamp)
        if current is None:
            stats["inserted"] += 1
            if row.timestamp < existing_max:
                stats["late_accepted"] += 1
            by_timestamp[row.timestamp] = row
        elif (
            current.temperature_c == row.temperature_c
            and current.precipitation_mm == row.precipitation_mm
        ):
            stats["unchanged"] += 1
        else:
            stats["updated"] += 1
            by_timestamp[row.timestamp] = row
    records = [
        {
            "timestamp": row.timestamp,
            "date": row.date,
            "temperature_c": row.temperature_c,
            "precipitation_mm": row.precipitation_mm,
            "bronze_hash": row.bronze_hash,
        }
        for row in by_timestamp.values()
    ]
    merged = pd.DataFrame(records, columns=list(SILVER_COLUMNS))
    merged["timestamp"] = pd.to_datetime(merged["timestamp"])
    merged = merged.sort_values("timestamp").reset_index(drop=True)
    return merged, stats


def transform_bank_holidays(payload, bronze_hash):
    """Build the England and Wales bank holiday dimension table.

    Returns (frame, invalid_count). Invalid or duplicate events are
    counted and excluded, never invented or repaired.
    """
    if not isinstance(payload, dict) or "england-and-wales" not in payload:
        raise SchemaDriftError("bank holiday payload is missing england-and-wales")
    events = payload["england-and-wales"].get("events")
    if not isinstance(events, list):
        raise SchemaDriftError("bank holiday payload events is not a list")
    rows = []
    seen_dates = set()
    invalid = 0
    for event in events:
        try:
            day = datetime.fromisoformat(str(event["date"])).date()
            title = str(event["title"]).strip()
            if not title or day.isoformat() in seen_dates:
                raise ValueError("empty title or duplicate date")
        except (KeyError, TypeError, ValueError):
            invalid += 1
            continue
        seen_dates.add(day.isoformat())
        rows.append(
            {
                "date": day.isoformat(),
                "title": title,
                "notes": str(event.get("notes", "")),
                "bunting": bool(event.get("bunting", False)),
                "bronze_hash": bronze_hash,
            }
        )
    frame = (
        pd.DataFrame(rows, columns=list(HOLIDAY_COLUMNS))
        if rows
        else empty_frame(HOLIDAY_COLUMNS)
    )
    frame = frame.sort_values("date").reset_index(drop=True)
    return frame, invalid
