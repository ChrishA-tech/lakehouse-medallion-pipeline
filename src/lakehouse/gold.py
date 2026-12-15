"""Gold layer: aggregated daily serving tables with lineage.

Gold is recomputed from silver on every run, so re-running the same
window produces the same gold rows. Each gold row carries the bronze
payload hashes its silver rows came from.
"""

import pandas as pd

from .storage import empty_frame

GOLD_COLUMNS = {
    "date": "object",
    "hours": "int64",
    "temperature_min_c": "float64",
    "temperature_max_c": "float64",
    "temperature_mean_c": "float64",
    "precipitation_total_mm": "float64",
    "is_bank_holiday": "bool",
    "bank_holiday_title": "object",
    "bronze_hashes": "object",
}


def build_gold(silver, holidays):
    """Aggregate silver hourly rows to one gold row per date."""
    if silver is None or silver.empty:
        return empty_frame(GOLD_COLUMNS)
    holiday_titles = {}
    if holidays is not None and not holidays.empty:
        holiday_titles = dict(zip(holidays["date"], holidays["title"]))
    rows = []
    for date, group in silver.groupby("date", sort=True):
        rows.append(
            {
                "date": date,
                "hours": int(len(group)),
                "temperature_min_c": float(group["temperature_c"].min()),
                "temperature_max_c": float(group["temperature_c"].max()),
                "temperature_mean_c": round(float(group["temperature_c"].mean()), 4),
                "precipitation_total_mm": round(
                    float(group["precipitation_mm"].sum()), 4
                ),
                "is_bank_holiday": date in holiday_titles,
                "bank_holiday_title": holiday_titles.get(date, ""),
                "bronze_hashes": ",".join(sorted(group["bronze_hash"].unique())),
            }
        )
    return pd.DataFrame(rows, columns=list(GOLD_COLUMNS))
