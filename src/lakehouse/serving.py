"""Serving layer: DuckDB queries over the gold Delta table.

DuckDB queries the pyarrow table read from Delta storage. Invalid
input raises ServingError with a plain explanation.
"""

import re
from datetime import datetime
from pathlib import Path

import duckdb

from .errors import ServingError
from .storage import read_arrow

DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def validate_date(text):
    """Validate a YYYY-MM-DD date string and return it unchanged."""
    if not isinstance(text, str) or not DATE_PATTERN.match(text):
        raise ServingError(
            f"invalid date {text!r}: expected YYYY-MM-DD, for example 2026-12-15"
        )
    try:
        datetime.strptime(text, "%Y-%m-%d")
    except ValueError:
        raise ServingError(f"invalid date {text!r}: not a real calendar date")
    return text


def _gold_arrow(root):
    path = Path(root) / "gold" / "weather_daily"
    table = read_arrow(path)
    if table is None:
        raise ServingError(
            f"gold table not found under {path}: run the pipeline first"
        )
    return table


def query_daily(root, date_text):
    """Return the gold row for one date as a dict, or None if absent."""
    date_text = validate_date(date_text)
    connection = duckdb.connect()
    try:
        connection.register("gold", _gold_arrow(root))
        rows = connection.execute(
            "SELECT date, hours, temperature_min_c, temperature_max_c, "
            "temperature_mean_c, precipitation_total_mm, is_bank_holiday, "
            "bank_holiday_title, bronze_hashes FROM gold WHERE date = ?",
            [date_text],
        ).fetchall()
        columns = [item[0] for item in connection.description]
    finally:
        connection.close()
    if not rows:
        return None
    return dict(zip(columns, rows[0]))


def query_summary(root):
    """Return every gold daily row, oldest first, as a list of dicts."""
    connection = duckdb.connect()
    try:
        connection.register("gold", _gold_arrow(root))
        rows = connection.execute(
            "SELECT date, hours, temperature_min_c, temperature_max_c, "
            "temperature_mean_c, precipitation_total_mm, is_bank_holiday, "
            "bank_holiday_title, bronze_hashes FROM gold ORDER BY date"
        ).fetchall()
        columns = [item[0] for item in connection.description]
    finally:
        connection.close()
    return [dict(zip(columns, row)) for row in rows]
