# Lakehouse Medallion Pipeline

A medallion architecture data pipeline (bronze, silver, gold) with
schema enforcement, data quality gates, quarantine, lineage and a
serving query layer, built on live public data.

## Live data only

| Item | Detail |
|---|---|
| Weather source | Open-Meteo forecast API, hourly temperature and precipitation for latitude 53.41, longitude -2.98 (Liverpool area), 2 forecast days, no key |
| Dimension source | GOV.UK bank holidays API, England and Wales events |
| Retrieval | Fetched live at run time, ingestion timestamp and payload hash recorded in bronze and in every run report |
| Fallback | None. If a live fetch fails after bounded retries, the run fails loudly |

No synthetic or generated readings anywhere. Unit test fixtures are
tiny, test-only and never presented as project data.

## Warehouse: dbt, Snowflake target and Teradata SQL

**Question:** where in the UK does a cold year cost the most to heat? The `warehouse/` project turns a year of hourly weather for five cities into heating degree days, the standard measure of heating demand (degrees below 15.5 C, summed over days).

```text
Open-Meteo archive + GOV.UK bank holidays   (warehouse/load.py, live)
  -> raw tables, append only
  -> staging: typed, range checked, newest load wins
  -> fct_weather_daily: incremental, rereads the last 10 days for revisions
  -> mart_city_month: monthly demand, change on the month before, rank
```

Live run on 27 Dec 2026, 2025-12-21 to 2026-12-20:

| City | Heating degree days | Mean temperature (C) | Rain (mm) |
|---|---:|---:|---:|
| Edinburgh | 2,100 | 10.0 | 840 |
| Belfast | 1,841 | 10.9 | 1,170 |
| Liverpool | 1,769 | 11.5 | 986 |
| Cardiff | 1,602 | 12.3 | 1,303 |
| London | 1,512 | 13.2 | 684 |

| Check | Result |
|---|---|
| Hourly readings loaded | 43,800, then loaded again to prove a rerun is safe |
| Raw rows / daily rows after both loads | 87,600 / 1,825 |
| Incomplete days, rejected readings | 0, 0 |
| dbt build | 19 of 19 steps passed, both times |
| Incremental run against a full rebuild | identical rows (tested on fixtures) |

**What has and has not been run:**

| Platform | Status |
|---|---|
| DuckDB | Runs on live data in CI on every push |
| Snowflake | The same models build through the dbt Snowflake adapter on a local emulator (fakesnow) in CI. **Not run on a Snowflake account** |
| Teradata | `warehouse/teradata/` holds tables, a BTEQ load and the same logic with `QUALIFY`. Tests parse it as Teradata SQL, translate it to DuckDB and check it gives the same numbers as dbt. **Not run on a Teradata system**, and the BTEQ script is not tested |

```bash
pip install -r requirements-warehouse.txt
python warehouse/load.py
dbt build --project-dir warehouse --profiles-dir warehouse
python warehouse/report.py
# with an account: set SNOWFLAKE_ACCOUNT, _USER, _PASSWORD, _ROLE, _WAREHOUSE and _DATABASE, then add --target snowflake
```

Weather data by [Open-Meteo](https://open-meteo.com/) (CC BY 4.0). Each city is one point, so this shows differences between places, not a full picture of a city.

## Storage format choice

Silver and gold are Delta Lake tables written locally through the
deltalake Python package (delta-rs), partitioned by date, each with
its own transaction log. Serving queries run in DuckDB over the gold
table. This choice was verified end to end before building on it:
deltalake 1.7.0, duckdb 2.0.1, pyarrow 26.0.1 and pandas 3.1.2
installed cleanly in a Python 3.12.3 virtual environment and wrote,
read back and queried a partitioned Delta table.

Scope, stated plainly: this is a local pipeline using the open Delta
Lake table format through the deltalake package. It does not use a
managed lakehouse platform or a distributed query engine, and no such
platform experience is claimed.

## Architecture

```text
Live sources: Open-Meteo forecast API, GOV.UK bank holidays API
  |
  v
Bronze: raw JSON, immutable, hash named, manifest per payload
  |
  v
Silver: typed, deduplicated, validated Delta tables, plus
        quarantine table and bank holiday dimension
  |
  v
Gold: one row per date, aggregates, bank holiday flag,
      bronze lineage hashes
  |
  v
Serving CLI with DuckDB queries and validated input,
plus a JSON run report
```

- Bronze: raw payloads landed immutably under their SHA-256 hash,
  partitioned by source and ingestion date, with a manifest holding
  source URL, ingestion timestamp, schema version and byte count.
  Re-landing identical bytes is a no-op. Reads verify the hash, so a
  corrupted bronze file raises an error instead of being trusted.
- Silver: schema enforcement first (missing hourly keys, mismatched
  array lengths or missing units raise a schema drift error; extra
  keys are recorded as drift notes). Row level quality gates cover
  unit checks, nulls, value ranges, timestamp monotonicity and
  duplicates. Failing rows go to a quarantine Delta table with the
  reason. Clean rows merge by timestamp: identical rows are
  unchanged, revised forecast values are updated, new earlier
  timestamps are accepted as late records.
- Gold: one aggregated row per date (hours, temperature minimum,
  maximum and mean, precipitation total), joined to the bank holiday
  dimension, carrying the bronze payload hashes behind its silver
  rows as lineage. Gold is recomputed from silver on every run.
- Serving: a CLI with run, summary, query and report commands.
  Queries run in DuckDB with a bound parameter. Invalid dates and
  unknown commands exit with code 2 and a plain explanation.
- Run report: JSON with rows per layer, quarantine counts, quality
  gate results, merge statistics, freshness timestamps, Delta table
  versions and bronze provenance, saved under data/reports.

## Verified live results, 15 Dec 2026

Two consecutive live runs at 13:51 UTC on 15 Dec 2026.

| Measure | Run 1 | Run 2 |
|---|---:|---:|
| Silver rows incoming | 48 | 48 |
| Silver rows total | 48 | 48 |
| Merge inserted | 48 | 0 |
| Merge updated | 0 | 0 |
| Merge unchanged | 0 | 48 |
| Quarantined rows | 0 | 0 |
| Bank holiday dimension rows | 75 | 75 |
| Gold daily rows | 2 | 2 |
| Quality gates passed | 7 of 7 | 7 of 7 |

Idempotency is proven by run 2: the same fetch window produced no
new silver or gold rows, all 48 rows counted as unchanged, and the
gold output was identical.

Gold output from those runs:

| Date | Hours | Temp min C | Temp max C | Temp mean C | Precipitation total mm | Bank holiday |
|---|---:|---:|---:|---:|---:|---|
| 2026-12-15 | 24 | 10.1 | 14.0 | 12.6375 | 14.0 | No |
| 2026-12-16 | 24 | 6.7 | 10.1 | 8.1042 | 10.9 | No |

Freshness: silver timestamps run from 2026-12-15T00:00 to
2026-12-16T23:00 as returned by the API. The bank holiday dimension
holds 75 England and Wales events from 2021-01-01 to 2029-12-26, so
neither gold date is a bank holiday; the next one, 2026-12-25, sits
outside the 2 day forecast window. Weather values are forecasts and
move between runs. Re-run the pipeline for current numbers.

| Check | Result |
|---|---|
| Tests | 26 passed |
| Coverage | 93 percent, branch coverage over src/lakehouse |
| CLI smoke | summary and query returned the gold rows above; an invalid date exited with code 2 and a clear message; a valid date with no gold row returned found false |

## Run

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
PYTHONPATH=src .venv/bin/python -m lakehouse run data
PYTHONPATH=src .venv/bin/python -m lakehouse summary data
PYTHONPATH=src .venv/bin/python -m lakehouse query 2026-12-15 data
PYTHONPATH=src .venv/bin/python -m lakehouse report data
PYTHONPATH=src .venv/bin/python -m coverage run -m pytest
.venv/bin/python -m coverage report
```

Generated data lands in data/ and is gitignored. The data root can
also be set with the LAKEHOUSE_DATA_ROOT environment variable.

## Error handling

- Live fetch: 15 second timeout, up to 3 attempts with growing
  backoff for timeouts, connection errors and retryable HTTP
  statuses (429 and 5xx). Other HTTP errors fail immediately.
  Malformed JSON raises a typed error naming the URL.
- Schema changes: missing keys, mismatched array lengths and missing
  units raise a schema drift error before any row is written. A unit
  change quarantines every row with reason unit_mismatch and fails
  the unit gate, rather than mixing units into silver.
- Corrupted bronze: hash verification on landing and reading raises
  a corruption error naming expected and actual hashes.
- Invalid serving input: dates must be real YYYY-MM-DD calendar
  dates, checked before any query runs.

## Error analysis

Findings from the live runs on 15 Dec 2026, stated as observed:

- The weather payload hash changed between the two runs (1,675 bytes
  then 1,676 bytes) even though every hourly value was identical,
  because the payload carries a generation time field that changes
  per request. Bronze therefore accumulated a second weather payload,
  while the bank holiday payload was byte identical and correctly
  recognised as already landed. The lesson: payload hash is
  provenance, not change detection, for this source. Row level merge
  is what delivered idempotency, counting 48 unchanged rows. Hashing
  a canonical form of the hourly arrays would be the fix if bronze
  deduplication mattered at scale.
- Delta table versions incremented on run 2 (version 0 to 1) even
  though no row changed, because silver and gold are rewritten on
  each run. Table version is therefore not a row change signal here;
  the merge statistics in the run report are.
- Gold lineage keeps the bronze hash of the run that first supplied
  each unchanged row. A revised forecast value would move that row
  to the newer bronze hash and count as updated, which the tests
  cover, but the live runs had no revisions to observe.
- Quarantine held 0 rows and all 7 gates passed on live data, so the
  quarantine path is proven by unit tests with test-only fixtures,
  not by live failures. That distinction is kept explicit.
- Silver timestamps are stored as returned by the API, which
  reported timezone GMT with zero UTC offset for this December
  window. No timezone conversion is applied, and the date partition
  is the API date. A summer window or a different location would
  need the offset handled deliberately rather than assumed.

## Limitations

- One location and a 2 day forecast window. The merge, quarantine
  and lineage logic is written to generalise, but throughput at
  larger scale is unmeasured.
- Forecast values, not observations. Gold aggregates describe the
  forecast as fetched, and later runs can revise them.
- Silver and gold are rewritten in full on each run. That is simple
  and correct at this size; incremental merge writes would be the
  next step for larger tables.
- The serving layer is a CLI, not an HTTP API, and DuckDB queries
  the gold table in process.

## Licence

MIT. See LICENSE.
