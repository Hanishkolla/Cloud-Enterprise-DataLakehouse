# Lakehouse design (Milestone 4)

```
ingestion JSONL (M3)  ->  Bronze (raw)  ->  Silver (clean)  ->  Gold (star schema)
                                    \             \
                                     quarantine    gold/orphans
```

All tables are standard **Delta Lake** tables under one root (`--lake-dir`, default `data/lake`):

| Path | Purpose |
|---|---|
| `bronze/<entity>` | Original record as JSON + ingestion metadata. Append-only, partitioned by `_ingest_date`. |
| `silver/<entity>` | Typed, cleaned, deduplicated, one row per business key. |
| `quarantine/<entity>` | Rejected records: reason codes + untouched original payload. |
| `gold/dim_*`, `gold/fact_*` | Star schema. `gold/orphans` lists child facts with no parent order. |
| `_meta/*` | `layer_runs`, `rule_hits`, `schema_drift`, `watermarks`, `table_snapshots` (all queryable). |

## Engine decision (and what is *not* verified)

* **Delta Lake via `deltalake` (delta-rs) + DuckDB SQL.** Real Delta transactions, MERGE,
  time travel, schema evolution and idempotent commits, with no JVM; transforms are plain SQL.
  Tables use Delta protocol reader v1 / writer v2, so Spark can read them.
* **PySpark is Milestone 5.** I could not verify Spark+Delta in the build sandbox (Delta jars come
  from Maven Central, which was unreachable). Milestone 5 therefore starts by reading these tables
  with Spark on a machine with internet access; that compatibility is expected, not yet demonstrated.
* DuckDB reads Delta through its native Parquet scanner over the snapshot's active files
  (`delta_io.register`). Scanning through a PyArrow dataset failed on string filters after MERGE
  (delta-rs writes `string_view` into Parquet metadata) - found by a test, fixed, documented in code.

## Bronze

`bronze.load_source` streams each JSONL file into **one atomic Delta commit** that also carries an
idempotency marker (`bronze_load:<source>:<file>` as a Delta transaction id). Re-running, or retrying
after a crash, can never double-load a file. Columns: `_source, _record_key, _run_id, _ingested_at,
_source_file, _source_line, _bronze_loaded_at, _ingest_date, _payload`. Because the payload is a JSON
string, source schema changes never break Bronze.

## Silver

Contracts are **data** in `lakehouse/silver_specs.py` (full list: [SILVER_RULES.md](SILVER_RULES.md)).
Per entity: parse JSON fields -> clean/type -> evaluate REJECT and WARN rules -> quarantine rejects ->
latest *valid* version per key -> Delta MERGE.

Conventions: timestamps normalised to UTC; slash/dash dates are read **day-first**; `Rs. 1,234.50`
style amounts are repaired; unparseable values become NULL and are then judged by explicit rules
(parsing never throws). City/state are canonicalised against `reference_data.py`; a known city
overrides an inconsistent state (flagged `STATE_CORRECTED`).

Accounting identity, checked by `reconcile` and the run log: every Bronze row in a window is exactly
one of **rejected**, **superseded duplicate**, or **applied**.

Semantics worth knowing:
* *Last known good*: if a key's newest version is invalid, Silver keeps the previous valid version and
  the invalid one goes to quarantine.
* *Incremental*: only Bronze rows with `_bronze_loaded_at` after the stored watermark are read; the
  watermark advances only after Silver **and** quarantine writes succeed. Writes are MERGEs, so a retry is safe.
* *Schema drift*: new source columns are logged (`schema_drift`) and preserved in `_extra_fields`;
  columns absent from every row are logged as `MISSING_COLUMN` and the rows fail their MISSING_* rules.
  Adding a column to a Silver spec evolves the Delta schema (`merge_schema`) without losing rows.

## Gold

| Table | Grain / type | Notes |
|---|---|---|
| `dim_date` | one row per day 2020-2030 | India fiscal year (Apr-Mar), `date_key = yyyymmdd` |
| `dim_location` | city+state | **SCD1**; `-1` unknown member |
| `dim_customers` | customer version | **SCD2**: city, state, region, segment, active; **SCD1**: name, email, phone, signup date |
| `dim_products` | product version | **SCD2**: category, price, cost, active; **SCD1**: name, SKU |
| `fact_orders` | order | partition `order_year_month`; point-in-time customer/product keys; `est_cogs`, `est_gross_profit` |
| `fact_payments` | payment | partition `payment_year_month`; `amount_variance` vs order |
| `fact_deliveries` | shipment | partition `shipped_year_month`; `delivery_delay_days`, `is_late`, consistency flags |
| `fact_returns` | return | partition `return_year`; `refund_ratio`, timeline flag |

SCD2 rows have `effective_from`/`effective_to` (half-open; `9999-12-31` = current), `is_current`,
`version_number`, `row_hash`. First versions start at `1900-01-01` so any historical fact resolves.
Facts join to the version effective at the event time and **keep that key** (late dimension changes
do not restate history; use `--full-refresh`). SCD2 steps are ordered (Type-1 update, expire, append) and
a crash between steps is repaired by the next run (tested).

Child facts without a resolvable order are written to `gold/orphans` with reason
`PARENT_NOT_FOUND` or `PARENT_QUARANTINED` (children of orders rejected in Silver) and retried every run,
so a late-arriving order resolves them (tested). Orders with an unknown customer/product use dimension key `-1`.

## Commands

```bash
pip install -r lakehouse/requirements.txt -r backend/requirements.txt
python -m datasets.generator.generate --output data/clean --orders 100000
python -m datasets.generator.inject_defects --source data/clean --output data/dirty --rate 0.004
python -m lakehouse.cli run --dataset data/dirty          # ingest + bronze + silver + gold + reconcile
python -m lakehouse.cli reconcile                          # 55 structural checks, exit code 1 on failure
python -m lakehouse.cli history --table silver/orders      # Delta transaction history
python -m lakehouse.cli optimize                           # compact small files
python -m lakehouse.cli gold --full-refresh --as-of 2026-06-01T00:00:00+00:00
```

Example (DuckDB, reading Gold directly):
```sql
SELECT l.region, d.fiscal_year, count(*) AS orders, sum(f.net_amount) AS revenue
FROM fact_orders f
JOIN dim_location l ON l.location_key = f.ship_location_key
JOIN dim_date d ON d.date_key = f.date_key
WHERE NOT f.is_cancelled GROUP BY ALL ORDER BY revenue DESC;
```

## Limitations

* Single-writer assumption: local-filesystem Delta has no multi-writer coordination. S3/ADLS locking is Milestone 15.
* Storage is the local filesystem; MinIO/S3/ADLS paths are not exercised yet.
* Ingestion state commits per batch, so a crash can re-ingest at most one batch (at-least-once); Silver deduplicates.
* Schema drift detects columns absent from *all* rows in a window, not partially-missing columns.
* Gold has the four facts and dimensions required by the brief; inventory and reviews stop at Silver for now.
* Late-arriving dimension versions do not restate existing facts (by design, see above).
