# Milestone 4 completion record - Bronze, Silver and Gold lakehouse

## What was implemented
* `lakehouse/` package: Bronze loader (idempotent Delta commits), declarative Silver contracts for all 8 entities
  (clean, validate, dedupe, quarantine, schema-drift log), Gold star schema (`dim_date`, `dim_location` SCD1,
  `dim_customers`/`dim_products` SCD2 with SCD1 attributes, `fact_orders/payments/deliveries/returns`),
  orphan handling, run log, rule-hit statistics, watermarks, table snapshots, reconciliation checks, CLI.
* `datasets/generator/inject_defects.py`: seeded defect injector with a ground-truth manifest (the M2 data is perfectly clean).
* **M3 fix:** ingestion state store used one SQLite connection per record (~2,400 rec/s); now one connection with
  batched commits (~41.6k rec/s at scale). Semantics: at-least-once within one batch on crash; Silver deduplicates.
* Docs: [LAKEHOUSE.md](LAKEHOUSE.md), [SILVER_RULES.md](SILVER_RULES.md) (generated), [BENCHMARKS.md](BENCHMARKS.md).

## Test results (actually executed)
`python -m pytest -q -p no:warnings --cov=lakehouse --cov=ingestion --cov=datasets.generator`
-> **48 passed** (11 from M1-M3, 37 new), total coverage 84% (lakehouse modules 94-100% except `bronze.py` 58%
error/empty-file paths and `cli.py` 0%, which is exercised manually below).
Real-scale run (1M orders, 3.65M records): `python -m lakehouse.cli reconcile` -> **55/55 checks passed**, and every
Silver rejection count equals the injector manifest exactly (e.g. orders 20,126; payments 16,002; shipments 4,110).
Bugs found *by these tests* and fixed: wrong fiscal quarter (float division), MERGE predicate precedence,
string-filter failure after MERGE, crash when every order is rejected, scratch-file leak (578 MB).

## Setup
```bash
pip install -r lakehouse/requirements.txt -r backend/requirements.txt pytest-cov
python -m pytest -q
python -m lakehouse.cli run --dataset datasets/smoke      # clean data end-to-end
```

## Unresolved issues / honest caveats
1. **Generator realism (M2):** in the synthetic data, order `unit_price` is independent of product price (78% of
   orders show negative `est_gross_profit`), payment amounts never equal order amounts (100% variance), ~50% of
   shipment and ~47% of return timestamps precede the order, and 78% of shipments have a status inconsistent with
   their delivery date. The pipeline measures these (flags in Gold) rather than hiding them, but profit/forecast
   analytics in Milestones 10-12 would be meaningless on this data. Recommend fixing the generator first.
2. Spark + Delta not verified here (Maven blocked in the sandbox); expected to work (protocol reader v1/writer v2).
3. Docker Compose and GitHub Actions were **not executed** (no Docker; CI file updated but never run on GitHub).
4. Local filesystem only; single writer; no MinIO/S3/ADLS yet.
5. Benchmarks are single runs on 1 vCPU; no Pandas/Spark comparison yet (Milestone 5).
6. Inventory and reviews stop at Silver (no Gold fact required by the brief).

Waiting for your approval before Milestone 5 (PySpark processing engine).
