# Milestone 3 — Source ingestion framework

## What it does
The ingestion package reads CSV, JSON, REST JSON and PostgreSQL SELECT sources,
validates required columns and primary keys, and writes new or changed records
as JSON Lines in an append-only Bronze landing area.

Each Bronze record is wrapped with `_ingested_at`, `_source`, `_record_key`,
`_run_id`, and the original `data` object. SQLite stores record fingerprints
and per-source checkpoints. Re-running an unchanged source skips identical
records; a changed record with the same key is appended as a new Bronze event.
This preserves ingestion history rather than silently overwriting raw data.

## Supported source configuration
- `csv`: set `path`.
- `json`: set `path`; optional `records_path` is a dot-separated path to an array.
- `rest`: set `url`, optional `headers`, `records_path`, timeout and retries.
- `postgres`: set a read-only `SELECT` in `query` and `SOURCE_POSTGRES_DSN`.
  The adapter rejects non-SELECT statements. Database access requires the
  `psycopg` dependency already listed in `backend/requirements.txt`.

Every source requires `name`, `kind`, and `primary_key`. `required_columns`
provides basic schema validation. Invalid rows are counted and skipped with
warnings; source-level failures raise and do not advance the checkpoint.

## Run locally
From the repository root:

```bash
python -m ingestion.cli ingestion/example_config.json
```

The example loads the smoke-test orders and customers into `data/bronze/`.
The state database is `data/ingestion_state.sqlite3`. Both are ignored by Git.

To configure another CSV, edit `ingestion/example_config.json`. For JSON:
```json
{"name":"catalog_api_dump","kind":"json","path":"catalog.json",
 "records_path":"data.items","primary_key":"product_id",
 "required_columns":["product_id","product_name"]}
```

For PostgreSQL, set `SOURCE_POSTGRES_DSN` in the shell and configure a SELECT
query. Do not put credentials in a committed JSON file. For REST, provide
authentication headers via a local, uncommitted config file or environment-
backed secret management; never commit tokens.

## Reliability and current boundaries
- REST retries transient HTTP/URL/timeout errors with bounded exponential backoff.
- The current REST adapter fetches one JSON response; cursor/page pagination and
  rate-limit-aware retries are a follow-up enhancement.
- CSV and JSON are streamed record-by-record where possible; the JSON standard
  library loads a JSON document into memory.
- SQLite is a local development state store. A later production deployment
  should move state/checkpoints to PostgreSQL and coordinate concurrent workers.
- The checkpoint currently records successful source completion time; record
  fingerprints provide idempotency. Source-specific CDC/watermark filtering
  will be added when source schemas expose reliable update timestamps.
- Bronze is append-only JSONL, not yet Parquet/Delta. That is addressed by the
  later lakehouse storage milestone.
- No live third-party API or external database was accessed during tests.
