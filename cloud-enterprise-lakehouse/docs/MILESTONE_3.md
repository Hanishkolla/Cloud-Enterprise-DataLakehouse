# Milestone 3 completion record

Implemented a configurable ingestion framework for CSV, JSON, REST JSON and
PostgreSQL SELECT sources. It validates required fields and primary keys,
retries transient REST failures, fingerprints records for idempotent reruns,
appends new/changed versions to Bronze JSONL, and stores local checkpoints.

## Verification
Run:
```bash
python -m pytest -q
python -m ingestion.cli ingestion/example_config.json
```
Tests cover CSV ingestion, unchanged reruns, changed-record capture, required
primary keys, nested JSON and a local HTTP REST endpoint. The PostgreSQL adapter
is implemented but not integration-tested against a running PostgreSQL server.
Docker and live external services are not required for the automated tests.

## Known limitations
REST pagination, CDC/watermark extraction, concurrent distributed state,
dead-letter files and production PostgreSQL-backed checkpoint storage remain
future hardening tasks. The current framework is a local-first foundation.
