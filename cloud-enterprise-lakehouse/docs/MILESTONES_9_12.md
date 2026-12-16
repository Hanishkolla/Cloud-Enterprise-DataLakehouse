# Milestones 9–12 (partial implementation)
Install requirements-m9-m12.txt plus existing lakehouse/backend dependencies. Generate realistic data as described in M4.1. Set WAREHOUSE_DSN to a local PostgreSQL connection string. Run `python -m monitoring.runner --dataset datasets/realistic` from repository root. This retries failed stages and stops downstream work on failure. Do not run concurrent writers. Re-running is not a verified crash-recovery guarantee.

Airflow: use a separate Airflow 2.10 environment installed with official constraints; install project dependencies in worker environment, set LAKEHOUSE_ROOT, LAKEHOUSE_DATASET (absolute path), WAREHOUSE_DSN, and configure DAG folder to airflow/dags. Kafka: configure KAFKA_BOOTSTRAP and KAFKA_TOPIC, run `python -m ingestion.kafka_spool`. Landing is offset-keyed; use a durable shared disk and a single consumer group. Spool-to-lakehouse ingestion is not implemented; broker integration and crash durability not tested.

Copilot: create a dedicated PostgreSQL login with SELECT on required gold tables only, no write privileges, set COPILOT_DSN. Run `python -m ai_engine.copilot 'total revenue'`. This is deterministic intent routing, not an LLM; no free-form SQL, chart generation or query history yet.

Forecast: `python -m forecasting.engine`. Uses chronological holdout to compare mean and weekly seasonal naive forecasts, then refits selected baseline on all history. Holdout scores are selection scores, not independent final test metrics. Isolation Forest flags unusual daily totals, not fraud. Missing days assumed zero; delivery prediction and confidence intervals pending.

BI: execute dashboards/reporting.sql using psql with ON_ERROR_STOP, follow dashboards/POWER_BI.md. No PBIX file; Power BI Desktop and live PostgreSQL not available for validation.

Tests: `python -m pytest -q portfolio_tests` — 11 passed (6 previous, 5 new), 3.14s in authoring environment. No live Spark, Kafka, Airflow, PostgreSQL or Power BI verification. Full suite blocked by missing dependencies. No new million-record benchmark claimed.
