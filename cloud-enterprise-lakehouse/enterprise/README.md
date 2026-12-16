# Integrated enterprise execution (local verification release)
Use Docker Desktop in Linux container mode on Windows. Allow approximately 12 GB RAM and 25 GB disk; internet access is required to build. The existing SQLite demo remains available. From repository root:

```powershell
python -m enterprise.configure
docker compose --env-file enterprise/enterprise.env -f enterprise/compose.yml up --build -d
docker compose --env-file enterprise/enterprise.env -f enterprise/compose.yml logs -f worker
```
Airflow standalone prints initial login information in its logs. Open http://localhost:8080 and trigger `lakehouse_daily` (unpause if needed). Do not simultaneously run the CLI pipeline; shared lakehouse is single-writer. Alternatively stop the scheduler with `docker compose ... stop worker` then run `docker compose ... run --rm worker /opt/etl/bin/python -m enterprise.pipeline` (replace ... with the two flags above). Start worker again only after completion.

The DAG generates 10,000 synthetic orders, sends orders through a unique Kafka topic, reconstructs the CSV from consumed messages, runs canonical Delta-rs ETL, reconciles, runs Spark analytics over active Delta snapshots, validates quality, loads PostgreSQL, builds dbt models, provisions reader grants and forecasts. The final acceptance task compares Spark, dbt, and PostgreSQL reporting totals and fails the pipeline if any check fails. Kafka is a bounded snapshot demonstration, not continuous CDC. Spark uses Arrow/Parquet snapshot export, not native Spark Delta connector. Spark output is separate from canonical Gold tables. dbt builds separate analytics views; React and Power BI read BI views from Gold. Pipeline failures are logged and retried; no success is assumed. Temporary Kafka topics are deleted on a best-effort basis; failed cleanup is logged. This is local-only infrastructure.

Open http://localhost:8000 after successful pipeline. Paste PORTFOLIO_ENGINEER_TOKEN from enterprise/enterprise.env. For Power BI Desktop use localhost:5432, database lakehouse, user portfolio_reader and READER_PASSWORD. Follow dashboards/POWER_BI.md; import analytics.daily_sales, analytics.customer_sales and analytics.delivery_performance for dbt-derived metrics. No PBIX is supplied. Do not publish credentials.

## Optional cloud portability
See [multi-cloud deployment and verification](../docs/MULTI_CLOUD.md) for verified local Parquet transfer, AWS S3, Azure Blob/ADLS, GCP Storage, BigQuery loading, and the API deployment templates. Live cloud resources have not been created.

## Verification
See [the verified release](../docs/VERIFIED_RELEASE.md) for real test results and remaining blockers. The manual integration GitHub Actions workflow runs the complete DAG in Docker with a live Kafka broker. It is supplied but has not been executed in this environment.
