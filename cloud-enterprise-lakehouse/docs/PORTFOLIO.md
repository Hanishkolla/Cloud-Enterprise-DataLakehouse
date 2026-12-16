# Recruiter portfolio
Repository description: Reproducible synthetic e-commerce lakehouse with incremental ETL, dimensional modelling, data quality, declared lineage, warehouse analytics and a role-gated reporting API.

## Resume — Data Engineer
- Built a Python/Delta Lake medallion pipeline with incremental ingestion, deduplication, quarantine and dimensional models (SCD 1/2).
- Developed PySpark transformations, PostgreSQL/dbt models, lineage impact analysis and retry-aware orchestration; verified locally against PostgreSQL and Spark; complete Kafka/Airflow scheduling remains pending.
- Implemented a read-only FastAPI reporting API with role-scoped access and automated tests.

## Resume — Data Analyst
- Designed e-commerce reporting views for booked revenue, customer repeat behavior, delivery performance and data freshness using SQL and dimensional models.
- Developed sales forecasting and anomaly detection workflows with chronological evaluation; prepared Power BI DAX and report setup instructions.
- Built a React reporting interface and deterministic natural-language analytics routing.

Only claim features you have personally run and can explain. Do not claim a native Power BI file, live cloud deployment or measured scale without evidence.

## Five-minute demo
0:00 Explain business problem and synthetic data. 0:45 Show source-to-gold architecture and actual pipeline logs. 1:45 Show reconciliation and rejected records. 2:30 Show SQL reporting and explain metric definitions. 3:30 Demonstrate lineage impact and denied unauthorized API request. 4:30 Explain measured performance and limitations.

## Interview questions
1. Why medallion architecture? Raw replay, validated records and business-ready models have different contracts.
2. How do you handle duplicate ingestion? Stable source keys and idempotent writes; verify by rerunning the same input.
3. SCD 1 vs 2? Overwrite current values vs preserve historical versions with effective dates.
4. When broadcast join? Small dimension fits executor memory; inspect physical plan and avoid large broadcasts.
5. How do you measure revenue? Booked order net amount excluding cancellations, grouped by currency; refunds are separate.
6. How do you avoid leakage in forecasting? Chronological train/test split and no future features.
7. How do you protect SQL copilot? Fixed query allowlist, read-only login and statement timeout.
8. How do you recover a pipeline? Retry transient failures and rerun idempotent stages; inspect persisted job history.
9. What is not production-ready? Shared tokens, unverified cloud templates, missing full integration tests and native BI artifact.

## Multi-cloud portfolio extension
- Exported version-pinned active Gold data as portable Parquet, validating all eight table row counts and cancellation-aware financial totals against the tested local warehouse.
- Implemented checksum-manifest and read-back validation, S3, Azure Blob/ADLS and GCS SDK adapters, and a BigQuery load-and-reconcile client (local tests and mocked cloud calls, not cloud deployment).
- Supplied private-by-design cloud architecture notes and API deployment configurations for ECS Fargate, Azure Container Apps and Cloud Run. Discuss IAM, networks, cost controls and why the API is not the managed ETL pipeline.

Only use resume wording you can demonstrate personally. Do not list unused equivalents (Dataproc, EMR, Fabric, Synapse, MWAA, etc.) as hands-on production experience.


## Google Cloud migration portfolio — suggested truthful resume wording (after demonstrating yourself)

**Google Cloud Enterprise Data Lakehouse & Migration Platform** — Python, PySpark, Delta Lake, Apache Iceberg, PostgreSQL, dbt, Airflow, GCP SDKs, Google ADK, Docker, React

- Implemented and locally verified a synthetic 8-source medallion lakehouse, distributed PySpark analytics, dimensional warehouse models and cancellation-aware financial reconciliation (34,472 input records, 10,000 orders).
- Converted a Delta snapshot into a month-partitioned Apache Iceberg table, validating all 10,000 order rows with zero differences; designed partitioned/clustering-aware native BigQuery loading and exact-path BigLake external access.
- Built read-only canonical migration adapters for Databricks, Snowflake, Oracle and PostgreSQL, and reconciled three synthetic vendor-view fixtures and a live local PostgreSQL extraction against the accepted Gold totals.
- Built a Dataproc-compatible Spark job and Cloud Composer DAG, compiled a Dataform model with quality assertions, and exercised an evidence-retrieval Google ADK agent locally. Live GCP/vendor execution remains pending.

Do not list cloud-native production experience, completed enterprise migrations, managed orchestration, live Vertex generation, Looker/Power BI dashboard execution or full CDC as hands-on results until you actually run them. Focus interview preparation on the end-to-end reconciliation evidence, source-specific type mapping, snapshots, access model, retry/idempotency, and what changes in a real cloud migration.
