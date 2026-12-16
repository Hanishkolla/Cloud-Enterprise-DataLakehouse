# Google Cloud Enterprise Data Lakehouse & Migration Platform — implementation guide

This is a synthetic, local-first portfolio with explicit cloud opt-in. It demonstrates transferable implementation skills, **not employment experience or a production cloud migration**. Use only read-only source credentials, synthetic or approved data, fresh destination tables, private buckets, and approved GCP resources. Cloud requests can incur charges. The project retains the AWS and Azure paths as secondary options, but GCP is the primary architecture.

## Architecture and scope

REST/CSV/JSON/PostgreSQL → Bronze/Silver/Gold Delta → active snapshot export → Apache Iceberg (actual local catalog) or GCS Parquet → native BigQuery / BigLake external table. Separate canonical order-view adapters for Databricks, Snowflake, Oracle and PostgreSQL acquire read-only rows, normalize UTC timestamps/DECIMAL amounts/booleans, reject duplicate keys, export Parquet and reconcile independently in DuckDB before committing a manifest. GCS verification precedes warehouse writes. A managed migration DAG uses a committed GCS snapshot, a Dataproc-compatible Spark job and a partitioned/clustered BigQuery output; it is opt-in. The AI assistant retrieves project evidence with sparse TF-IDF vector embeddings and invokes a Google ADK retrieval tool; a real Vertex model is optional, not verified locally.

Canonical migration is deliberately **one orders view**, not a general database replication or full Databricks notebook/Unity Catalog/Snowflake/Oracle schema migration product. The Gold exporter separately handles eight tables. Kafka and Pub/Sub demos are bounded snapshots/event ingestion, not continuous CDC. BigLake uses an external table over active Parquet exports, not a managed Iceberg catalog or raw Delta data.

## 20 milestone implementation and verification checklist

| # | Milestone | Implemented and verified scope | Live completion remaining |
|---:|---|---|---|
| 1 | Enterprise ingestion | Existing CSV, JSON, REST (real local HTTP test), PostgreSQL readers, checkpointing and validation | Real enterprise data source |
| 2 | Google Cloud Storage | Installed GCS SDK, checksummed transfer with commit manifest, local filesystem verification | Actual GCS upload/readback |
| 3 | PySpark | Actual local Spark, legacy 900 daily groups; new Dataproc-compatible local execution | Dataproc cloud run |
| 4 | Medallion | Actual Bronze/Silver/Gold pipeline and reconciliation | Production deployment |
| 5 | Delta + Iceberg | Actual Delta active snapshot to PyIceberg SQL catalog, month partitioning and zero row differences | Managed Iceberg / remote catalog |
| 6 | BigQuery + BigLake | Native load client and external table client with verified exact paths and total checks; partition/clustering config | Live BigQuery/BigLake |
| 7 | Databricks migration | Installed DBAPI SQL connector, canonical projection, simulated local migration | Actual Databricks SQL warehouse |
| 8 | Snowflake migration | Installed Snowflake connector, canonical projection, simulated local migration | Actual Snowflake account |
| 9 | Oracle migration | Installed python-oracledb connector, strict decimal contract, simulated local migration | Actual Oracle service |
| 10 | Apache Airflow | Real local import of 11-stage original DAG, successful generation task; Composer DAG also imports | Full original DAG with live Kafka |
| 11 | Cloud Composer | Explicit disabled-by-default managed DAG, real local Airflow import | Upload and run in Composer |
| 12 | Kafka + Pub/Sub | Kafka logic and actual SDK Pub/Sub publish/pull contract with transactional dedup/ack-after-commit | Live brokers; continuous processing outside scope |
| 13 | dbt + Dataform | Live local PostgreSQL dbt models and tests from previous release; Dataform CLI compiles 1 table, 4 assertions, 1 declaration | Execute Dataform in BigQuery |
| 14 | Dataproc | Actual local PySpark execution of the same portable job; SDK batch orchestration | Managed Dataproc execution |
| 15 | Governance | Declared lineage, OpenLineage event generation/SDK contract, SQL export guide for separate DataLineage AI | Dataplex/DataLineage AI live integration |
| 16 | AlloyDB + Cloud SQL | Real local PostgreSQL migration adapter, cloud DSN connection path and read-only transaction | Managed Cloud SQL/AlloyDB server |
| 17 | Power BI + Looker | Real CSV and SQL views verified, LookML model/view source, React browser demo | Native PBIX and Looker validation |
| 18 | Vertex AI + Google ADK | Sparse vector retrieval; actual ADK local tool-call workflow (deterministic test model) | Real Gemini/Vertex model invocation, dense embeddings if desired |
| 19 | Optimization | Iceberg month partition spec, BigQuery timestamp/day partition + clustering fields, Dataform partition and clustering; bounded batches | Cloud cost/performance benchmark |
| 20 | Production-style deployment | Docker configs, CI workflow, monitoring and readiness, GCP Cloud Run template | Complete Docker/Kafka CI run and GCP deployment, production HA and security review |

## A. Reproduce locally without paying for cloud services

Set up Python 3.12 and Java 17 (Spark). From repository root (PowerShell example):
```powershell
py -3.12 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-enterprise.txt -r backend/requirements.txt -r requirements-cloud.txt -r requirements-gcp.txt PyYAML==6.0.3
.venv\Scripts\python.exe -m pytest -q
npm --prefix frontend ci
npm --prefix frontend run build
```

Use [enterprise/README.md](../enterprise/README.md) to generate the full Gold lake; then stop all writers. You can alternatively use an existing accepted Delta Gold snapshot. Choose fresh output directories (do not overwrite data):
```bash
python -m scripts.gcp_migration_demo --delta-table data/lake/gold/fact_orders --output data/migration-fixtures
python -m gcp_platform.iceberg --delta-table data/lake/gold/fact_orders --output data/iceberg-demo
python -m enterprise.gold_export --lake data/lake --output data/gold-portable
python -m gcp_platform.dataproc_orders --source data/gold-portable/fact_orders/part-000000.parquet --output data/daily-gcp --master 'local[2]'
```
The fixture demonstration performs three actual SQLite-to-Parquet exports using the canonical contract, not actual vendor queries. The Iceberg SQL catalog has absolute local paths — keep the catalog and warehouse together at their creation location. The sample verifier checks up to one million rows; use distributed validation for larger tables. The original lake remains canonical. Do not ingest raw Parquet glob patterns from a Delta transaction directory. The React migration audit page displays the shipped **static evidence**; the report pages use live local PostgreSQL.

## B. Real cross-platform read-only extraction

Set provider credentials in your environment securely, using a least-privilege read-only role. Provide a source view or table with exactly the canonical columns `order_id` (string), `order_timestamp` (timezone aware UTC-normalizable timestamp), `currency` (three uppercase letters), `net_amount` (lossless decimal 18,2), `is_cancelled` (boolean or numeric 0/1). For Oracle use NUMBER(18,2) and NUMBER(1) flags with conventional unquoted uppercase column identifiers. The source system owner must provide a consistent snapshot during extraction. Views with incompatible schemas must be adapted by the operator. No raw arbitrary SQL, float monetary amounts, or duplicate order IDs are accepted.

| Source | Environment variables |
|---|---|
| Databricks SQL warehouse | DATABRICKS_SERVER_HOSTNAME, DATABRICKS_HTTP_PATH, DATABRICKS_TOKEN |
| Snowflake | SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD, SNOWFLAKE_WAREHOUSE, SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, SNOWFLAKE_ROLE |
| Oracle | ORACLE_USER, ORACLE_PASSWORD, ORACLE_DSN |
| Cloud SQL or AlloyDB | MIGRATION_POSTGRES_DSN (TLS and authorized private connection; same PostgreSQL protocol) |

Run each only if you have permission and have validated the source view and expected units:
```bash
python -m gcp_migration.orders databricks --table catalog.schema.canonical_orders --output data/databricks-export --confirm-source-read
python -m gcp_migration.orders snowflake --table database.schema.canonical_orders --output data/snowflake-export --confirm-source-read
python -m gcp_migration.orders oracle --table schema.canonical_orders --output data/oracle-export --confirm-source-read
python -m gcp_migration.orders cloudsql --table gold.fact_orders --output data/cloudsql-export --confirm-source-read
python -m gcp_migration.orders alloydb --table gold.fact_orders --output data/alloydb-export --confirm-source-read
```
If a source driver returns naive timestamps, `--assume-utc` is a deliberate operator assertion **only** after verifying those timestamps really are UTC. Each result contains a Parquet file and checksum/acceptance manifest. Never describe simulated migrations as live vendor migrations.

## C. GCS, BigQuery and BigLake

Authenticate through Application Default Credentials and use a private existing bucket and compatible BigQuery dataset location. Verify source/target cloud cost, permissions and data policies. The following uses placeholders that must be replaced:
```bash
gcloud auth application-default login
python -m enterprise.cloud_snapshot publish gcp --project YOUR_PROJECT --bucket YOUR_BUCKET --root data/gold-portable --confirm-cloud
python -m enterprise.cloud_snapshot verify gcp --project YOUR_PROJECT --bucket YOUR_BUCKET --prefix GENERATED_PREFIX --confirm-cloud
python -m enterprise.bigquery_load --project YOUR_PROJECT --dataset gold --bucket YOUR_BUCKET --prefix GENERATED_PREFIX --location US --confirm-load
```
The native Gold loader expects an empty dataset and verifies all eight row counts and booked totals; its fact_orders table is partitioned on timestamp and clustered by currency/order_id. For the **single-table** vendor migration, publish its separate output directory instead of gold-portable and use:
```bash
python -m enterprise.cloud_snapshot publish gcp --project YOUR_PROJECT --bucket YOUR_BUCKET --root data/databricks-export --confirm-cloud
python -m gcp_migration.bigquery_orders --project YOUR_PROJECT --dataset migration --table orders_databricks --bucket YOUR_BUCKET --prefix GENERATED_PREFIX --location US --confirm-load
```
This table must not already exist. On failure, stop, inspect the partial destination and use a new destination after approval; don't overwrite existing data.

For BigLake, create a BigQuery cloud resource connection in the correct location and grant its service account scoped GCS object access. Use the **Gold** export prefix, not the single-table migration prefix:
```bash
python -m gcp_platform.biglake --project YOUR_PROJECT --dataset gold --table fact_orders_biglake --connection-region us --connection-id YOUR_CONNECTION --bucket YOUR_BUCKET --prefix GOLD_COMMITTED_PREFIX --location US --confirm-create
```
The script verifies all remote bytes first, issues CREATE EXTERNAL TABLE WITH CONNECTION, and compares counts/financial totals. The SQL templates in infrastructure/gcp/sql show native vs external reconciliation. BigLake does not directly read the local Iceberg SQL catalog.

## D. Dataproc and Composer

Upload gcp_platform/dataproc_orders.py to an approved GCS scripts bucket. First run the local Spark command above to understand its output. Managed Spark is a separate, billable run. Use an existing authorized Dataproc batch service account and network/subnetwork. Example from repository root after authenticating:
```bash
gcloud dataproc batches submit pyspark gcp_platform/dataproc_orders.py --region=YOUR_REGION --project=YOUR_PROJECT --service-account=YOUR_BATCH_SERVICE_ACCOUNT --subnet=YOUR_SUBNETWORK -- --source gs://YOUR_BUCKET/GOLD_COMMITTED_PREFIX/fact_orders/part-000000.parquet --output gs://YOUR_OUTPUT_BUCKET/NEW_RUN_PREFIX
```
Verify compatible runtime, staging bucket and network before running. The job writes a new output directory only. The provided Composer DAG uses Dataproc and BigQuery SDKs inside the managed Airflow environment. Configure Composer's environment variables and dependencies (google-cloud-dataproc, google-cloud-bigquery, google-cloud-storage), then upload:
```bash
gcloud composer environments storage dags import --environment YOUR_ENV --location YOUR_REGION --source infrastructure/gcp/composer/gcp_migration_dag.py
```
Required variables: GCP_PROJECT, GCP_REGION, GCP_BQ_LOCATION, GCP_BQ_DATASET, GCP_BUCKET, GCP_INPUT_PREFIX, GCP_SPARK_URI, GCP_OUTPUT_BUCKET, GCP_BATCH_SERVICE_ACCOUNT, GCP_SUBNETWORK_URI. Verify the GCS prefix prior to setting GCP_MIGRATION_ENABLED=1. Use a dedicated output dataset/bucket. Trigger the manual gcp_lakehouse_migration DAG; it checks commit metadata, submits a deterministic batch, loads daily sales into a run-specific BigQuery table, and verifies aggregate results. It is not the full original Kafka/medallion pipeline hosted in Composer.

## E. Dataform, Pub/Sub, governance and BI

- Dataform: compile locally with `npx --yes --package=@dataform/cli@3.2.1 dataform compile dataform --json`. Configure project, source dataset, output dataset and location in workflow_settings.yaml, then import definitions into an approved Dataform repository and execute. The compiled graph is included in the evidence folder. The cloud warehouse must already contain fact_orders. This is a full-refresh daily table with partitioning, clustering and assertions; dbt remains the local PostgreSQL transformation path.
- Pub/Sub: create a private test topic and subscription first. Prepare JSONL events with fields event_id, order_id, payload (object). Then run `python -m gcp_platform.pubsub_stream publish --project YOUR_PROJECT --name YOUR_TOPIC --file events.jsonl --confirm-cloud` and `python -m gcp_platform.pubsub_stream pull --project YOUR_PROJECT --name YOUR_SUBSCRIPTION --database data/pubsub/events.sqlite --confirm-cloud`. The bounded pull acknowledges only after durable SQLite commit and rejects conflicting duplicate event IDs. The SQLite store is local staging, not a continuous streaming lake writer. Configure a dead-letter policy and retention in a real environment; test replay.
- Governance: use the existing declared lineage graph. Generate a reconciled OpenLineage event with scripts/generate_migration_lineage.py; only publish actual successful cloud migration events, never label a local fixture as cloud. Use the Dataplex lineage API with `python -m gcp_platform.lineage --event ACTUAL_EVENT_JSON --project YOUR_PROJECT --location YOUR_LOCATION --confirm-publish`. Set provider-recognized dataset namespaces/names after checking Dataplex's mapping. For the separate DataLineage AI project, run `python -m scripts.export_lineage_inputs --output data/lineage-inputs` and manually import the emitted GoogleSQL files, plus the appropriate dbt/reporting SQL. The export was executed locally; no connection to the separate app is claimed.
- BI: Import the verified local CSVs into Power BI Desktop using dashboards/POWER_BI.md; save PBIX only after checking visuals and totals. The LookML files under dashboards/looker are a starter model/view pointing at BigQuery, parsed locally using lkml 1.3.7, requiring a Looker instance and validated connection. Group monetary measures by currency; never silently sum currencies together.

## F. Google ADK / RAG / Vertex

Use a dedicated environment (ADK may require newer web library dependencies than the FastAPI app):
```powershell
py -3.12 -m venv .adk
.adk\Scripts\python.exe -m pip install -r requirements-adk.txt
.adk\Scripts\python.exe -m gcp_ai.adk_agent "How many booked orders and what revenue were reconciled?"
```
The offline run exercises Google ADK's actual agent runtime, read-only retrieval function and deterministic response model. It uses sparse TF-IDF vectors (not a hosted embedding model); source file/chunk references are returned. In a real Google Cloud project enable Vertex AI, configure ADC and set GOOGLE_GENAI_USE_VERTEXAI=true, GOOGLE_CLOUD_PROJECT and GOOGLE_CLOUD_LOCATION, choose an available Gemini model, and explicitly pass `--model YOUR_SUPPORTED_MODEL --confirm-vertex`. Optionally pass `--embedding-model YOUR_SUPPORTED_TEXT_EMBEDDING_MODEL` for bounded hybrid dense reranking (up to four allowlisted candidate chunks per tool call, maximum two tool calls and five model calls). Dense-vector SDK configuration is tested using a test double, but live Vertex embeddings and generation are not verified. Only allowlisted portfolio docs/evidence are passed to the tool; do not point it at secrets or PII. Live Vertex output must be tested for grounding, hallucinations and cost before claiming success. The dashboard's prior SQL copilot is a separate deterministic local analytics tool, not this AI agent.

## G. Cloud hosting

Follow [multi-cloud guide](MULTI_CLOUD.md) for Cloud Run reporting application deployment with private Cloud SQL/AlloyDB access, or for AWS and Azure alternatives. There is no automatic account creation, cloud deployment, or guarantee of HA or production security. Review IAM and billing, and remove approved test resources after use.

## References

Official documentation for configuration: [BigLake external tables](https://cloud.google.com/bigquery/docs/create-cloud-storage-table-biglake), [Dataform](https://cloud.google.com/dataform/docs/create-tables), [Dataproc batch submit](https://cloud.google.com/sdk/gcloud/reference/dataproc/batches/submit), [Composer DAG import](https://cloud.google.com/sdk/gcloud/reference/composer/environments/storage/dags/import), [Google ADK](https://google.github.io/adk-docs/). Cloud APIs and product versions evolve; validate actual account settings before running deployment commands.
