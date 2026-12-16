# Google Cloud Enterprise Data Lakehouse & Migration Platform

A reproducible, synthetic e-commerce data engineering and Google Cloud migration portfolio. It demonstrates medallion Lakehouse architecture, distributed processing, warehouse modelling, reporting, data quality, orchestration and multi-cloud data portability. All data is fictional; this is not a production deployment or a real company's dataset.

Start with the [20-milestone GCP implementation guide](docs/GCP_MIGRATION.md) and [latest release results](docs/GCP_RELEASE.md). The original fully verified local core remains available.

## Architecture

```mermaid
flowchart LR
  VENDORS["Databricks / Snowflake / Oracle canonical read adapters"] --> MIG["Validated migration Parquet"]
  MIG --> GCS
  SOURCE["Eight synthetic source tables"] --> KAFKA["Kafka bounded snapshot"]
  KAFKA --> BRONZE["Bronze Delta"]
  BRONZE --> SILVER["Silver validation / quarantine"]
  SILVER --> GOLD["Gold star schema"]
  GOLD --> SPARK["PySpark analytics"]
  GOLD --> PG["PostgreSQL"]
  PG --> DBT["dbt models and tests"]
  PG --> API["FastAPI + React"]
  PG --> BI["Power BI reporting SQL"]
  GOLD --> ICE["Apache Iceberg local catalog"]
  GOLD --> EXPORT["Active Gold Parquet export"]
  EXPORT --> S3["AWS S3"]
  EXPORT --> AZ["Azure Blob / ADLS"]
  EXPORT --> GCS["Google Cloud Storage"]
  GCS --> BQ["BigQuery importer"]
  GCS --> BIGLAKE["BigLake external table"]
  GCS --> DP["Dataproc-compatible Spark job"]
  DP --> BQ
  BQ --> DF["Dataform / Looker"]
  PUB["Pub/Sub bounded event stage"] --> LAND["Durable dedup landing"]
  EVID["Verified project evidence"] --> ADK["ADK / Vertex optional retrieval"]
  SPARK --> QC["Cross-engine reconciliation"]
  DBT --> QC
  PG --> QC
```

Airflow defines the 11-stage orchestration. The verified local data path uses Delta-rs, then Spark over the exported active Delta snapshots (not a native Spark Delta connector).

## Verification

See [GCP release evidence](docs/GCP_RELEASE.md), [baseline multi-cloud release report](docs/FINAL_MULTICLOUD_RELEASE.md) and [original live integration evidence](docs/VERIFIED_RELEASE.md).

- **132 regression tests passed**; live local Delta Lake, Spark, PostgreSQL, dbt and React browser tests passed.
- 34,472 synthetic source records, 10,000 orders, 55 reconciliation checks and 6 cross-engine acceptance checks.
- Portable export of eight Gold tables, local checksum-verified transfer and exact financial reconciliation passed.
- Actual Apache Iceberg conversion (10,000 orders, zero row differences), real local Dataproc-compatible Spark processing, three simulated vendor migration exports, Dataform compilation, and actual offline Google ADK tool execution.
- Live Kafka broker, full managed DAG, native Power BI/Looker and live cloud/vendor services still require external environments. Cloud SDK tests are not live cloud deployment.

## Quick start

### 1. Quick preview (Windows, SQLite mode)
From the extracted repository root:
```powershell
py -3.12 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-demo.txt
.venv\Scripts\python.exe -m scripts.start_demo
```
Open http://127.0.0.1:8000/demo and paste the terminal token. This is explicitly a dependency-light, synthetic SQLite preview, **not** the Delta/Spark/Kafka stack.

### 2. Enterprise stack (Docker Desktop, Linux containers)

```powershell
python -m enterprise.configure
docker compose --env-file enterprise/enterprise.env -f enterprise/compose.yml up --build -d
```

Open Airflow at http://localhost:8080, run lakehouse_daily, then open the dashboard at http://localhost:8000 with the generated engineer token. Keep secrets local. Full instructions: [enterprise runtime](enterprise/README.md). Manual GitHub Actions workflow: **Enterprise integration (manual)**, including a live Kafka broker and all Airflow stages on a Docker-enabled runner.

### 3. Multi-cloud

See [GCP migration milestone guide](docs/GCP_MIGRATION.md) and [deployment and cloud migration guide](docs/MULTI_CLOUD.md) for AWS S3 + ECS/Fargate, Azure Blob/ADLS + Container Apps, and Google Cloud Storage + BigQuery + Cloud Run. Actual cloud access must be provided and billed resources must be reviewed before deployment.

### 4. Regression suite
```powershell
py -3.12 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements-enterprise.txt -r backend/requirements.txt -r requirements-cloud.txt -r requirements-gcp.txt PyYAML==6.0.3
.venv\Scripts\python.exe -m pytest -q
npm --prefix frontend ci
npm --prefix frontend run build
```

Java 17 recommended for PySpark. Airflow has its own separate environment/container.

## Portfolio demonstration

![Actual migration audit browser screenshot](docs/evidence/gcp/migration-dashboard.png)

The migration audit is a static evidence view; the remaining dashboard reports query live PostgreSQL. To exercise the separate ADK tool workflow, install requirements-adk.txt in a separate virtual environment and follow the GCP migration guide.

- [Recruiter and interview guide](docs/PORTFOLIO.md)
- [Data modelling and Lakehouse](docs/LAKEHOUSE.md)
- [Data generation](docs/DATASET_GENERATION.md)
- [Power BI guide and sample exports](dashboards/POWER_BI.md)
- [Architecture](docs/ARCHITECTURE.md)
- [Latest verified release](docs/FINAL_MULTICLOUD_RELEASE.md)

Earlier milestone reports in docs are retained as historical references and may contain old results or superseded deployment instructions.
