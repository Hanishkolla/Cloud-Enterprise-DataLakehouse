# Multi-cloud portfolio release — 16 December 2026

This report supersedes earlier milestone status reports. It builds on the previous verified release and adds cloud portability, not an assertion of production or cloud deployment.

## Verified execution

| Check | Result |
|---|---|
| Full regression test suites | **111 passed** in 78.75 seconds (Python 3.12) |
| Fresh isolated environment | Installed pinned direct dependencies; pip check found no broken requirements; 19 targeted tests passed with one upstream deprecation warning |
| Delta-rs Bronze/Silver/Gold | Live local pipeline from 8 datasets, 34,472 source records, 10,000 orders |
| Reconciliation / quality | 55/55 lakehouse reconciliation checks; 4/4 configured quality rules |
| PySpark | Actual Spark 3.5.5, 900 groups over active Delta snapshots exported to Arrow/Parquet |
| PostgreSQL | Actual PostgreSQL 16.16, eight Gold tables, read-only reporting views |
| dbt | Three models and four source data tests (7/7) |
| Cross-engine acceptance | Re-executed in this release, 6/6 checks (Spark/dbt/PostgreSQL reporting exact match) |
| React / FastAPI | Production bundle rebuilt; eight browser interactions verified previously, authenticated live HTTP API and asset checks rerun |
| Readiness | Live reader connection passed, deliberate database shutdown caused HTTP 503; service liveness separate |
| Airflow | Actual DAG import and one generate task from previous audit; full scheduled DAG with broker remains pending |
| Kafka | Logic tested; live broker not verified here (no Docker). Health check and full manual CI workflow supplied |
| Power BI | Five real PostgreSQL view exports and verified source SQL; PBIX/Desktop visual execution pending |
| Cloud SDK contracts | AWS, Azure, Google Cloud client libraries installed; tests exercise adapter signatures, failure handling and BigQuery loading contract with test doubles |
| Portable snapshot | Actual eight Gold Parquet exports, 9 transfer files (1.88 MB), every SHA-256 verified via local filesystem, row counts and exact booked totals independently checked |
| BigQuery | GCS import/reconciliation implementation and SDK configuration tests; no live BigQuery dataset created |
| Cloud application hosting | AWS ECS Fargate, Azure Container Apps, Google Cloud Run configuration syntax and fields checked; no deployments performed |

## Evidence

- [New regression output](evidence/cloud/regression.txt)
- [Clean environment dependency and targeted test evidence](evidence/cloud/clean-environment.txt)
- [Cross-engine acceptance](evidence/cloud/acceptance.json)
- [Portable transfer and reconciliation](evidence/cloud/local-portability.json)
- [Live API smoke](evidence/cloud/live-api.json)
- [Readiness outage evidence](evidence/cloud/readiness.txt)
- [React build](evidence/cloud/react-build.txt)
- [Previous actual browser screenshot](evidence/executive.png)
- [Historical full verification](VERIFIED_RELEASE.md)

### Business totals

| Metric | Verified result |
|---|---:|
| Source records | 34,472 |
| Total orders | 10,000 |
| Booked orders (non-cancelled) | 9,502 |
| Booked revenue (INR) | 923,925,383.24 |
| Spark/dbt/PostgreSQL day/currency groups | 900 |

All business data is synthetic. These are data validation results, not revenue earned.

## How to reproduce

1. Install Python 3.12, Java 17, Docker Desktop (Linux containers) and Node 22. Follow [enterprise README](../enterprise/README.md) and [multi-cloud guide](MULTI_CLOUD.md).
2. Full regression: `python -m pytest -q` with the requirements installed.
3. Run the complete enterprise DAG on a Docker-enabled machine, or manually trigger the GitHub Actions integration workflow; its successful artifact is required before claiming the full Kafka/Airflow integration passed.
4. From the stopped-writer lake directory with acceptance JSON available, run `python -m scripts.verify_portability --lake data/lake --acceptance data/monitoring/acceptance.json` with ETL and cloud SDK dependencies installed. This reproduces the **local** portability evidence without credentials or cloud charges.
5. Optionally publish a verified export to an authorized cloud account. Verify remotely before consuming it, then load an empty BigQuery dataset on GCP. Run the cloud application deployment only with approved infrastructure and costs. Native Power BI requires Windows Desktop to import, arrange visuals, compare the supplied totals and save PBIX.

## Portfolio and interview readiness

This release demonstrates Python, SQL, Arrow, Delta transaction awareness, PySpark, warehouse modelling, PostgreSQL, dbt, Airflow orchestration design, Kafka bounded ingestion design, data reconciliation, API security, React, BI source preparation and cloud-specific migration code. It is not real-company production experience, not a native Delta Spark connector, not a continuous CDC platform, not a native Power BI artifact, and not a deployed managed cloud platform. Use skills and measured results that you can explain and reproduce in an interview.
