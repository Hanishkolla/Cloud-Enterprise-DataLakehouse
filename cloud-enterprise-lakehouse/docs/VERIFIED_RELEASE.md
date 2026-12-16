# Verified portfolio release — 16 December 2026

This release was tested in a Linux environment with real local services, rather than relying on mock outputs or earlier SQLite-only checks. The data is entirely synthetic. The earlier milestone/audit reports are historical snapshots; this document is authoritative for this release.

## Verification results

| Component | Result and scope |
|---|---|
| Full regression | **95 passed**, including core lakehouse and portfolio tests; 94.53 seconds |
| Delta Lake | Actual Delta-rs Bronze/Silver/Gold execution, 8 synthetic source tables, 34,472 source records, 10,000 orders; **55/55 reconciliation checks**, 4/4 configured quality rules |
| PySpark | Actual Spark 3.5.5 local[2] execution, Arrow/Parquet export of active Delta snapshots; 10,000 input records, 900 day/currency groups, 14.46 seconds; not native Spark Delta connector |
| PostgreSQL | Real PostgreSQL 16.16 server, 8 Gold tables loaded, BI reporting views created, read-only grants exercised |
| dbt | Three view models built, four source data tests passed (7 total) |
| Cross-engine acceptance | **6/6 checks passed**: Spark, dbt, PostgreSQL and reporting agree on all 900 groups |
| Airflow | Airflow 2.10.5 metadata migration, DAG import, 11-task chain and actual generate task successful (separate 500-order test); full DAG with Kafka not executed |
| Kafka | Client installed and regression logic passed; live broker not runnable here (no Docker/broker; download inaccessible). Manual CI workflow provided, not executed |
| React & API | Vite production bundle compiled; served over actual HTTP; all five reports, lineage, jobs and copilot exercised in live headless Chromium browser, no uncaught page errors; unauthenticated API request denied |
| Power BI | Real PostgreSQL reporting SQL checked and five CSV datasets exported; native Desktop/PBIX visual validation still needs Windows |
| AWS/Azure | Existing deployment examples and cloud snapshot publication code retained; no live resources created. Credentials, network configuration, billing and actual cloud validation remain required |
| End-to-end | Actual source → Delta → Spark → PostgreSQL → dbt → API → React browser demo verified. Live Kafka and a full scheduled DAG and cloud/Power BI deployment are separate pending checks |

### Reconciled business results

- 10,000 total simulated orders; 9,502 non-cancelled orders.
- INR 970,902,217.48 total order net amount (including cancellations); INR 923,925,383.24 booked revenue (excluding cancellations).
- INR 216,135,245.42 estimated gross profit for booked sales; INR 97,234.83 average booked order value.
- These figures are synthetic, not real commercial revenue or claimed business outcomes.

See [evidence](evidence/) for the actual test output, acceptance JSON, API smoke results, screenshot and sample Power BI CSVs. A production React bundle is included for convenience; rebuild using the committed npm lockfile.

## Run locally

Use the full [enterprise setup](../enterprise/README.md) with Docker Desktop in Linux-container mode. Start at repository root, create local credentials, start the service stack, trigger the DAG, then open the live browser at port 8000. Use the SQLite demo only when you explicitly want a lightweight preview, not evidence of Spark or Delta.

Full tests (Python 3.12 used during verification; use a virtual environment):
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-enterprise.txt -r backend/requirements.txt pytest
python -m pytest -q
npm --prefix frontend ci
npm --prefix frontend run build
```

Install Java 17 for Spark. Airflow runs in a separate environment/container to avoid conflicts with the ETL dependencies. Local Docker builds were not executed during this audit. The manual GitHub Actions workflow `Enterprise integration (manual)` builds the containers, runs all eleven Airflow stages against live Kafka and PostgreSQL, checks acceptance totals, and uploads evidence only after success. Trigger it on your own repository in the Actions tab; do not describe it as a passed run until the workflow actually passes.

## Recruiter demonstration

1. Explain the eight-source synthetic data model and Bronze/Silver/Gold transformation.
2. Show reconciliation and configured quality rule results, and explain cancellation-aware currency totals.
3. Open the React reporting dashboard; discuss operational, customer, and executive views and the lineage graph.
4. Explain the dbt model tests and cross-engine reconciliation across all 900 reporting groups.
5. Show the Airflow orchestration and describe live Kafka/Power BI Desktop/cloud checks as pending unless you personally complete them.

All credentials must be generated locally. Do not commit tokens, passwords, generated data directories, cloud credentials, or warehouse dumps. The bundled reporting CSVs contain only fictional test data.
