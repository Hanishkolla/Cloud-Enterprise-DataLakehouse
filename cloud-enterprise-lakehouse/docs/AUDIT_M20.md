# Milestone 20 corrective release

Baseline: 22 portfolio tests passed. Corrective release: 27 portfolio tests passed; five new regression tests cover duplicate role tokens, malformed job history, Kafka validation, invalid retry settings and invalid quality table identifiers. Full release check remains nonzero; see audit-release-checks.json. PyArrow installation was attempted but package resolution was unavailable. Vite and Docker are absent. No live database, Spark, Airflow, Kafka, Power BI or cloud verification is claimed.

Changes: warehouse refresh now installs BI views in the same transaction (requires permission to create views); copilot and forecast database connections have bounded connection time; malformed monitoring records are counted and skipped; duplicate role tokens fail closed; Kafka coordinates and object payloads are explicitly validated; quality table names are validated without assertions; invalid retry parameters fail immediately; release subprocesses time out after 30 minutes; CI includes generator dependencies and frontend build.

Run from repository root with Python 3.12 and Node 22:

```
python -m pip install -r backend/requirements.txt -r lakehouse/requirements.txt -r datasets/generator/requirements.txt -r requirements-m9-m12.txt
npm --prefix frontend install
python -m scripts.verify_release --full
```

Copy .env.example to .env before Docker checks. Configure dedicated database credentials and distinct tokens as documented in MILESTONES_13_16.md. Run the complete pipeline and verify BI views and access grants with a live PostgreSQL instance. Dependency pins remain unverified; resolve them in a clean environment before claiming full readiness. Existing benchmark reports are historical, not new end-to-end results. Custom quality SQL predicates are trusted administrator configuration, not untrusted input. Native PBIX, LLM integration, Kafka-to-lakehouse processing and cloud ETL are not complete.
