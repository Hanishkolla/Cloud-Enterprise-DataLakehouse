# Architecture — Milestone 1

## Target logical architecture

```mermaid
flowchart TB
  SRC[CSV / JSON / REST APIs / PostgreSQL / Kafka] --> ING[Ingestion services]
  ING --> BR[Bronze: immutable raw objects]
  BR --> SP[PySpark + Delta processing]
  SP --> SI[Silver: validated and standardized]
  SI --> GO[Gold: dimensional business models]
  GO --> WH[PostgreSQL analytics warehouse]
  WH --> DBT[dbt transformations]
  DBT --> BI[Power BI / React analytics]
  AIR[Airflow orchestration] -. schedules and retries .-> ING
  AIR -. orchestrates .-> SP
  DQ[Data quality + contracts] -. validates .-> BR
  DQ -. validates .-> SI
  LIN[OpenLineage / Marquez] -. observes .-> AIR
  LIN -. observes .-> DBT
  AI[AI Copilot + ML] --> WH
  API[FastAPI] --> WH
  API --> OBJ[MinIO / S3 / ADLS]
  API --> CACHE[Redis]
```

## Milestone 1 local topology

```mermaid
flowchart LR
  U[Browser / developer] --> API[FastAPI :8000]
  API --> PG[(PostgreSQL :5432)]
  API --> S3[MinIO :9000 / console :9001]
  API --> R[(Redis :6379)]
```

The current API exposes liveness (`/health`) and basic readiness (`/ready`). Dependency-aware probes and data features will be added in later milestones; they are not simulated here.

## Component choices

| Component | Initial role |
|---|---|
| Python + FastAPI | Testable REST application foundation |
| PostgreSQL 16 | Metadata and future analytical serving |
| MinIO | Local S3-compatible object storage |
| Redis 7 | Cache/coordination foundation, used when justified |
| Docker Compose | Reproducible local services |
| GitHub Actions | Automated test workflow |

## Engineering principles
- Bronze preserves original source payloads and ingestion metadata.
- Silver applies deterministic typing, cleaning, deduplication, and quarantine.
- Gold contains business-grain facts and dimensions.
- Synthetic datasets are labelled synthetic and never presented as private company data.
- Benchmarks and test outcomes are measured, never invented.
- Secrets are injected through environment variables; `.env` is excluded from Git.
- Compose ports are for local development. Replace sample credentials before use outside localhost.
