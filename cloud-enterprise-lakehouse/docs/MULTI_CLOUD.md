# Multi-cloud deployment and verification guide

## What this repository actually implements

The core ETL runs locally with Docker Compose (or in a Linux VM), using Kafka, Airflow, Delta-rs, PySpark, PostgreSQL and dbt. A portable Parquet export of *active* Gold snapshots can be published to Amazon S3, Azure Blob/ADLS Gen2 or Google Cloud Storage. A BigQuery load client verifies the GCS export, ingests it into an **existing empty** dataset, compares every table row count and reconciles cancellation-aware booked orders/revenue by currency. The dashboard API remains PostgreSQL-backed even when BigQuery is populated.

The deployment templates cover the reporting API and React bundle **only**. They do not provision a managed ETL stack, cloud warehouse, networks, buckets or secret stores automatically. No cloud resources have been created or live cloud APIs tested in this release. A Linux VM running the same Compose stack is a possible lift-and-shift option (EC2, Azure VM or Compute Engine); keep the ports private and allow only SSH/tunnel access. This is not equivalent to a production HA stack.

| Layer | Google Cloud | Microsoft Azure | Amazon Web Services |
|---|---|---|---|
| Object storage (implemented SDK adapter) | GCS | Blob Storage / ADLS Gen2 | S3 |
| Native analytical warehouse | BigQuery import client (implemented) | Synapse / Fabric (compatible Parquet export; no live connector) | Redshift / Athena (compatible Parquet export; no live connector) |
| PostgreSQL application warehouse | Cloud SQL for PostgreSQL | Azure Database for PostgreSQL | RDS PostgreSQL |
| API / React deployment template | Cloud Run | Container Apps | ECS Fargate |
| Container registry | Artifact Registry | Azure Container Registry | ECR |
| Secret source | Secret Manager | Key Vault | Secrets Manager |
| Managed Spark/orchestration equivalents (architecture choices, not implemented deployments) | Dataproc / Cloud Composer | Azure Databricks / Data Factory | EMR / MWAA |

## Step 1 — local proof first

Follow [enterprise setup](../enterprise/README.md). Run the manual GitHub Actions workflow, verify acceptance, then stop all lakehouse writers. Extract the complete lake, not just its Parquet files:
```bash
docker compose --env-file enterprise/enterprise.env -f enterprise/compose.yml stop worker
docker compose --env-file enterprise/enterprise.env -f enterprise/compose.yml cp worker:/app/data/lake ./lake-export
```

Use a Python 3.12 virtual environment from repository root. Install the cloud SDKs and ETL dependencies:
```bash
python -m pip install -r requirements-enterprise.txt -r requirements-cloud.txt
python -m enterprise.gold_export --lake lake-export --output gold-portable
```

The exporter writes eight compressed Parquet files (one per Gold table) and a manifest with Delta versions, row counts and expected booked totals. It detects table version changes during export, but the lake must still be quiescent. The export contains only active data and is separate from the Delta transaction history. Stopping writers is mandatory. Real customer data requires separate policy, privacy and access reviews.

## Step 2 — publish to an existing private destination

Choose **one** cloud, authenticate through its normal credential chain (never put credentials in source code), and create a private bucket/container with approved access. Set region, encryption, retention and billing budgets for your account. Explicit confirmation is required for network operations; do not run these commands blindly.

### Google Cloud Storage (ADC)

```bash
gcloud auth application-default login
python -m enterprise.cloud_snapshot publish gcp --project YOUR_PROJECT --bucket YOUR_BUCKET --root gold-portable --confirm-cloud
python -m enterprise.cloud_snapshot verify gcp --project YOUR_PROJECT --bucket YOUR_BUCKET --prefix GENERATED_PREFIX --confirm-cloud
```

### Azure Blob/ADLS Gen2 (Azure identity)

```bash
az login
python -m enterprise.cloud_snapshot publish azure --bucket YOUR_CONTAINER --account-url https://YOUR_ACCOUNT.blob.core.windows.net --root gold-portable --confirm-cloud
python -m enterprise.cloud_snapshot verify azure --bucket YOUR_CONTAINER --account-url https://YOUR_ACCOUNT.blob.core.windows.net --prefix GENERATED_PREFIX --confirm-cloud
```

### Amazon S3 (AWS profile/role)

```bash
aws sso login --profile YOUR_PROFILE
# Configure AWS_PROFILE in your shell, or use a scoped IAM role.
python -m enterprise.cloud_snapshot publish aws --bucket YOUR_BUCKET --root gold-portable --confirm-cloud
python -m enterprise.cloud_snapshot verify aws --bucket YOUR_BUCKET --prefix GENERATED_PREFIX --confirm-cloud
```

Replace GENERATED_PREFIX with the exact new prefix returned by publish. Publish requires a new random prefix and writes a checksum manifest last; a partial upload is not a committed export. The verify command reads back every object, checks size and SHA-256 and fails on corruption. Verification transfers data and may incur request/egress charges. Use scoped storage permissions and prevent modifications to committed prefixes using provider-side policy/versioning. Do not assume the manifest is signed or that it protects against an attacker with permission to modify both objects and manifests. Delete incomplete prefixes according to your retention policies.

For Delta backup, specify `--root lake-export` instead of `gold-portable` and verify the upload after completion. Do not use raw Delta Parquet globs for BigQuery because obsolete data files may remain in transaction history.

## Step 3 — BigQuery migration demonstration (GCP only)

Create an **empty** BigQuery dataset in a compatible location with the GCS bucket. Enable Cloud Storage and BigQuery APIs, and grant the operator scoped object read, dataset table-create/write and BigQuery job permissions. The loader verifies the cloud transfer before performing any BigQuery writes, uses exact manifest paths and WRITE_EMPTY, and fails on discrepancies. It does not overwrite a pre-existing dataset. If a load fails midway, do not consume the partial dataset; review and use a new empty dataset for retry, then remove the failed dataset if appropriate.

```bash
python -m enterprise.bigquery_load --project YOUR_PROJECT --dataset YOUR_EMPTY_DATASET --bucket YOUR_BUCKET --prefix GENERATED_PREFIX --location YOUR_LOCATION --confirm-load
```

Expected synthetic benchmark: 10,000 fact_orders; 9,502 non-cancelled orders; INR 923,925,383.24 booked revenue. Compare it with the exported manifest for your actual run. The resulting dataset supports GoogleSQL; for a reporting demonstration:
```sql
SELECT DATE(order_timestamp, 'UTC') AS day, currency,
       COUNT(*) AS booked_orders, SUM(net_amount) AS booked_revenue
FROM `YOUR_PROJECT.YOUR_DATASET.fact_orders`
WHERE NOT is_cancelled
GROUP BY day, currency
ORDER BY day, currency;
```
Do not claim that the BigQuery SDK contract unit tests establish live BigQuery query success. The GCS and BigQuery steps still require access to a real project.

## Step 4 — optional hosted application

For **all three clouds**, first create a private PostgreSQL database with the name lakehouse and appropriate admin and restricted reader accounts. Load Gold via `warehouse.load` and dbt using a secure network path, and provision reader grants from `enterprise.grants`. Set WAREHOUSE_DSN etc. **outside** Git. Use TLS certificate verification for a cloud database (provider CA, hostname and sslmode=verify-full where supported). The API image only needs a *reader* DSN and independently generated token, not warehouse admin credentials. The database must be reachable from the application network. Limit inbound access and enable TLS at the public-facing load balancer/managed gateway. The /health endpoint checks the process; /ready checks the reader connection and executive view, returning 503 if the configured database is inaccessible. Exercise authenticated reports as the full functional check.

Build the verified React + FastAPI image from repo root:
```bash
docker build -f backend/Dockerfile -t lakehouse-api:portfolio .
```

Use your provider's documented registry authentication, tag and push the image, preferably using its content digest. Replace every REPLACE placeholder in a **local copy** of the relevant template. Do not commit account IDs, secret contents or private endpoints. Set secret references, never plaintext secret values.

### GCP Cloud Run

- Create Artifact Registry, runtime service account, Secret Manager secrets and Serverless VPC Access connector with route to private Cloud SQL.
- Grant the runtime service account access to the individual secrets; preconfigure the deployer and registry permissions.
- Replace placeholders in `infrastructure/gcp/cloud-run.yaml`. Deploy the copy using `gcloud run services replace cloud-run.local.yaml --project YOUR_PROJECT --region YOUR_REGION`. Keep the service private (IAM invoker); do not grant allUsers. For a local authenticated browser demonstration, use `gcloud run services proxy lakehouse-api --region YOUR_REGION` with your authorized identity. The app token still gates its data.

### Microsoft Azure Container Apps

- Create ACR, a Container Apps environment with private database connectivity, a user-assigned managed identity, Key Vault secret references and Azure PostgreSQL.
- Grant the identity registry pull and access to just the specified Key Vault secrets before deployment.
- Replace placeholders in `infrastructure/azure/containerapp.yaml`. Run `az containerapp create --resource-group YOUR_RG --name lakehouse-portfolio --yaml containerapp.local.yaml`.
- HTTPS ingress is configured; additionally restrict ingress to intended users/networks or identity-gate through your organization's gateway. Rotate the app token.

### AWS ECS on Fargate

- AWS App Runner is closed to new customers; use ECS Fargate instead. Create ECR, ECS cluster, private subnets, task and execution roles, security group, RDS connectivity, CloudWatch log group and Secrets Manager references.
- Replace placeholders in `infrastructure/aws/ecs-task.json`. Register the local copy with `aws ecs register-task-definition --cli-input-json file://ecs-task.local.json`. Create a Fargate service in the cluster using that revision, private subnets, no public IP, scoped security groups and an HTTPS Application Load Balancer with a target group on port 8000 (or a private test path).
- Grant the execution role ECR image pull/log write and the specified secret references; keep the task role least-privilege. Use health check `/health`.

After deployment, send authenticated requests to the five reporting endpoints, compare with the acceptance evidence and verify unauthorized requests return 401. The cloud-hosted API has no shared pipeline-volume history unless you arrange one; lineage is declared and job history may be empty. Do not claim complete managed cloud ETL from deploying the API.

Cloud services may bill even when idle. Only deploy after reviewing pricing, permissions and cleanup. Remove test services, unattached storage, database instances, public gateways and other temporary resources when no longer required. Never use production credentials or production data for this portfolio.

## Official references

- AWS App Runner availability change: https://docs.aws.amazon.com/apprunner/latest/dg/apprunner-availability-change.html
- Google Cloud Run YAML deployment: https://cloud.google.com/run/docs/deploying
- BigQuery Parquet loads: https://cloud.google.com/bigquery/docs/loading-data-cloud-storage-parquet
- GCS upload/download client: https://cloud.google.com/python/docs/reference/storage/latest/google.cloud.storage.blob.Blob
- Amazon ECS task configuration: https://docs.aws.amazon.com/AmazonECS/latest/developerguide/ecs-cloudformation-cli.html
- Azure Container Apps and Key Vault secrets: https://learn.microsoft.com/en-us/azure/container-apps/manage-secrets
- Cloud Run VPC connectors: https://cloud.google.com/run/docs/configuring/vpc-connectors
