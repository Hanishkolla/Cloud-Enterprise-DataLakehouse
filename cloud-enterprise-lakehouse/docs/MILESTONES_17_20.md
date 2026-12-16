# Release candidate: milestones 17–20

## 17 — Verification
Run `python -m scripts.verify_release --full`. The JSON report records exit codes and output. Install all dependency sets in a clean environment first. Full tests, frontend build and Docker checks were blocked in the authoring environment; see release-checks.json. The frontend token field is disabled during requests to prevent a previous request's results appearing under a changed token.

## 18 — Performance
Run `python -m scripts.benchmark_fixture` then `python -m scripts.benchmark_csv data/benchmark/orders.csv`. This is a narrow synthetic one-million-row Python CSV aggregation benchmark, not full ETL or Spark. Actual results are in csv-benchmark.json. For Spark use `python -m spark.engine --master local[2] --output data/spark_daily` after the canonical lakehouse pipeline; repeat with local[4] on the same snapshot and compare output totals, runtime and physical plans. No Spark performance improvement is claimed without execution. Do not compare CSV fixture throughput to Spark end-to-end throughput.

## 19 — BI acceptance
Use dashboards/POWER_BI.md and the new dashboards/acceptance.sql after warehouse loading and reporting view creation. Every returned check must be true. In Power BI Desktop import the five views, use a single currency filter for monetary visuals, verify the totals against SQL, and save the PBIX. Capture screenshots of each page and test filter behaviour. No native PBIX or verified browser build is included.

## 20 — Release and interview
Follow MILESTONES_13_16.md for local deployment and cloud templates. Before public deployment require individual authentication, TLS, secret rotation and rate limiting. No cloud resources have been created. Publish only source, small synthetic fixtures and measured reports; exclude secrets and generated data. Show a five-minute demo: source -> lakehouse -> warehouse -> report -> lineage -> failure recovery. Explain why Delta snapshots are exported to Spark, why currency aggregation is separated, and why booked revenue is not recognized revenue. Describe the limitations of deterministic Copilot routing and shared role tokens. Do not claim production use, cloud deployment or Spark benchmark results until verified.
