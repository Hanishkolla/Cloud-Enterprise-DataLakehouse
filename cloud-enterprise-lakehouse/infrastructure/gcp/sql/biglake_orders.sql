-- Replace identifiers with an existing authorised project/dataset/cloud resource connection.
-- Use only the exact committed Gold export URI. Never glob raw Delta files.
CREATE EXTERNAL TABLE `YOUR_PROJECT.YOUR_DATASET.fact_orders_biglake`
WITH CONNECTION `YOUR_PROJECT.YOUR_REGION.YOUR_CONNECTION`
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://YOUR_BUCKET/lakehouse-snapshots/YOUR_COMMITTED_PREFIX/fact_orders/part-000000.parquet']
);
