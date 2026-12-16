-- Run in BigQuery after a native import and creation of the BigLake external table.
WITH native AS (
  SELECT currency, COUNT(*) orders, SUM(net_amount) revenue
  FROM `YOUR_PROJECT.YOUR_DATASET.fact_orders`
  WHERE NOT is_cancelled GROUP BY currency
), external AS (
  SELECT currency, COUNT(*) orders, SUM(net_amount) revenue
  FROM `YOUR_PROJECT.YOUR_DATASET.fact_orders_biglake`
  WHERE NOT is_cancelled GROUP BY currency
)
SELECT COALESCE(n.currency,e.currency) currency, n.orders native_orders, e.orders external_orders,
       n.revenue native_revenue, e.revenue external_revenue
FROM native n FULL OUTER JOIN external e USING(currency)
WHERE n.orders IS DISTINCT FROM e.orders OR n.revenue IS DISTINCT FROM e.revenue;
