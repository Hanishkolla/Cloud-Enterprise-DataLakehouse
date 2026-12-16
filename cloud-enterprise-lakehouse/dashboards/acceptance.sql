-- PostgreSQL acceptance checks: each passed value must be true.
WITH source AS (SELECT currency, count(*) AS orders, sum(net_amount) AS revenue FROM gold.fact_orders WHERE NOT is_cancelled GROUP BY currency), sales AS (SELECT currency,sum(orders) AS orders,sum(booked_revenue) AS revenue FROM bi.sales GROUP BY currency), exec AS (SELECT currency,orders,booked_revenue AS revenue FROM bi.executive)
SELECT 'sales matches source' AS check_name, NOT EXISTS (SELECT * FROM source EXCEPT SELECT * FROM sales) AND NOT EXISTS (SELECT * FROM sales EXCEPT SELECT * FROM source) AS passed
UNION ALL SELECT 'executive matches source', NOT EXISTS (SELECT * FROM source EXCEPT SELECT * FROM exec) AND NOT EXISTS (SELECT * FROM exec EXCEPT SELECT * FROM source)
UNION ALL SELECT 'late counts bounded', NOT EXISTS (SELECT 1 FROM bi.operations WHERE late < 0 OR late > delivered)
UNION ALL SELECT 'observability counts nonnegative', NOT EXISTS (SELECT 1 FROM bi.observability WHERE records < 0);
