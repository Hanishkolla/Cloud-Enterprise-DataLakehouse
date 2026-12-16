-- Run as warehouse administrator after creating a LOGIN role named portfolio_reader
-- with a securely provisioned password. Run again after rebuilding reporting views.
GRANT CONNECT ON DATABASE lakehouse TO portfolio_reader;
GRANT USAGE ON SCHEMA bi, gold TO portfolio_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA bi TO portfolio_reader;
GRANT SELECT ON gold.fact_orders, gold.fact_deliveries, gold.fact_payments TO portfolio_reader;
ALTER ROLE portfolio_reader SET default_transaction_read_only = on;
ALTER ROLE portfolio_reader SET statement_timeout = '5s';
