-- ChronosLedger serving layer on Synapse SERVERLESS SQL (the "Built-in" pool). Run once after deploy.
-- `python ops.py deploy` writes serving/setup.generated.sql with your storage account filled in;
-- open it in Synapse Studio > Develop > SQL script, connect to "Built-in", Run.
-- No credentials: every query runs as YOUR Entra identity (Storage Blob Data Reader on silver/gold/quarantine).

-- 1. Cost guard: refuse queries after 1 TB scanned per day (~$5/day worst case).
USE master;
GO
EXEC sp_set_data_processed_limit @type = N'daily', @limit_tb = 1;
GO

-- 2. Database with a UTF-8 collation (no conversion warnings and better pushdown on Delta strings).
IF DB_ID('chronos') IS NULL
    CREATE DATABASE chronos COLLATE Latin1_General_100_BIN2_UTF8;
GO
USE chronos;
GO

-- 3. Lake locations (no credential = Entra passthrough).
IF NOT EXISTS (SELECT 1 FROM sys.external_data_sources WHERE name = 'gold')
    CREATE EXTERNAL DATA SOURCE gold WITH (LOCATION = 'https://__LAKE_ACCOUNT__.dfs.core.windows.net/gold');
IF NOT EXISTS (SELECT 1 FROM sys.external_data_sources WHERE name = 'silver')
    CREATE EXTERNAL DATA SOURCE silver WITH (LOCATION = 'https://__LAKE_ACCOUNT__.dfs.core.windows.net/silver');
IF NOT EXISTS (SELECT 1 FROM sys.external_data_sources WHERE name = 'quarantine')
    CREATE EXTERNAL DATA SOURCE quarantine WITH (LOCATION = 'https://__LAKE_ACCOUNT__.dfs.core.windows.net/quarantine');
GO

-- 4. Views over the Delta tables. Filters on purchase_year/purchase_month prune whole partition folders.
CREATE OR ALTER VIEW dbo.fact_order_reconciliation AS
SELECT * FROM OPENROWSET(BULK 'fact_order_reconciliation/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW dbo.agg_state_monthly_kpis AS
SELECT * FROM OPENROWSET(BULK 'agg_state_monthly_kpis/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
CREATE OR ALTER VIEW dbo.pipeline_runs AS
SELECT * FROM OPENROWSET(BULK '_runs/', DATA_SOURCE = 'gold', FORMAT = 'DELTA') AS r;
GO
-- Payment-method breakdown from silver (includes orphan payments: they are real transactions).
CREATE OR ALTER VIEW dbo.payment_method_breakdown AS
SELECT payment_type,
       COUNT_BIG(*)       AS transaction_count,
       SUM(payment_value) AS total_payment_value
FROM OPENROWSET(BULK 'order_payments/', DATA_SOURCE = 'silver', FORMAT = 'DELTA') AS p
GROUP BY payment_type;
GO
-- Every quarantined row of every table, with its reason.
CREATE OR ALTER VIEW dbo.quarantine_rows AS
SELECT 'orders' AS entity, _batch_id, error_reason, _source_file, _source_row, _ingested_at, order_id AS record_key, _raw_line
FROM OPENROWSET(BULK 'rows/orders/', DATA_SOURCE = 'quarantine', FORMAT = 'DELTA') AS q
UNION ALL
SELECT 'customers', _batch_id, error_reason, _source_file, _source_row, _ingested_at, customer_id, _raw_line
FROM OPENROWSET(BULK 'rows/customers/', DATA_SOURCE = 'quarantine', FORMAT = 'DELTA') AS q
UNION ALL
SELECT 'order_items', _batch_id, error_reason, _source_file, _source_row, _ingested_at, order_id, _raw_line
FROM OPENROWSET(BULK 'rows/order_items/', DATA_SOURCE = 'quarantine', FORMAT = 'DELTA') AS q
UNION ALL
SELECT 'order_payments', _batch_id, error_reason, _source_file, _source_row, _ingested_at, order_id, _raw_line
FROM OPENROWSET(BULK 'rows/order_payments/', DATA_SOURCE = 'quarantine', FORMAT = 'DELTA') AS q;
GO
