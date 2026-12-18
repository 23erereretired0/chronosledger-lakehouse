-- ChronosLedger live demo. Synapse Studio > Built-in pool > database chronos.
-- Run one block at a time (highlight + Run). Expected numbers come from data/batches/expected.json.
USE chronos;

-- =====================================================================================
-- 1. BATCH 1 -> BATCH 2 STATE TRANSITION
--    After `python ops.py batch 1`: UNPAID_PENDING = 9,947
--    After `python ops.py batch 2`: UNPAID_PENDING = 4, MATCHED = 98,362, AMOUNT_MISMATCH = 1,075,
--                                   ORPHAN_PAYMENT = 1,039
-- =====================================================================================
SELECT reconciliation_status, COUNT_BIG(*) AS orders, SUM(paid_total) AS paid_total
FROM dbo.fact_order_reconciliation
GROUP BY reconciliation_status
ORDER BY orders DESC;

-- The pipeline's own run log: before/after numbers for every batch, side by side.
SELECT batch_id, started_at, duration_s, rows_read, rows_quarantined, rows_inserted, rows_updated,
       unpaid_pending, matched, amount_mismatch, orphan_payment, fact_rows, gmv_total, paid_total
FROM dbo.pipeline_runs
ORDER BY started_at;

-- =====================================================================================
-- 2. IDEMPOTENCY: run, then `python ops.py batch 2` again (live re-upload), run again.
--    Row count and totals must be identical; the new pipeline_runs row shows inserted 0 / updated 0.
-- =====================================================================================
SELECT COUNT_BIG(*) AS fact_rows, SUM(expected_total) AS gmv_expected, SUM(paid_total) AS paid_total
FROM dbo.fact_order_reconciliation;

-- =====================================================================================
-- 3. QUARANTINE: every invalid row kept, with its reason (~2% injected + 9 real zero-value payments).
--    DLQ: `python ops.py poison`, then Service Bus > bronze-events > Service Bus Explorer > Dead-letter.
-- =====================================================================================
SELECT entity, _batch_id, error_reason, COUNT_BIG(*) AS quarantined_rows
FROM dbo.quarantine_rows
GROUP BY entity, _batch_id, error_reason
ORDER BY entity, quarantined_rows DESC;

SELECT TOP 20 entity, error_reason, record_key, _source_file, _source_row
FROM dbo.quarantine_rows
WHERE _batch_id = 'B2';

-- =====================================================================================
-- 4. PARTITION PRUNING: run 4a and 4b SEPARATELY, then compare
--    "Total size of data scanned" in the Messages tab.
-- =====================================================================================
-- CHECKSUM(*) forces every column to be read (Parquet is columnar, so a narrow query scans only
-- ~1-2 MB either way). Measured live after B1: 4a scanned 15 MB, 4b scanned 2 MB.
-- 4a. All months (full scan)
SELECT COUNT_BIG(*) AS orders, SUM(CAST(CHECKSUM(*) AS BIGINT)) AS all_columns_read
FROM dbo.fact_order_reconciliation;

-- 4b. One month: only the purchase_year=2017/purchase_month=11 folder is read (7,544 orders)
SELECT COUNT_BIG(*) AS orders, SUM(CAST(CHECKSUM(*) AS BIGINT)) AS all_columns_read
FROM dbo.fact_order_reconciliation
WHERE purchase_year = 2017 AND purchase_month = 11;

-- =====================================================================================
-- 5. ANALYTICS: state KPIs, monthly trend, payment mix
-- =====================================================================================
SELECT TOP 10 customer_state, total_orders, gmv_expected_total, total_paid, unique_customers,
       mismatch_rate_pct, late_delivery_rate_pct
FROM dbo.agg_state_monthly_kpis
WHERE purchase_year = 2017 AND purchase_month = 11
ORDER BY total_orders DESC;

-- Monthly trend (unique_customers is per state-month and cannot be summed, so it is left out here)
SELECT purchase_year, purchase_month, SUM(total_orders) AS orders, SUM(gmv_expected_total) AS gmv,
       SUM(total_paid) AS paid
FROM dbo.agg_state_monthly_kpis
GROUP BY purchase_year, purchase_month
ORDER BY purchase_year, purchase_month;

SELECT * FROM dbo.payment_method_breakdown ORDER BY transaction_count DESC;

-- Cost: data processed by serverless SQL today / this week / this month
SELECT * FROM sys.dm_external_data_processed;
