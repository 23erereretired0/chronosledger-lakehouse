-- agg_state_monthly_kpis, derived from the fact rows of the partitions being rebuilt.
-- COUNT(DISTINCT customer_unique_id) cannot be summed across months, so each partition is
-- always recomputed from the fact, never patched incrementally.
SELECT
    purchase_year,
    purchase_month,
    COALESCE(customer_state, 'UNKNOWN')        AS customer_state,
    COUNT(*)                                   AS total_orders,
    CAST(SUM(expected_total) AS DECIMAL(16,2)) AS gmv_expected_total,
    CAST(SUM(paid_total) AS DECIMAL(16,2))     AS total_paid,
    COUNT(DISTINCT customer_unique_id)         AS unique_customers,
    COUNT(*) FILTER (WHERE reconciliation_status = 'AMOUNT_MISMATCH') AS mismatch_orders,
    COUNT(*) FILTER (WHERE reconciliation_status = 'UNPAID_PENDING')  AS unpaid_pending_orders,
    ROUND(100.0 * COUNT(*) FILTER (WHERE reconciliation_status = 'AMOUNT_MISMATCH') / COUNT(*), 2)
        AS mismatch_rate_pct,
    -- denominator = delivered orders only (is_late_delivery is NULL when not delivered)
    ROUND(100.0 * COUNT(*) FILTER (WHERE is_late_delivery) / NULLIF(COUNT(is_late_delivery), 0), 2)
        AS late_delivery_rate_pct
FROM fact
WHERE reconciliation_status <> 'ORPHAN_PAYMENT'
GROUP BY 1, 2, 3
