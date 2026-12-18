-- fact_order_reconciliation: one row per order_id (plus one per orphan payment order_id).
-- Inputs: s_orders, s_items, s_payments, s_customers (silver rows of the partitions being rebuilt).
-- Items and payments are pre-aggregated per order BEFORE joining, so multi-item orders
-- never multiply payment totals (no Cartesian double counting).
WITH items_agg AS (
    SELECT order_id,
           COUNT(*)                   AS item_count,
           SUM(price + freight_value) AS expected_total
    FROM s_items
    GROUP BY order_id
),
pay_agg AS (
    SELECT order_id,
           COUNT(*)           AS payment_count,
           SUM(payment_value) AS paid_total
    FROM s_payments
    GROUP BY order_id
),
joined AS (
    SELECT
        COALESCE(o.order_id, p.order_id)                     AS order_id,
        o.order_id IS NOT NULL                               AS order_exists,
        o.customer_id,
        c.customer_unique_id,
        c.customer_city,
        c.customer_state,
        o.order_status,
        o.order_purchase_timestamp,
        o.order_delivered_customer_date,
        o.order_estimated_delivery_date,
        COALESCE(i.item_count, 0)                            AS item_count,
        COALESCE(p.payment_count, 0)                         AS payment_count,
        CAST(COALESCE(i.expected_total, 0) AS DECIMAL(14,2)) AS expected_total,
        CAST(COALESCE(p.paid_total, 0) AS DECIMAL(14,2))     AS paid_total,
        COALESCE(o.purchase_year, 0)                         AS purchase_year,   -- 0/0 = orphan
        COALESCE(o.purchase_month, 0)                        AS purchase_month
    FROM s_orders o
    LEFT JOIN items_agg i     ON i.order_id = o.order_id
    FULL OUTER JOIN pay_agg p ON p.order_id = o.order_id      -- keeps payments with no order
    LEFT JOIN s_customers c   ON c.customer_id = o.customer_id
)
SELECT
    order_id, customer_id, customer_unique_id, customer_city, customer_state, order_status,
    order_purchase_timestamp, order_delivered_customer_date, order_estimated_delivery_date,
    item_count, payment_count, expected_total, paid_total,
    CAST(paid_total - expected_total AS DECIMAL(14,2)) AS amount_diff,
    -- precedence matters: an order with no items and no payment is UNPAID, not MATCHED
    CASE
        WHEN NOT order_exists                         THEN 'ORPHAN_PAYMENT'
        WHEN paid_total = 0                           THEN 'UNPAID_PENDING'
        WHEN ABS(expected_total - paid_total) <= 0.01 THEN 'MATCHED'
        ELSE 'AMOUNT_MISMATCH'
    END AS reconciliation_status,
    -- SLA fields stay NULL until the order is delivered
    CASE WHEN order_delivered_customer_date IS NOT NULL
         THEN order_delivered_customer_date > order_estimated_delivery_date END AS is_late_delivery,
    CASE WHEN order_delivered_customer_date IS NOT NULL
         THEN CAST(date_diff('day', CAST(order_estimated_delivery_date AS DATE),
                                    CAST(order_delivered_customer_date AS DATE)) AS INTEGER) END AS delivery_delay_days,
    purchase_year,
    purchase_month
FROM joined
