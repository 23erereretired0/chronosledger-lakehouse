"""Data contract for every source table.

Adding a table or a quality rule is a config edit here, not new code.
Rules are SQL predicates (DuckDB) over the raw text columns: a row that matches a rule
is quarantined with that rule's name in error_reason. Rules live only in this file,
never in uploaded data.
"""

PARTITION_COLS = ["purchase_year", "purchase_month"]
PARKED = (0, 0)  # partition for rows whose order is unknown (e.g. orphan payments)

# Orders first: the other tables take their partition from their order.
PROCESS_ORDER = ["orders", "customers", "order_items", "order_payments"]

_OPTIONAL_TS = ["order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date"]
_MONEY = "DECIMAL(12,2)"

TABLES = {
    "orders": {
        "columns": [
            "order_id", "customer_id", "order_status", "order_purchase_timestamp",
            "order_approved_at", "order_delivered_carrier_date",
            "order_delivered_customer_date", "order_estimated_delivery_date",
        ],
        "key": ["order_id"],
        "types": {c: "TIMESTAMP" for c in ["order_purchase_timestamp", "order_estimated_delivery_date", *_OPTIONAL_TS]},
        "partition_from": None,  # its own order_purchase_timestamp
        "rules": {
            "MISSING_KEY": "order_id IS NULL OR customer_id IS NULL",
            "BAD_PURCHASE_TS": "TRY_CAST(order_purchase_timestamp AS TIMESTAMP) IS NULL",
            "BAD_ESTIMATED_TS": "TRY_CAST(order_estimated_delivery_date AS TIMESTAMP) IS NULL",
            **{f"BAD_TIMESTAMP:{c}": f"{c} IS NOT NULL AND TRY_CAST({c} AS TIMESTAMP) IS NULL" for c in _OPTIONAL_TS},
        },
    },
    "customers": {
        "columns": ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
        "key": ["customer_id"],
        "types": {},  # zip prefix stays text (leading zeros)
        "partition_from": ("customer_id", "customer_id"),  # (column here, column in orders)
        "rules": {
            "MISSING_KEY": "customer_id IS NULL",
        },
    },
    "order_items": {
        "columns": ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"],
        "key": ["order_id", "order_item_id"],
        "types": {"order_item_id": "INTEGER", "shipping_limit_date": "TIMESTAMP", "price": _MONEY, "freight_value": _MONEY},
        "partition_from": ("order_id", "order_id"),
        "rules": {
            "MISSING_KEY": "order_id IS NULL OR TRY_CAST(order_item_id AS INTEGER) IS NULL",
            "BAD_PRICE": f"TRY_CAST(price AS {_MONEY}) IS NULL",
            "NEGATIVE_PRICE": f"TRY_CAST(price AS {_MONEY}) < 0",
            "BAD_FREIGHT": f"TRY_CAST(freight_value AS {_MONEY}) IS NULL",
            "NEGATIVE_FREIGHT": f"TRY_CAST(freight_value AS {_MONEY}) < 0",
            "BAD_TIMESTAMP:shipping_limit_date":
                "shipping_limit_date IS NOT NULL AND TRY_CAST(shipping_limit_date AS TIMESTAMP) IS NULL",
        },
    },
    "order_payments": {
        "columns": ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"],
        "key": ["order_id", "payment_sequential"],
        "types": {"payment_sequential": "INTEGER", "payment_installments": "INTEGER", "payment_value": _MONEY},
        "partition_from": ("order_id", "order_id"),
        "rules": {
            "MISSING_KEY": "order_id IS NULL OR TRY_CAST(payment_sequential AS INTEGER) IS NULL",
            "BAD_PAYMENT_VALUE": f"TRY_CAST(payment_value AS {_MONEY}) IS NULL",
            "NON_POSITIVE_PAYMENT": f"TRY_CAST(payment_value AS {_MONEY}) <= 0",
            "BAD_INSTALLMENTS":
                "payment_installments IS NOT NULL AND TRY_CAST(payment_installments AS INTEGER) IS NULL",
        },
    },
}

# Silver tables, in the names the gold SQL uses.
GOLD_INPUTS = {"orders": "s_orders", "customers": "s_customers", "order_items": "s_items", "order_payments": "s_payments"}
