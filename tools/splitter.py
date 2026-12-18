"""Split the Olist CSVs into two incremental batches (Stage 1). Deterministic: seed 42.

  B1 = all orders, order_items, customers + payments of 90% of order_ids
  B2 = payments of the held-back 10% of orders (late gateway callbacks)
       + 5% replayed duplicate rows per table (network retries)
       + ~1% orphan payments (random order_ids that do not exist)
       + ~2% invalid copies per table (null keys, negative amounts, broken timestamps)

Whole orders are held back, not random payment rows: 2,961 orders have several payments,
and splitting those would show AMOUNT_MISMATCH instead of UNPAID_PENDING after Batch 1.
Invalid rows are always new copies; the held-back payments are never touched.

Usage: python tools/splitter.py [raw_dir out_dir]
  default: reads data/raw/, writes data/batches/B1, B2, expected.json (the web demo passes its own dirs)
"""
import json
import pathlib
import sys

import numpy as np
import pandas as pd

ROOT = pathlib.Path(__file__).resolve().parents[1]
RAW, OUT = ((pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])) if len(sys.argv) == 3
            else (ROOT / "data" / "raw", ROOT / "data" / "batches"))
SOURCES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "customers": "olist_customers_dataset.csv",
}
HOLD_BACK, REPLAY, ORPHANS, INVALID = 0.10, 0.05, 0.01, 0.02
rng = np.random.default_rng(42)


def sample(df: pd.DataFrame, frac: float) -> pd.DataFrame:
    idx = np.sort(rng.choice(len(df), size=round(frac * len(df)), replace=False))
    return df.iloc[idx].copy()


def negative(value: str) -> str:
    return f"-{float(value or 0) + 1:.2f}"  # always < 0, even when the original is 0.00


# One mutation per invalid copy, applied round-robin. Each breaks exactly one quarantine rule.
MUTATIONS = {
    "orders": [
        lambda r: r.update(order_id=""),
        lambda r: r.update(order_purchase_timestamp="2017-13-45 25:61:00"),
        lambda r: r.update(order_estimated_delivery_date="not-a-date"),
        lambda r: r.update(order_delivered_customer_date="31/02/2018 99:00"),
    ],
    "order_items": [
        lambda r: r.update(order_id=""),
        lambda r: r.update(price=negative(r["price"])),
        lambda r: r.update(freight_value=negative(r["freight_value"])),
    ],
    "order_payments": [
        lambda r: r.update(order_id=""),
        lambda r: r.update(payment_value="0"),
        lambda r: r.update(payment_value=negative(r["payment_value"])),
    ],
    "customers": [
        lambda r: r.update(customer_id=""),
    ],
}


def invalid_copies(entity: str, df: pd.DataFrame) -> pd.DataFrame:
    rows = sample(df, INVALID).to_dict("records")
    for i, row in enumerate(rows):
        MUTATIONS[entity][i % len(MUTATIONS[entity])](row)
    return pd.DataFrame(rows, columns=df.columns)


def orphan_payments(n: int, columns) -> pd.DataFrame:
    return pd.DataFrame({
        "order_id": [rng.bytes(16).hex() for _ in range(n)],
        "payment_sequential": "1",
        "payment_type": rng.choice(["credit_card", "boleto", "voucher", "debit_card"], n),
        "payment_installments": "1",
        "payment_value": [f"{v:.2f}" for v in rng.uniform(10, 500, n)],
    })[list(columns)]


def cents(values: pd.Series) -> pd.Series:
    return (pd.to_numeric(values, errors="coerce").fillna(0) * 100).round().astype("int64")


def final_statuses(orders: pd.DataFrame, items: pd.DataFrame, payments: pd.DataFrame) -> dict:
    """Statuses once everything is loaded, in exact integer cents (mirrors pipeline/sql/gold_fact.sql).
    Float math would misclassify orders whose difference is exactly 0.01."""
    valid = payments[pd.to_numeric(payments["payment_value"], errors="coerce") > 0]  # <= 0 is quarantined
    paid = cents(valid["payment_value"]).groupby(valid["order_id"]).sum()
    due = (cents(items["price"]) + cents(items["freight_value"])).groupby(items["order_id"]).sum()
    ids = pd.Index(orders["order_id"].unique())
    paid_o, due_o = paid.reindex(ids, fill_value=0), due.reindex(ids, fill_value=0)
    unpaid = int((paid_o == 0).sum())
    matched = int(((paid_o != 0) & ((due_o - paid_o).abs() <= 1)).sum())
    return {"matched": matched, "amount_mismatch": len(ids) - unpaid - matched, "unpaid_pending": unpaid,
            "orphan_payment": int((~paid.index.isin(ids)).sum())}


def write_batch(batch_id: str, tables: dict) -> None:
    folder = OUT / batch_id
    folder.mkdir(parents=True, exist_ok=True)
    for entity, df in tables.items():
        df.to_csv(folder / f"{entity}.csv", index=False)
    manifest = {"batch_id": batch_id, "files": {f"{e}.csv": {"rows": len(df)} for e, df in tables.items()}}
    (folder / "_manifest.json").write_text(json.dumps(manifest, indent=2))
    print(f"{batch_id}: " + ", ".join(f"{e}={len(df):,}" for e, df in tables.items()))


def main() -> None:
    src = {e: pd.read_csv(RAW / f, dtype=str, keep_default_na=False) for e, f in SOURCES.items()}
    pay = src["order_payments"]

    paying_orders = np.sort(pay["order_id"].unique())
    held = set(rng.choice(paying_orders, size=round(HOLD_BACK * len(paying_orders)), replace=False))
    b1 = {
        "orders": src["orders"],
        "customers": src["customers"],
        "order_items": src["order_items"],
        "order_payments": pay[~pay["order_id"].isin(held)],
    }
    held_payments = pay[pay["order_id"].isin(held)]
    replays = {e: sample(df, REPLAY) for e, df in b1.items()}
    invalid = {e: invalid_copies(e, df) for e, df in b1.items()}
    orphans = orphan_payments(round(ORPHANS * len(pay)), pay.columns)

    b2 = {e: pd.concat([replays[e], invalid[e]]) for e in b1}
    b2["order_payments"] = pd.concat([held_payments, replays["order_payments"], orphans, invalid["order_payments"]])
    b2 = {e: df.sample(frac=1, random_state=42) for e, df in b2.items()}  # arrival order is not sorted

    write_batch("B1", b1)
    write_batch("B2", b2)

    b1_paid = b1["order_payments"][pd.to_numeric(b1["order_payments"]["payment_value"]) > 0]["order_id"].unique()
    expected = {
        "source_rows": {e: len(df) for e, df in src.items()},
        "held_back_orders": len(held),
        "held_back_payment_rows": len(held_payments),
        "orphan_payments": len(orphans),
        "replayed_rows": {e: len(df) for e, df in replays.items()},
        "invalid_rows_injected": {e: len(df) for e, df in invalid.items()},
        "unpaid_pending_after_b1": int(len(src["orders"]) - src["orders"]["order_id"].isin(b1_paid).sum()),
        "after_b2": final_statuses(src["orders"], src["order_items"], pd.concat([pay, orphans])),
    }
    (OUT / "expected.json").write_text(json.dumps(expected, indent=2))
    print("expected:", json.dumps(expected))


if __name__ == "__main__":
    main()
