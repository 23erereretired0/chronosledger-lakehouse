"""Run the pipeline on this laptop against data/lake/ (no Azure), through the same entry point
the Azure Function uses: an Event Grid-shaped message -> steps.parse_event -> steps.handle_blob.

  python pipeline/local_run.py demo        reset, B1, B2, re-upload B2, poison + answer-key checks
  python pipeline/local_run.py reset       delete data/lake
  python pipeline/local_run.py run B1      "upload" data/batches/B1 (data files first, manifest last)
  python pipeline/local_run.py replay B2   re-send only B2's manifest
  python pipeline/local_run.py poison      a malformed file + a junk message (DLQ path)
  python pipeline/local_run.py report      status counts, quarantine, KPIs, payment mix, runs
"""
import json
import logging
import os
import pathlib
import shutil
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
os.environ.setdefault("LAKE_LOCAL_ROOT", str(ROOT / "data" / "lake"))
os.environ.pop("LAKE_ACCOUNT_NAME", None)  # never touch Azure from here

import duckdb  # noqa: E402
from deltalake import DeltaTable  # noqa: E402

import steps  # noqa: E402
from tables import TABLES  # noqa: E402

BATCHES = ROOT / "data" / "batches"
LAKE = pathlib.Path(os.environ["LAKE_LOCAL_ROOT"])
FAILURES = []


def event_body(container: str, path: str) -> str:
    return json.dumps({"eventType": "Microsoft.Storage.BlobCreated", "data": {"api": "PutBlob"},
                       "subject": f"/blobServices/default/containers/{container}/blobs/{path}"})


def deliver(body: str):
    """What the Function does with one Service Bus message (a rejection would be dead-lettered)."""
    source = "message_local"
    try:
        container, path = steps.parse_event(body)
        source = f"{container}/{path}"
        return steps.handle_blob(container, path)
    except steps.FileRejected as exc:
        steps.record_rejection(source, str(exc), body_preview=body[:300])
        print(f"  -> rejected, would be dead-lettered: {exc}")
        return None


def upload(batch_id: str, manifest_only: bool = False) -> dict:
    src, dst = BATCHES / batch_id, LAKE / "bronze" / f"batch_id={batch_id}"
    if not src.exists():
        sys.exit(f"{src} not found - run: python tools/splitter.py")
    dst.mkdir(parents=True, exist_ok=True)
    for f in [] if manifest_only else sorted(src.glob("*.csv")):
        shutil.copyfile(f, dst / f.name)
        deliver(event_body("bronze", f"batch_id={batch_id}/{f.name}"))
    shutil.copyfile(src / "_manifest.json", dst / "_manifest.json")
    summary = deliver(event_body("bronze", f"batch_id={batch_id}/_manifest.json"))
    print(f"\n{batch_id}: " + ", ".join(f"{k}={summary[k]:,}" for k in (
        "rows_read", "rows_quarantined", "rows_inserted", "rows_updated", "matched", "amount_mismatch",
        "unpaid_pending", "orphan_payment")) + f", paid_total={summary['paid_total']}, {summary['duration_s']}s")
    return summary


def poison() -> None:
    bad = LAKE / "bronze" / "batch_id=POISON" / "orders.csv"
    bad.parent.mkdir(parents=True, exist_ok=True)
    bad.write_text("this,is,not\nthe,orders,file\n")
    print("malformed file:")
    deliver(event_body("bronze", "batch_id=POISON/orders.csv"))
    print("junk message:")
    deliver("hello, I am not an Event Grid event")


def reset() -> None:
    shutil.rmtree(LAKE, ignore_errors=True)
    print(f"reset {LAKE}")


def check(ok: bool, label: str) -> None:
    print(("  PASS  " if ok else "  FAIL  ") + label)
    if not ok:
        FAILURES.append(label)


def report() -> None:
    con = duckdb.connect()

    def show(title: str, container: str, table: str, sql: str) -> None:
        tbl = steps.read_table(container, table)
        if tbl is None:
            return
        con.register("t", tbl)
        print(f"\n== {title}")
        print(con.sql(sql))
        con.unregister("t")

    show("reconciliation status (gold)", "gold", steps.FACT,
         "SELECT reconciliation_status, count(*) AS orders, sum(expected_total) AS expected, "
         "sum(paid_total) AS paid FROM t GROUP BY 1 ORDER BY 2 DESC")
    for entity in TABLES:
        show(f"quarantine/rows/{entity}", "quarantine", f"rows/{entity}",
             "SELECT _batch_id, error_reason, count(*) AS n FROM t GROUP BY 1, 2 ORDER BY 1, 3 DESC")
    show("KPIs 2017-11, top 5 states", "gold", steps.KPIS,
         "SELECT customer_state, total_orders, gmv_expected_total, unique_customers, mismatch_rate_pct, "
         "late_delivery_rate_pct FROM t WHERE purchase_year = 2017 AND purchase_month = 11 "
         "ORDER BY total_orders DESC LIMIT 5")
    show("payment-method breakdown (silver)", "silver", "order_payments",
         "SELECT payment_type, count(*) AS transactions, sum(payment_value) AS total_payment_value "
         "FROM t GROUP BY 1 ORDER BY 2 DESC")
    show("pipeline runs (gold/_runs)", "gold", steps.RUNS,
         "SELECT batch_id, started_at, rows_read, rows_quarantined, rows_inserted, rows_updated, "
         "unpaid_pending, matched, amount_mismatch, orphan_payment, paid_total FROM t ORDER BY started_at")
    fact_uri = steps.lake.table_uri("gold", steps.FACT)
    if DeltaTable.is_deltatable(fact_uri):
        ds = DeltaTable(fact_uri).to_pyarrow_dataset()
        month = (steps.pc.field("purchase_year") == 2017) & (steps.pc.field("purchase_month") == 11)
        size = lambda frags: sum(os.path.getsize(os.path.join(fact_uri, f.path)) for f in frags)  # noqa: E731
        everything, one = list(ds.get_fragments()), list(ds.get_fragments(filter=month))
        print(f"\n== partition pruning preview (gold fact): all months = {len(everything)} files, "
              f"{size(everything) / 1e6:.1f} MB | 2017-11 only = {len(one)} file(s), {size(one) / 1e6:.1f} MB")
    print("\n== Delta protocol (Synapse serverless needs reader v1)")
    for container, name in steps.all_tables():
        uri = steps.lake.table_uri(container, name)
        if DeltaTable.is_deltatable(uri):
            p = DeltaTable(uri).protocol()
            print(f"  {container}/{name}: reader v{p.min_reader_version}, writer v{p.min_writer_version}")


def demo() -> None:
    expected = json.loads((BATCHES / "expected.json").read_text())
    reset()

    print("\n### Batch 1")
    b1 = upload("B1")
    check(b1["unpaid_pending"] == expected["unpaid_pending_after_b1"],
          f"after B1 UNPAID_PENDING = {b1['unpaid_pending']:,} (expected {expected['unpaid_pending_after_b1']:,})")

    print("\n### Batch 2")
    b2 = upload("B2")
    for status, want in expected["after_b2"].items():
        check(b2[status] == want, f"after B2 {status} = {b2[status]:,} (expected {want:,})")
    for run in (b1, b2):
        for e in run["details"]["entities"]:
            check(e["rows_read"] == e["rows_valid"] + e["rows_quarantined"],
                  f"{run['batch_id']} {e['entity']}: read {e['rows_read']:,} = valid {e['rows_valid']:,}"
                  f" + quarantined {e['rows_quarantined']:,}")
    injected = sum(expected["invalid_rows_injected"].values())
    check(b2["rows_quarantined"] >= injected,
          f"B2 quarantined {b2['rows_quarantined']:,} >= injected invalid {injected:,}")

    print("\n### Re-upload Batch 2 (idempotency)")
    b2_again = upload("B2")
    check(b2_again["rows_inserted"] == 0 and b2_again["rows_updated"] == 0,
          f"re-upload inserted {b2_again['rows_inserted']} / updated {b2_again['rows_updated']}")
    for key in ("fact_rows", "gmv_total", "paid_total", "matched", "unpaid_pending"):
        check(b2_again[key] == b2[key], f"{key} unchanged ({b2[key]})")
    quarantine = steps.read_table("quarantine", "rows/order_payments")
    check(quarantine.num_rows == b1["details"]["entities"][-1]["rows_quarantined"]
          + b2["details"]["entities"][-1]["rows_quarantined"], "quarantine not duplicated by the replay")

    print("\n### Poison file + junk message")
    poison()
    rejected = sorted(p.name for p in (LAKE / "quarantine" / "files").glob("*.json"))
    check(len(rejected) >= 2, f"quarantine/files has the rejections: {rejected}")

    report()
    print(f"\n{'ALL CHECKS PASSED' if not FAILURES else f'{len(FAILURES)} CHECK(S) FAILED'}")
    sys.exit(1 if FAILURES else 0)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")  # DuckDB tables use box-drawing characters
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    cmd, arg = (sys.argv[1:] + ["", ""])[:2]
    if cmd == "demo":
        demo()
    elif cmd == "reset":
        reset()
    elif cmd == "run" and arg:
        upload(arg)
    elif cmd == "replay" and arg:
        upload(arg, manifest_only=True)
    elif cmd == "poison":
        poison()
    elif cmd == "report":
        report()
    else:
        print(__doc__)
