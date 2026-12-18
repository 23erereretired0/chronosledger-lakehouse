"""ChronosLedger pipeline: bronze CSV -> quarantine / silver -> gold, as plain functions.

function_app.py (Azure) and local_run.py (laptop) both call handle_blob(); this module never
knows which one is running it. The code follows three rules:
  1. A bad row goes to quarantine with error_reason. A bad file raises FileRejected (-> DLQ).
  2. Every write is idempotent: MERGE on natural key + row hash, or replace whole partitions.
  3. One writer at a time (enforced by the Function's scaling settings, not by this code).
"""
import datetime as dt
import json
import logging
import os
import pathlib
import re
import tempfile
import time
import uuid

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable, write_deltalake

import lake
from tables import GOLD_INPUTS, PARKED, PARTITION_COLS, PROCESS_ORDER, TABLES

SQL_DIR = pathlib.Path(__file__).parent / "sql"
BLOB_PATH = re.compile(r"^batch_id=(?P<batch>[A-Za-z0-9_-]{1,40})/(?P<name>[^/]+)$")
SUBJECT = re.compile(r"^/blobServices/default/containers/(?P<container>[^/]+)/blobs/(?P<path>.+)$")
HEAD_BYTES = 65536
FACT, KPIS, RUNS = "fact_order_reconciliation", "agg_state_monthly_kpis", "_runs"
META_TYPES = {"_row_hash": "VARCHAR", "_batch_id": "VARCHAR", "_source_file": "VARCHAR",
              "_ingested_at": "TIMESTAMP", "purchase_year": "INTEGER", "purchase_month": "INTEGER"}
log = logging.getLogger("chronos")


class FileRejected(Exception):
    """The whole file or message cannot be processed. Raised up to the Function -> DLQ."""


def log_event(event: str, **fields) -> None:
    """One structured JSON line (App Insights `traces` in Azure)."""
    log.info(json.dumps({"event": event, **fields}, default=str))


# ---------------------------------------------------------------- entry points

def parse_event(body: str) -> tuple[str, str]:
    """Event Grid BlobCreated event (one per Service Bus message) -> (container, blob path)."""
    try:
        event = json.loads(body)
        if isinstance(event, list) and len(event) == 1:
            event = event[0]
        subject = event["subject"]
    except (ValueError, KeyError, TypeError) as exc:
        raise FileRejected(f"NOT_AN_EVENT_GRID_EVENT: {exc}") from None
    match = SUBJECT.match(subject) if isinstance(subject, str) else None
    if not match:
        raise FileRejected(f"UNEXPECTED_SUBJECT: {subject}")
    return match["container"], match["path"]


def handle_blob(container: str, path: str) -> dict:
    """One BlobCreated event. Data file -> cheap schema gate. Manifest -> run the whole batch."""
    if container != "bronze":
        raise FileRejected(f"WRONG_CONTAINER: {container}")
    match = BLOB_PATH.match(path)
    if not match:
        raise FileRejected(f"UNSUPPORTED_PATH: {path}")
    batch_id, name = match["batch"], match["name"]
    if name == "_manifest.json":
        return run_batch(batch_id)
    entity = entity_for(name)
    try:
        check_header(lake.read_bytes("bronze", path, length=HEAD_BYTES), entity, name)
    except FileNotFoundError:
        raise FileRejected(f"MISSING_FILE: {path}") from None
    log_event("file_accepted", batch_id=batch_id, file=name)
    return {"event": "file_accepted", "batch_id": batch_id, "file": name}


def record_rejection(source: str, reason: str, **extra) -> None:
    """Write quarantine/files/<source>.json so a rejected file or message has a readable reason."""
    safe = re.sub(r"[^A-Za-z0-9_.=-]+", "_", source)[:150]
    doc = {"source": source, "reason": reason, "rejected_at": utc_now().isoformat() + "Z", **extra}
    lake.write_bytes("quarantine", f"files/{safe}.json", json.dumps(doc, indent=2).encode())
    log_event("file_rejected", source=source, reason=reason)


# ---------------------------------------------------------------- file checks

def entity_for(name: str) -> str:
    entity = name[:-4] if name.endswith(".csv") else None
    if entity not in TABLES:
        raise FileRejected(f"UNKNOWN_FILE: {name}")
    return entity


def check_header(head: bytes, entity: str, name: str) -> None:
    if b"\n" not in head and len(head) >= HEAD_BYTES:
        raise FileRejected(f"NO_HEADER_LINE: {name}")
    try:
        line = head.split(b"\n", 1)[0].decode("utf-8-sig").strip()
    except UnicodeDecodeError:
        raise FileRejected(f"NOT_UTF8_TEXT: {name}") from None
    found = [c.strip().strip('"') for c in line.split(",")]
    if sorted(found) != sorted(TABLES[entity]["columns"]):
        raise FileRejected(f"HEADER_MISMATCH: {name} has columns {found[:12]}")


def load_manifest(batch_id: str) -> dict:
    """{file name: expected row count}. The manifest is uploaded last and marks the batch complete."""
    try:
        manifest = json.loads(lake.read_bytes("bronze", f"batch_id={batch_id}/_manifest.json"))
        return {name: int(info["rows"]) for name, info in manifest["files"].items()}
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise FileRejected(f"BAD_MANIFEST: {exc}") from None


# ---------------------------------------------------------------- the batch

def run_batch(batch_id: str) -> dict:
    started, started_at = time.time(), utc_now()
    try:
        expected_rows = load_manifest(batch_id)
        con = new_connection()
        entity_stats, rejected, touched, index_loaded = [], [], set(), False
        for name in sorted(set(expected_rows) - {f"{e}.csv" for e in PROCESS_ORDER}):
            rejected.append(name)
            record_rejection(f"bronze/batch_id={batch_id}/{name}", f"UNKNOWN_FILE_IN_MANIFEST: {name}")
        for entity in PROCESS_ORDER:
            name = f"{entity}.csv"
            if name not in expected_rows:
                continue
            if entity != "orders" and not index_loaded:
                load_orders_index(con)  # orders of this batch are merged by now
                index_loaded = True
            try:
                stats, parts = process_file(con, batch_id, entity, expected_rows[name], started_at)
            except (FileRejected, FileNotFoundError) as exc:
                rejected.append(name)
                record_rejection(f"bronze/batch_id={batch_id}/{name}", str(exc))
                continue
            entity_stats.append(stats)
            touched |= parts
        load_orders_index(con)
        touched |= resolve_parked(con)
        if touched:
            rebuild_gold(con, touched)
            compact_all()
        totals = {k: sum(s[k] for s in entity_stats)
                  for k in ("rows_read", "rows_valid", "rows_quarantined", "rows_inserted", "rows_updated")}
        summary = {
            "run_id": uuid.uuid4().hex[:12], "batch_id": batch_id,
            "started_at": started_at.replace(tzinfo=dt.timezone.utc),
            "duration_s": round(time.time() - started, 2), "files_rejected": len(rejected), **totals,
            "partitions_rebuilt": len(touched), **gold_summary(con),
            "details": {"entities": entity_stats, "rejected_files": rejected, "partitions": sorted(touched)},
        }
        write_run_log(summary)
        log_event("batch_complete", **{k: v for k, v in summary.items() if k != "details"})
        return summary
    except Exception as exc:
        log_event("batch_failed", batch_id=batch_id, error=str(exc)[:1000])
        raise


def process_file(con, batch_id: str, entity: str, expected_rows: int, ingested_at) -> tuple[dict, set]:
    """Validate -> quarantine -> dedupe + type -> attach partition -> MERGE into silver."""
    cfg, name = TABLES[entity], f"{entity}.csv"
    blob = f"batch_id={batch_id}/{name}"
    check_header(lake.read_bytes("bronze", blob, length=HEAD_BYTES), entity, name)
    path = lake.local_file("bronze", blob)
    try:
        read_csv(con, path)
    finally:
        if lake.is_azure():
            pathlib.Path(path).unlink(missing_ok=True)
    rows_read = scalar(con, "SELECT count(*) FROM raw") + scalar(con, "SELECT count(*) FROM malformed")
    if rows_read != expected_rows:
        raise FileRejected(f"ROW_COUNT_MISMATCH: {name} manifest={expected_rows} read={rows_read}")

    meta = f"'{batch_id}' AS _batch_id, '{name}' AS _source_file, TIMESTAMP '{ingested_at}' AS _ingested_at"
    con.execute(f"CREATE OR REPLACE TABLE checked AS SELECT *, {reason_sql(cfg['rules'])} AS error_reason FROM raw")
    quarantined = quarantine_rows(con, entity, batch_id, meta)
    rows_valid = scalar(con, "SELECT count(*) FROM checked WHERE error_reason IS NULL")
    con.execute(clean_sql(cfg, meta))
    rows_unique = scalar(con, "SELECT count(*) FROM clean")
    attach_partition(con, cfg)
    inserted, updated, parts = merge_into_silver(con, entity)

    if rows_read != rows_valid + quarantined:  # every row is either in silver's input or in quarantine
        log_event("conservation_violated", entity=entity, rows_read=rows_read, valid=rows_valid, quarantined=quarantined)
    stats = {"entity": entity, "rows_read": rows_read, "rows_valid": rows_valid, "rows_quarantined": quarantined,
             "duplicates_in_batch": rows_valid - rows_unique, "rows_inserted": inserted, "rows_updated": updated,
             "rows_unchanged": rows_unique - inserted - updated}
    log_event("file_processed", batch_id=batch_id, **stats)
    return stats, parts


# ---------------------------------------------------------------- SQL builders

def read_csv(con, path: str) -> None:
    """All columns as text, so broken values survive into quarantine. Unparseable lines -> `malformed`."""
    con.execute("DROP TABLE IF EXISTS rej_errors; DROP TABLE IF EXISTS rej_scans")
    con.execute(f"""
        CREATE OR REPLACE TABLE raw AS
        SELECT *, row_number() OVER () AS _source_row
        FROM read_csv('{sql_text(path)}', header = true, all_varchar = true, delim = ',', quote = '"',
                      escape = '"', store_rejects = true, rejects_table = 'rej_errors', rejects_scan = 'rej_scans')""")
    con.execute("""
        CREATE OR REPLACE TABLE malformed AS
        SELECT CAST(line AS BIGINT) AS _source_row, any_value(csv_line) AS _raw_line,
               'MALFORMED_ROW:' || string_agg(DISTINCT CAST(error_type AS VARCHAR), ';') AS error_reason
        FROM rej_errors GROUP BY line""")


def reason_sql(rules: dict) -> str:
    """Every failed rule name, ';'-joined; NULL when the row passes all rules."""
    cases = ", ".join(f"CASE WHEN ({cond}) THEN '{name}' END" for name, cond in rules.items())
    return f"NULLIF(concat_ws(';', {cases}), '')"


def clean_sql(cfg: dict, meta: str) -> str:
    """Valid rows only, one per natural key (last occurrence wins), typed, with a hash of the raw values."""
    typed = ", ".join(f"TRY_CAST({c} AS {cfg['types'][c]}) AS {c}" if c in cfg["types"] else c for c in cfg["columns"])
    row_hash = "md5(concat_ws('|', " + ", ".join(f"COALESCE({c}, '<null>')" for c in cfg["columns"]) + "))"
    return f"""
        CREATE OR REPLACE TABLE clean AS
        SELECT {typed}, _row_hash, {meta}
        FROM (SELECT *, {row_hash} AS _row_hash FROM checked WHERE error_reason IS NULL
              QUALIFY row_number() OVER (PARTITION BY {', '.join(cfg['key'])} ORDER BY _source_row DESC) = 1)"""


def attach_partition(con, cfg: dict) -> None:
    """Orders: own purchase month. Others: their order's month, or PARKED (0/0) if the order is unknown."""
    if cfg["partition_from"] is None:
        con.execute("""
            CREATE OR REPLACE TABLE src AS
            SELECT *, CAST(year(order_purchase_timestamp) AS INTEGER) AS purchase_year,
                      CAST(month(order_purchase_timestamp) AS INTEGER) AS purchase_month
            FROM clean""")
        return
    here, there = cfg["partition_from"]
    con.execute(f"""
        CREATE OR REPLACE TABLE src AS
        SELECT c.*, COALESCE(i.purchase_year, {PARKED[0]}) AS purchase_year,
                    COALESCE(i.purchase_month, {PARKED[1]}) AS purchase_month
        FROM clean c LEFT JOIN ({index_sql(there)}) i ON i.{there} = c.{here}""")


def index_sql(column: str) -> str:
    """order_id / customer_id -> (purchase_year, purchase_month), one row per key."""
    return f"""SELECT {column}, purchase_year, purchase_month FROM orders_index
               QUALIFY row_number() OVER (PARTITION BY {column} ORDER BY purchase_year, purchase_month) = 1"""


# ---------------------------------------------------------------- silver + quarantine writes

def quarantine_rows(con, entity: str, batch_id: str, meta: str) -> int:
    """Replace this batch's slice of quarantine/rows/<entity>, so a replayed batch never duplicates it."""
    cols = TABLES[entity]["columns"]
    tbl = con.sql(f"""
        SELECT {', '.join(cols)}, error_reason, CAST(NULL AS VARCHAR) AS _raw_line, _source_row, {meta}
        FROM checked WHERE error_reason IS NOT NULL
        UNION ALL
        SELECT {', '.join(f'CAST(NULL AS VARCHAR) AS {c}' for c in cols)}, error_reason, _raw_line, _source_row, {meta}
        FROM malformed""").to_arrow_table()
    replace_where(lake.table_uri("quarantine", f"rows/{entity}"), add_utc(tbl), f"_batch_id = '{batch_id}'", ["_batch_id"])
    return tbl.num_rows


def merge_into_silver(con, entity: str) -> tuple[int, int, set]:
    """MERGE only rows that are new or whose hash changed. Returns (inserted, updated, touched partitions)."""
    keys = TABLES[entity]["key"]
    uri, so = lake.table_uri("silver", entity), lake.storage_options()
    target = read_table("silver", entity, columns=keys + ["_row_hash", *PARTITION_COLS])
    if target is None:
        con.execute(f"CREATE OR REPLACE TABLE target AS SELECT {', '.join(keys)}, _row_hash, "
                    f"purchase_year, purchase_month FROM src LIMIT 0")
    else:
        put_table(con, "target", target)
    con.execute(f"""
        CREATE OR REPLACE TABLE changed AS
        SELECT s.*, t._row_hash IS NOT NULL AS _is_update,
               t.purchase_year AS _old_year, t.purchase_month AS _old_month
        FROM src s LEFT JOIN target t USING ({', '.join(keys)})
        WHERE t._row_hash IS NULL OR t._row_hash <> s._row_hash""")
    inserted = scalar(con, "SELECT count(*) FROM changed WHERE NOT _is_update")
    updated = scalar(con, "SELECT count(*) FROM changed WHERE _is_update")
    parts = {tuple(p) for p in con.execute(
        "SELECT purchase_year, purchase_month FROM changed "
        "UNION SELECT _old_year, _old_month FROM changed WHERE _is_update").fetchall()}
    rows = add_utc(con.sql("SELECT * EXCLUDE (_is_update, _old_year, _old_month) FROM changed").to_arrow_table())
    if target is None:
        write_deltalake(uri, rows, mode="overwrite", partition_by=PARTITION_COLS, storage_options=so)
    elif rows.num_rows:
        merge_on_keys(uri, rows, keys)
    return inserted, updated, parts


def merge_on_keys(uri: str, rows: pa.Table, keys: list) -> None:
    predicate = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable(uri, storage_options=lake.storage_options())
     .merge(rows, predicate, source_alias="s", target_alias="t")
     .when_matched_update_all().when_not_matched_insert_all().execute())


def resolve_parked(con) -> set:
    """Rows parked in 0/0 whose order has arrived since move to the order's month."""
    touched = set()
    for entity, cfg in TABLES.items():
        if cfg["partition_from"] is None:
            continue
        parked = read_table("silver", entity, parts={PARKED})
        if parked is None or parked.num_rows == 0:
            continue
        put_table(con, "parked", parked)
        here, there = cfg["partition_from"]
        con.execute(f"""
            CREATE OR REPLACE TABLE resolved AS
            SELECT p.* EXCLUDE (purchase_year, purchase_month), i.purchase_year, i.purchase_month
            FROM parked p JOIN ({index_sql(there)}) i ON i.{there} = p.{here}""")
        if scalar(con, "SELECT count(*) FROM resolved") == 0:
            continue
        rows = add_utc(con.sql("SELECT * FROM resolved").to_arrow_table())
        merge_on_keys(lake.table_uri("silver", entity), rows, cfg["key"])
        touched |= {PARKED} | {tuple(p) for p in con.execute(
            "SELECT DISTINCT purchase_year, purchase_month FROM resolved").fetchall()}
        log_event("parked_rows_resolved", entity=entity, rows=rows.num_rows)
    return touched


def load_orders_index(con) -> None:
    tbl = read_table("silver", "orders", columns=["order_id", "customer_id", *PARTITION_COLS])
    if tbl is None:
        con.execute("CREATE OR REPLACE TABLE orders_index "
                    "(order_id VARCHAR, customer_id VARCHAR, purchase_year INTEGER, purchase_month INTEGER)")
    else:
        put_table(con, "orders_index", tbl)


# ---------------------------------------------------------------- gold

def rebuild_gold(con, parts: set) -> None:
    """Recompute only the touched partitions of both gold tables from the same silver partitions."""
    for entity, alias in GOLD_INPUTS.items():
        tbl = read_table("silver", entity, parts=parts)
        if tbl is None:
            con.execute(empty_silver_ddl(entity, alias))
        else:
            put_table(con, alias, tbl)
    con.execute("CREATE OR REPLACE TABLE fact AS\n" + (SQL_DIR / "gold_fact.sql").read_text())
    con.execute("CREATE OR REPLACE TABLE kpis AS\n" + (SQL_DIR / "gold_kpis.sql").read_text())
    replace_partitions(FACT, con.sql("SELECT * FROM fact").to_arrow_table(), parts)
    replace_partitions(KPIS, con.sql("SELECT * FROM kpis").to_arrow_table(), parts - {PARKED})
    log_event("gold_rebuilt", partitions=len(parts))


def replace_partitions(name: str, tbl: pa.Table, parts: set) -> None:
    if not parts:
        return
    predicate = " OR ".join(f"(purchase_year = {y} AND purchase_month = {m})" for y, m in sorted(parts))
    replace_where(lake.table_uri("gold", name), add_utc(tbl), predicate, PARTITION_COLS)


def gold_summary(con) -> dict:
    """Status counts and totals of the whole fact table, logged with every run (before/after proof)."""
    tbl = read_table("gold", FACT, columns=["reconciliation_status", "expected_total", "paid_total"])
    if tbl is None:
        con.execute("CREATE OR REPLACE TABLE fact_all (reconciliation_status VARCHAR, "
                    "expected_total DECIMAL(14,2), paid_total DECIMAL(14,2))")
    else:
        put_table(con, "fact_all", tbl)
    cur = con.execute("""
        SELECT count(*) AS fact_rows,
               count(*) FILTER (WHERE reconciliation_status = 'MATCHED')         AS matched,
               count(*) FILTER (WHERE reconciliation_status = 'AMOUNT_MISMATCH') AS amount_mismatch,
               count(*) FILTER (WHERE reconciliation_status = 'UNPAID_PENDING')  AS unpaid_pending,
               count(*) FILTER (WHERE reconciliation_status = 'ORPHAN_PAYMENT')  AS orphan_payment,
               CAST(COALESCE(sum(expected_total), 0) AS DECIMAL(18,2))           AS gmv_total,
               CAST(COALESCE(sum(paid_total), 0) AS DECIMAL(18,2))               AS paid_total
        FROM fact_all""")
    return dict(zip([d[0] for d in cur.description], cur.fetchall()[0]))


RUN_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("batch_id", pa.string()), ("started_at", pa.timestamp("us", tz="UTC")),
    ("duration_s", pa.float64()), ("files_rejected", pa.int64()), ("rows_read", pa.int64()),
    ("rows_valid", pa.int64()), ("rows_quarantined", pa.int64()), ("rows_inserted", pa.int64()),
    ("rows_updated", pa.int64()), ("partitions_rebuilt", pa.int64()), ("fact_rows", pa.int64()),
    ("matched", pa.int64()), ("amount_mismatch", pa.int64()), ("unpaid_pending", pa.int64()),
    ("orphan_payment", pa.int64()), ("gmv_total", pa.decimal128(18, 2)), ("paid_total", pa.decimal128(18, 2)),
    ("details", pa.string()),
])


def write_run_log(summary: dict) -> None:
    row = {f.name: [summary[f.name]] for f in RUN_SCHEMA if f.name != "details"}
    row["details"] = [json.dumps(summary["details"], default=str)]
    write_deltalake(lake.table_uri("gold", RUNS), pa.table(row, schema=RUN_SCHEMA), mode="append",
                    storage_options=lake.storage_options())


# ---------------------------------------------------------------- maintenance

def all_tables() -> list:
    return ([("silver", e) for e in TABLES] + [("quarantine", f"rows/{e}") for e in TABLES]
            + [("gold", FACT), ("gold", KPIS), ("gold", RUNS)])


def compact_all() -> None:
    """Merge small files left by MERGE / partition replace (keeps scans fast as data grows)."""
    for container, name in [("silver", e) for e in TABLES] + [("gold", FACT), ("gold", KPIS)]:
        uri, so = lake.table_uri(container, name), lake.storage_options()
        if DeltaTable.is_deltatable(uri, so):
            DeltaTable(uri, storage_options=so).optimize.compact()


def vacuum_all() -> None:
    """Delete files no longer referenced by any Delta version newer than 7 days (weekly timer)."""
    for container, name in all_tables():
        uri, so = lake.table_uri(container, name), lake.storage_options()
        if DeltaTable.is_deltatable(uri, so):
            removed = DeltaTable(uri, storage_options=so).vacuum(retention_hours=168, dry_run=False)
            log_event("vacuum", table=f"{container}/{name}", files_removed=len(removed))


# ---------------------------------------------------------------- helpers

def new_connection():
    con = duckdb.connect()
    spill = (pathlib.Path(tempfile.gettempdir()) / "duckdb_spill").as_posix()
    con.execute(f"SET memory_limit = '{os.environ.get('DUCKDB_MEMORY_LIMIT', '1500MB')}'")
    con.execute(f"SET temp_directory = '{spill}'")
    return con


def read_table(container: str, name: str, columns: list | None = None, parts: set | None = None):
    """A Delta table (optionally only some partitions) as Arrow, or None if it does not exist yet."""
    uri, so = lake.table_uri(container, name), lake.storage_options()
    if not DeltaTable.is_deltatable(uri, so):
        return None
    flt = None
    for y, m in sorted(parts or []):
        one = (pc.field("purchase_year") == y) & (pc.field("purchase_month") == m)
        flt = one if flt is None else flt | one
    return strip_tz(DeltaTable(uri, storage_options=so).to_pyarrow_dataset().to_table(columns=columns, filter=flt))


def replace_where(uri: str, tbl: pa.Table, predicate: str, partition_by: list) -> None:
    so = lake.storage_options()
    if DeltaTable.is_deltatable(uri, so):
        write_deltalake(uri, tbl, mode="overwrite", predicate=predicate, partition_by=partition_by, storage_options=so)
    else:
        write_deltalake(uri, tbl, mode="overwrite", partition_by=partition_by, storage_options=so)


def put_table(con, name: str, tbl: pa.Table) -> None:
    con.register("_arrow_in", tbl)
    con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM _arrow_in")
    con.unregister("_arrow_in")


def empty_silver_ddl(entity: str, alias: str) -> str:
    cfg = TABLES[entity]
    cols = [f"{c} {cfg['types'].get(c, 'VARCHAR')}" for c in cfg["columns"]] + [f"{c} {t}" for c, t in META_TYPES.items()]
    return f"CREATE OR REPLACE TABLE {alias} ({', '.join(cols)})"


def add_utc(tbl: pa.Table) -> pa.Table:
    """Tag naive timestamps as UTC: Delta 'timestamp' (protocol 1/2) instead of 'timestampNtz',
    which Synapse serverless cannot read. Wall-clock values are unchanged."""
    for i, field in enumerate(tbl.schema):
        if pa.types.is_timestamp(field.type) and field.type.tz is None:
            tbl = tbl.set_column(i, field.name, tbl.column(i).cast(pa.timestamp("us", tz="UTC")))
    return tbl


def strip_tz(tbl: pa.Table) -> pa.Table:
    """Back to naive timestamps for DuckDB (avoids time-zone conversions)."""
    for i, field in enumerate(tbl.schema):
        if pa.types.is_timestamp(field.type) and field.type.tz is not None:
            tbl = tbl.set_column(i, field.name, tbl.column(i).cast(pa.timestamp("us")))
    return tbl


def scalar(con, sql: str):
    return con.execute(sql).fetchall()[0][0]  # fetchall: DuckDB 2 keeps a half-read result open


def sql_text(value: str) -> str:
    return value.replace("'", "''")


def utc_now() -> dt.datetime:
    """Naive UTC 'now' (whole seconds)."""
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None, microsecond=0)
