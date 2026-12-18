"""The five live proofs, run against the deployed Azure resources. web/app.py calls run_all() in a thread.

Order: input split -> 1 IaC & security -> 2 Batch 1 -> Batch 2 -> 3 idempotency -> 4 quarantine & DLQ
-> 5 partition pruning. Every Azure call uses your `az login` (DefaultAzureCredential, az CLI,
go-sqlcmd with ActiveDirectoryAzCli): no keys, SAS or passwords anywhere.
"""
import collections
import datetime as dt
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "pipeline"))
from tables import TABLES  # noqa: E402  (pure config)

WORK = ROOT / "data" / "web"  # git-ignored (under data/)
UPLOADS, INPUT, BATCHES = WORK / "uploads", WORK / "input", WORK / "batches"
RAW_DEFAULT = ROOT / "data" / "raw"
FILE_NAMES = {"orders": "olist_orders_dataset.csv", "order_items": "olist_order_items_dataset.csv",
              "order_payments": "olist_order_payments_dataset.csv", "customers": "olist_customers_dataset.csv"}
STATUSES = ["MATCHED", "AMOUNT_MISMATCH", "UNPAID_PENDING", "ORPHAN_PAYMENT"]
FACT = "fact_order_reconciliation"
SQLCMD = pathlib.Path(r"C:\Program Files\SqlCmd\sqlcmd.exe")  # go-sqlcmd (winget install Microsoft.Sqlcmd)
POISON_BODY = b"this,is,not\nthe,orders,file\n"
_cred = []


# ---------------------------------------------------------------- helpers

def clean(text: str) -> str:
    """Never show subscription ids in the page or the log."""
    return re.sub(r"/subscriptions/[0-9a-fA-F-]{36}", "/subscriptions/…", str(text))


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def load_config() -> dict:
    path = ROOT / ".chronos.json"
    if not path.exists():
        raise RuntimeError("No deployment found (.chronos.json). Run: python ops.py deploy")
    cfg = json.loads(path.read_text())
    os.environ["LAKE_ACCOUNT_NAME"] = cfg["lake_account_name"]  # pipeline/lake.py now talks to Azure
    return cfg


def credential():
    if not _cred:
        from azure.identity import DefaultAzureCredential
        _cred.append(DefaultAzureCredential(exclude_interactive_browser_credential=True))
    return _cred[0]


def az(*args):
    exe = shutil.which("az")
    if not exe:
        raise RuntimeError("Azure CLI not found")
    res = subprocess.run([exe, *args, "-o", "json"], capture_output=True, text=True, timeout=300)
    if res.returncode:
        raise RuntimeError(f"az {' '.join(args[:3])}: {clean(res.stderr.strip())[-300:]}")
    return json.loads(res.stdout or "null")


def blob_service(cfg: dict):
    from azure.storage.blob import BlobServiceClient
    return BlobServiceClient(f"https://{cfg['lake_account_name']}.blob.core.windows.net", credential=credential())


def entity_of(header_line: str) -> str | None:
    """Which Olist table a CSV is, judged by its header (file names do not matter)."""
    cols = sorted(c.strip().strip('"') for c in header_line.strip().split(","))
    return next((e for e, cfg in TABLES.items() if cols == sorted(cfg["columns"])), None)


def run_summary(r: dict) -> dict:
    keys = ["batch_id", "duration_s", "rows_read", "rows_quarantined", "rows_inserted", "rows_updated",
            "matched", "amount_mismatch", "unpaid_pending", "orphan_payment", "fact_rows", "gmv_total", "paid_total"]
    return {k: (str(r[k]) if k in ("gmv_total", "paid_total") else r[k]) for k in keys}


# ---------------------------------------------------------------- lake I/O

def upload_batch(cfg: dict, batch_id: str, log, manifest_only: bool = False) -> None:
    """Data files first, manifest LAST: the manifest event is what starts the batch."""
    from azure.core.exceptions import HttpResponseError
    folder, svc = BATCHES / batch_id, blob_service(cfg)
    files = [] if manifest_only else sorted(folder.glob("*.csv"))
    for f in files + [folder / "_manifest.json"]:
        data = f.read_bytes()
        try:
            svc.get_blob_client("bronze", f"batch_id={batch_id}/{f.name}").upload_blob(
                data, overwrite=True, max_concurrency=4)
        except HttpResponseError as exc:
            raise RuntimeError(f"upload to bronze failed ({exc.status_code}); new roles can take ~5 min") from None
        log(f"uploaded bronze/batch_id={batch_id}/{f.name} ({len(data) / 1e6:.1f} MB)")


def wait_run(batch_id: str, since: dt.datetime, log, timeout_s: int = 900) -> dict:
    """Poll gold/_runs until the Function logs a run of this batch that started after `since`."""
    import steps
    log(f"waiting for {batch_id}: Event Grid -> Service Bus -> Function -> silver/gold")
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        time.sleep(3)
        runs = steps.read_table("gold", steps.RUNS)
        rows = [] if runs is None else [r for r in runs.to_pylist()
                                        if r["batch_id"] == batch_id and r["started_at"] >= since]
        if rows:
            run = min(rows, key=lambda r: r["started_at"])
            log(f"{batch_id} done in {run['duration_s']} s: read {run['rows_read']:,}, quarantined "
                f"{run['rows_quarantined']:,}, inserted {run['rows_inserted']:,}, updated {run['rows_updated']:,}")
            return run
    raise RuntimeError(f"no pipeline run for {batch_id} within {timeout_s // 60} min (check App Insights)")


def fact(columns: list) -> list:
    import steps
    tbl = steps.read_table("gold", FACT, columns=columns)
    return [] if tbl is None else tbl.to_pylist()


def count_rows(container: str, name: str) -> int:
    """Row count from the Delta log (per-file num_records): no data files are read."""
    import lake
    import pyarrow as pa
    from deltalake import DeltaTable
    uri, so = lake.table_uri(container, name), lake.storage_options()
    if not DeltaTable.is_deltatable(uri, so):
        return 0
    adds = pa.table(DeltaTable(uri, storage_options=so).get_add_actions(flatten=True))
    return sum(adds.column("num_records").to_pylist())


def queue_counts(cfg: dict) -> tuple[int, int]:
    c = az("servicebus", "queue", "show", "-g", cfg["resource_group"], "--namespace-name",
           cfg["servicebus_namespace"], "-n", cfg["queue_name"], "--query", "countDetails")
    return c["activeMessageCount"], c["deadLetterMessageCount"]


def dfs(token: str, method: str, url: str):
    req = urllib.request.Request(url, method=method, headers={"Authorization": f"Bearer {token}",
                                                             "x-ms-version": "2023-11-03"})
    with urllib.request.urlopen(req, timeout=120) as res:
        return res.headers, res.read()


def reset_lake(cfg: dict, log) -> None:
    """Delete everything in silver/, gold/ and quarantine/ so Batch 1 -> Batch 2 can be shown again.
    bronze/ is left alone (re-uploads overwrite it)."""
    import lake
    base = f"https://{cfg['lake_account_name']}.dfs.core.windows.net"
    deadline = time.time() + 360  # a just-granted role can take a few minutes to apply
    for container in ("silver", "gold", "quarantine"):
        token = lake.storage_options()["bearer_token"]
        _, body = dfs(token, "GET", f"{base}/{container}?resource=filesystem&recursive=false")
        for path in json.loads(body or b"{}").get("paths", []):
            cont = None
            while True:
                extra = f"&continuation={urllib.parse.quote(cont)}" if cont else ""
                try:
                    headers, _ = dfs(token, "DELETE",
                                     f"{base}/{container}/{urllib.parse.quote(path['name'])}?recursive=true{extra}")
                except urllib.error.HTTPError as exc:
                    if exc.code != 403:
                        raise
                    if time.time() > deadline:
                        raise RuntimeError(
                            "your account cannot clear the lake: it needs the 'me_demo_reset' role in infra/iam.tf "
                            "(terraform apply), then a few minutes for Azure to apply it.") from None
                    log("waiting for the reset permission to take effect (new roles can take a few minutes)")
                    time.sleep(20)
                    continue
                cont = headers.get("x-ms-continuation")
                if not cont:
                    break
            log(f"cleared {container}/{path['name']}")


# ---------------------------------------------------------------- 0. input

def prepare_input(uploads: dict, log, show) -> dict:
    """Uploaded files where given, data/raw for the rest -> tools/splitter.py -> Batch 1 + Batch 2."""
    shutil.rmtree(INPUT, ignore_errors=True)
    INPUT.mkdir(parents=True)
    sources = []
    for entity, name in FILE_NAMES.items():
        src = UPLOADS / f"{entity}.csv" if entity in uploads else RAW_DEFAULT / name
        if not src.exists():
            raise RuntimeError(f"no {entity} file: upload it or put {name} in data/raw")
        shutil.copyfile(src, INPUT / name)
        sources.append({"entity": entity, "origin": "uploaded" if entity in uploads else "data/raw"})
    log("splitting into Batch 1 and Batch 2 (tools/splitter.py, seed 42)")
    res = subprocess.run([sys.executable, str(ROOT / "tools" / "splitter.py"), str(INPUT), str(BATCHES)],
                         capture_output=True, text=True, timeout=600)
    if res.returncode:
        raise RuntimeError("splitter failed: " + res.stderr.strip()[-400:])
    expected = json.loads((BATCHES / "expected.json").read_text())
    batches = {b: json.loads((BATCHES / b / "_manifest.json").read_text())["files"] for b in ("B1", "B2")}
    for s in sources:
        s["rows"] = expected["source_rows"][s["entity"]]
    show(sources=sources,
         b1={f[:-4]: v["rows"] for f, v in batches["B1"].items()},
         b2={f[:-4]: v["rows"] for f, v in batches["B2"].items()},
         held_back_orders=expected["held_back_orders"], held_back_payment_rows=expected["held_back_payment_rows"],
         orphans=expected["orphan_payments"], replayed=sum(expected["replayed_rows"].values()),
         invalid=sum(expected["invalid_rows_injected"].values()))
    return expected


# ---------------------------------------------------------------- 1. IaC & security

def proof_iac(cfg: dict, log, show) -> bool:
    tf_files = sorted((ROOT / "infra").glob("*.tf"))
    resources = [m for f in tf_files
                 for m in re.findall(r'^resource\s+"([a-z0-9_]+)"\s+"[A-Za-z0-9_]+"', f.read_text(), re.M)]
    show(tf_files=[f.name for f in tf_files], tf_resources=len(resources),
         tf_types=collections.Counter(t.replace("azurerm_", "") for t in resources).most_common(8))

    rg = cfg["resource_group"]
    log("reading live security settings from Azure")
    accounts = az("storage", "account", "list", "-g", rg, "--query", "[].{name:name, sharedKey:allowSharedKeyAccess}")
    sb = az("servicebus", "namespace", "show", "-g", rg, "-n", cfg["servicebus_namespace"],
            "--query", "{sku:sku.name, localAuthDisabled:disableLocalAuth}")
    syn = az("synapse", "workspace", "show", "-g", rg, "-n", cfg["synapse_workspace"])
    entra_only = next((v for k, v in syn.items() if k.lower() == "azureadonlyauthentication"), None)
    fn = az("functionapp", "show", "-g", rg, "-n", cfg["function_app_name"], "--query", "identity")
    settings = az("functionapp", "config", "appsettings", "list", "-g", rg, "-n", cfg["function_app_name"])
    secret_settings = [s["name"] for s in settings
                       if re.search(r"AccountKey=[^;]|SharedAccessKey=|Password=", s.get("value") or "", re.I)]

    tracked = subprocess.run(["git", "ls-files"], cwd=ROOT, capture_output=True, text=True).stdout.split()
    scan = subprocess.run(["git", "grep", "-I", "-l", "-E",
                           r"AccountKey=[A-Za-z0-9+/]{20}|SharedAccessSignature=|sig=[A-Za-z0-9%]{20}|"
                           r"client_secret\s*=\s*\"[^\"]+\"|password\s*=\s*\"[^\"]+\"|BEGIN (RSA )?PRIVATE KEY"],
                          cwd=ROOT, capture_output=True, text=True).stdout.split()
    ignored = (ROOT / ".gitignore").read_text()
    protected = [p for p in ("*.tfstate", "*.tfvars", "local.settings.json", ".env", ".chronos.json") if p in ignored]

    keys_off = [a for a in accounts if a["sharedKey"] is False]
    checks = [
        (len(keys_off) == len(accounts), f"Shared-key access disabled on {len(keys_off)}/{len(accounts)} storage accounts"),
        (sb["localAuthDisabled"] is True, f"Service Bus ({sb['sku']}): SAS / local auth disabled"),
        (entra_only is True, "Synapse: Microsoft Entra ID only (no SQL password)"),
        ((fn or {}).get("type") == "SystemAssigned", "Function uses a system-assigned managed identity"),
        (not secret_settings, "No storage keys, SAS or passwords in the Function's app settings"),
        (not scan, f"Repo scan: 0 secrets in {len(tracked)} tracked files"),
        (len(protected) == 5, "Terraform state, tfvars, local settings and .env are git-ignored"),
    ]

    log("listing role assignments in the resource group")
    roles = az("role", "assignment", "list", "--all", "--query",
               f"[?contains(scope, '/resourceGroups/{rg}')].{{principalId:principalId, role:roleDefinitionName, scope:scope}}")
    eg = az("eventgrid", "system-topic", "list", "-g", rg, "--query", "[0].identity.principalId")
    try:
        me = az("ad", "signed-in-user", "show", "--query", "id")
    except RuntimeError:
        me = None
    who = {(fn or {}).get("principalId"): "Function (managed identity)", eg: "Event Grid (managed identity)",
           (syn.get("identity") or {}).get("principalId"): "Synapse (managed identity)", me: "You (operator)"}
    friendly = {cfg["lake_account_name"]: "lake", cfg.get("deadletter_account_name"): "dead-letter account"}

    def scope_name(scope: str) -> str:
        m = re.search(r"/storageAccounts/([^/]+)(?:/blobServices/default/containers/([^/]+))?$", scope)
        if m:
            acct = friendly.get(m[1], "function host storage")
            return f"{acct} / {m[2]}" if m[2] else f"{acct} (whole account)"
        m = re.search(r"/queues/([^/]+)$", scope)
        return f"queue {m[1]}" if m else scope.rsplit("/", 1)[-1]

    rows = sorted(({"identity": who.get(r["principalId"], "Teammate"), "role": r["role"].replace("Storage ", ""),
                    "scope": scope_name(r["scope"])} for r in roles), key=lambda r: (r["identity"], r["scope"]))
    broad = [r for r in roles if re.search(r"/resourceGroups/[^/]+$", r["scope"])]
    checks.append((not broad, f"{len(broad)} roles granted on the whole resource group; "
                              f"{len(rows)} roles each scoped to one container, queue or account"))
    show(checks=[{"ok": ok, "text": text} for ok, text in checks], roles=rows)
    return all(ok for ok, _ in checks)


# ---------------------------------------------------------------- 2. Batch 1 -> Batch 2

def wait_queue_idle(cfg: dict, log, timeout_s: int = 120) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        active, _ = queue_counts(cfg)
        if active == 0:
            return
        log(f"queue busy ({active} messages), waiting")
        time.sleep(5)


def proof_transition(cfg: dict, expected: dict, log, show) -> bool:
    wait_queue_idle(cfg, log)
    log("starting from an empty lake")
    reset_lake(cfg, log)

    since = utc_now()
    upload_batch(cfg, "B1", log)
    run1 = wait_run("B1", since, log)
    before = {r["order_id"]: r for r in fact(["order_id", "reconciliation_status", "paid_total"])}
    counts1 = collections.Counter(r["reconciliation_status"] for r in before.values())
    unpaid = sorted(i for i, r in before.items() if r["reconciliation_status"] == "UNPAID_PENDING")
    show(after_b1={"counts": {s: counts1.get(s, 0) for s in STATUSES}, "run": run_summary(run1)},
         expected_unpaid_b1=expected["unpaid_pending_after_b1"])

    since = utc_now()
    upload_batch(cfg, "B2", log)
    run2 = wait_run("B2", since, log)
    after = {r["order_id"]: r for r in fact(["order_id", "reconciliation_status", "paid_total", "expected_total"])}
    counts2 = collections.Counter(r["reconciliation_status"] for r in after.values())
    moved = collections.Counter(after[i]["reconciliation_status"] for i in unpaid if i in after)
    samples = ([i for i in unpaid if after.get(i, {}).get("reconciliation_status") == "MATCHED"][:3]
               + [i for i in unpaid if after.get(i, {}).get("reconciliation_status") == "AMOUNT_MISMATCH"][:2])
    show(after_b2={"counts": {s: counts2.get(s, 0) for s in STATUSES}, "run": run_summary(run2)},
         expected_b2={s.lower(): v for s, v in expected["after_b2"].items()},
         moved={s: moved.get(s, 0) for s in STATUSES[:3]}, moved_total=len(unpaid),
         samples=[{"order_id": i, "before_status": "UNPAID_PENDING", "before_paid": str(before[i]["paid_total"]),
                   "after_status": after[i]["reconciliation_status"], "after_paid": str(after[i]["paid_total"]),
                   "expected_total": str(after[i]["expected_total"])} for i in samples])
    exp = expected["after_b2"]
    return (counts1.get("UNPAID_PENDING", 0) == expected["unpaid_pending_after_b1"]
            and all(counts2.get(s.upper(), 0) == v for s, v in exp.items()))


# ---------------------------------------------------------------- 3. idempotency

def lake_totals() -> list:
    import pyarrow.compute as pc
    import steps
    tbl = steps.read_table("gold", FACT, columns=["expected_total", "paid_total"])
    out = [{"name": "gold fact rows", "value": tbl.num_rows},
           {"name": "GMV  Σ expected_total", "value": str(pc.sum(tbl["expected_total"]).as_py())},
           {"name": "Revenue  Σ paid_total", "value": str(pc.sum(tbl["paid_total"]).as_py())}]
    out += [{"name": f"silver.{e} rows", "value": count_rows("silver", e)} for e in TABLES]
    out.append({"name": "quarantine rows", "value": sum(count_rows("quarantine", f"rows/{e}") for e in TABLES)})
    return out


def proof_idempotency(cfg: dict, log, show) -> bool:
    log("measuring gold/silver/quarantine before the re-upload")
    before = lake_totals()
    show(metrics=[{"name": m["name"], "before": m["value"], "after": None} for m in before])
    since = utc_now()
    upload_batch(cfg, "B2", log)  # the whole batch again, live
    run = wait_run("B2", since, log)
    after = {m["name"]: m["value"] for m in lake_totals()}
    metrics = [{"name": m["name"], "before": m["value"], "after": after[m["name"]]} for m in before]
    show(metrics=metrics, run=run_summary(run))
    return all(m["before"] == m["after"] for m in metrics) and run["rows_inserted"] == 0 and run["rows_updated"] == 0


# ---------------------------------------------------------------- 4. quarantine & DLQ

def proof_quarantine(cfg: dict, expected: dict, log, show) -> bool:
    import steps
    table, samples = [], []
    for entity, tcfg in TABLES.items():
        key = tcfg["key"][0]
        tbl = steps.read_table("quarantine", f"rows/{entity}", columns=[key, "error_reason", "_batch_id", "_source_row"])
        recs = [] if tbl is None else tbl.to_pylist()
        per_batch = collections.Counter(r["_batch_id"] for r in recs)
        reasons = collections.Counter(r["error_reason"] for r in recs)
        table.append({"entity": entity, "source_rows": expected["source_rows"][entity],
                      "injected": expected["invalid_rows_injected"][entity],
                      "b1": per_batch.get("B1", 0), "b2": per_batch.get("B2", 0),
                      "share_pct": round(100 * per_batch.get("B2", 0) / expected["source_rows"][entity], 2),
                      "reasons": reasons.most_common(4)})
        seen = set()
        for r in recs:
            if r["_batch_id"] == "B2" and r["error_reason"] not in seen and len(seen) < 2:
                seen.add(r["error_reason"])
                samples.append({"entity": entity, "key": r[key] or "(empty)", "error_reason": r["error_reason"],
                                "batch": r["_batch_id"], "source_row": r["_source_row"]})
    show(table=table, samples=samples)
    rows_ok = all(t["b2"] >= t["injected"] for t in table)

    active0, dlq0 = queue_counts(cfg)
    since, t0 = utc_now(), time.time()
    show(dlq={"before": dlq0, "after": None, "seconds": None, "rejections": [], "health": None, "phase": "sending"})
    svc = blob_service(cfg)
    svc.get_blob_client("bronze", "batch_id=POISON/orders.csv").upload_blob(POISON_BODY, overwrite=True)
    log("sent a malformed file: bronze/batch_id=POISON/orders.csv")
    token = credential().get_token("https://servicebus.azure.net/.default").token
    url = f"https://{cfg['servicebus_namespace']}.servicebus.windows.net/{cfg['queue_name']}/messages"
    urllib.request.urlopen(urllib.request.Request(
        url, data=b"hello, I am not an Event Grid event", method="POST",
        headers={"Authorization": f"Bearer {token}", "Content-Type": "text/plain"}), timeout=30).close()
    log("sent a junk message straight to the queue")
    show(dlq={"before": dlq0, "after": None, "seconds": None, "rejections": [], "health": None, "phase": "retrying"})

    dlq1 = dlq0
    while time.time() - t0 < 300:
        time.sleep(5)
        active, dlq1 = queue_counts(cfg)
        if dlq1 >= dlq0 + 2 and active == 0:
            break
    seconds = round(time.time() - t0)
    log(f"dead-letter queue {dlq0} -> {dlq1} after {seconds} s")

    cc = svc.get_container_client("quarantine")
    rejections = []
    for b in cc.list_blobs(name_starts_with="files/"):
        if b.last_modified.replace(tzinfo=None) >= since - dt.timedelta(seconds=5):
            doc = json.loads(cc.download_blob(b.name).readall())
            rejections.append({"source": doc.get("source", b.name), "reason": str(doc.get("reason", ""))[:180]})
    show(dlq={"before": dlq0, "after": dlq1, "seconds": seconds, "rejections": rejections, "health": None,
              "phase": "health"})

    log("checking the pipeline still works: re-sending Batch 2's manifest")
    t_health = utc_now()
    upload_batch(cfg, "B2", log, manifest_only=True)
    health = run_summary(wait_run("B2", t_health, log))
    show(dlq={"before": dlq0, "after": dlq1, "seconds": seconds, "rejections": rejections, "health": health,
              "phase": "done"})
    return rows_ok and dlq1 >= dlq0 + 2 and len(rejections) >= 2


# ---------------------------------------------------------------- 5. partition pruning

def ensure_firewall(cfg: dict, log) -> None:
    """Venue networks change your public IP; keep the Synapse firewall rule on this laptop."""
    ip = urllib.request.urlopen("https://api.ipify.org", timeout=10).read().decode().strip()
    args = ["-g", cfg["resource_group"], "--workspace-name", cfg["synapse_workspace"], "-n", "AllowClientIP"]
    rule = az("synapse", "workspace", "firewall-rule", "show", *args)
    if rule.get("startIpAddress") != ip:
        az("synapse", "workspace", "firewall-rule", "update", *args, "--start-ip-address", ip, "--end-ip-address", ip)
        log("Synapse firewall rule moved to this laptop's current public IP")


def synapse(cfg: dict, sql: str) -> dict:
    exe = str(SQLCMD) if SQLCMD.exists() else shutil.which("sqlcmd")
    if not exe:
        raise RuntimeError("go-sqlcmd not found: winget install Microsoft.Sqlcmd")
    t0 = time.time()
    res = subprocess.run([exe, "-S", cfg["synapse_sql_endpoint"], "-d", "chronos", "--authentication-method",
                          "ActiveDirectoryAzCli", "-l", "60", "-b", "-W", "-h", "-1", "-s", "|",
                          "-Q", "SET NOCOUNT ON; " + sql], capture_output=True, text=True, timeout=300)
    out = res.stdout + res.stderr
    if res.returncode:
        raise RuntimeError("Synapse: " + clean(out.strip())[-400:])
    scanned = re.search(r"Total size of data scanned is (\d+) megabytes", out)
    row = next((line.split("|") for line in out.splitlines() if line[:1].isdigit()), ["0"])
    return {"rows": int(row[0]), "mb": int(scanned[1]) if scanned else None, "seconds": round(time.time() - t0, 1)}


def proof_pruning(cfg: dict, log, show) -> bool:
    import lake
    import pyarrow as pa
    import steps
    from deltalake import DeltaTable
    kpis = steps.read_table("gold", "agg_state_monthly_kpis", columns=["purchase_year", "purchase_month", "total_orders"])
    per_month = collections.Counter()
    for r in kpis.to_pylist():
        if (r["purchase_year"], r["purchase_month"]) != (0, 0):
            per_month[(r["purchase_year"], r["purchase_month"])] += r["total_orders"]
    year, month = per_month.most_common(1)[0][0]  # the busiest month: 2017-11 for Olist

    adds = pa.table(DeltaTable(lake.table_uri("gold", FACT), storage_options=lake.storage_options())
                    .get_add_actions(flatten=True)).select(
        ["partition.purchase_year", "partition.purchase_month", "size_bytes"]).to_pylist()
    in_month = [a for a in adds if (a["partition.purchase_year"], a["partition.purchase_month"]) == (year, month)]

    select = "SELECT COUNT_BIG(*) AS orders, SUM(CAST(CHECKSUM(*) AS BIGINT)) AS all_columns_read\n" \
             "FROM dbo.fact_order_reconciliation"
    sql_full, sql_month = select + ";", f"{select}\nWHERE purchase_year = {year} AND purchase_month = {month};"
    show(month=f"{year}-{month:02d}", sql_full=sql_full, sql_month=sql_month)
    ensure_firewall(cfg, log)
    log("Synapse serverless: query over all months")
    full = synapse(cfg, sql_full) | {"files": len(adds), "bytes": sum(a["size_bytes"] for a in adds)}
    show(full=full)
    log(f"Synapse serverless: query over {year}-{month:02d} only")
    one = synapse(cfg, sql_month) | {"files": len(in_month), "bytes": sum(a["size_bytes"] for a in in_month)}
    show(one=one)
    log(f"scanned {full['mb']} MB (all months) vs {one['mb']} MB ({year}-{month:02d})")
    return one["files"] < full["files"] and (one["mb"] or 0) < (full["mb"] or 1)


# ---------------------------------------------------------------- orchestration

def run_all(uploads: dict, log, update) -> None:
    """update(step, status=..., error=..., **data) feeds the page; every step reports pass/fail."""
    def step(key: str, fn) -> bool:
        update(key, status="running")
        try:
            ok = fn(lambda **data: update(key, **data))
            update(key, status="passed" if ok else "failed")
            log(f"{key}: {'PASSED' if ok else 'FAILED'}")
            return ok
        except Exception as exc:  # show the reason on the page, keep going with the other proofs
            update(key, status="failed", error=clean(exc))
            log(f"{key}: FAILED: {clean(exc)}")
            return False

    cfg = load_config()
    holder = {}
    if not step("input", lambda show: bool(holder.setdefault("expected", prepare_input(uploads, log, show)))):
        return
    expected = holder["expected"]
    step("iac", lambda show: proof_iac(cfg, log, show))
    if step("transition", lambda show: proof_transition(cfg, expected, log, show)) or \
            count_rows("gold", FACT):
        step("idempotency", lambda show: proof_idempotency(cfg, log, show))
        step("quarantine", lambda show: proof_quarantine(cfg, expected, log, show))
    else:
        for key in ("idempotency", "quarantine"):
            update(key, status="skipped", error="needs Batch 1 -> Batch 2 to finish first")
    step("pruning", lambda show: proof_pruning(cfg, log, show))
    log("all proofs finished")
