"""Operator commands for the Azure deployment. Test locally first: python pipeline/local_run.py demo

  python ops.py deploy      terraform apply (you type yes) -> publish the Function -> write Synapse setup SQL
  python ops.py batch 1     upload data/batches/B1 to bronze/ (data files first, manifest LAST), wait for the run
  python ops.py batch 2     same for Batch 2; run it a second time to prove idempotency live
  python ops.py replay 2    re-upload only B2's manifest -> the whole batch is reprocessed
  python ops.py poison      upload a malformed CSV + send a junk queue message (DLQ demo)
  python ops.py status      last pipeline runs, queue / dead-letter counts, rejected files
  python ops.py destroy     terraform destroy (you type yes)

No keys or passwords: every Azure call uses your `az login` (DefaultAzureCredential / az CLI).
Optional env vars: CLIENT_IP (Synapse firewall, default = your public IP), TF_VAR_alert_email,
TF_VAR_team_member_object_ids='["<object-id>", ...]'.
"""
import datetime as dt
import json
import os
import pathlib
import shutil
import subprocess
import sys
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent
CFG = ROOT / ".chronos.json"  # names only (git-ignored), written by deploy
BATCHES = ROOT / "data" / "batches"
sys.path.insert(0, str(ROOT / "pipeline"))


# ---------------------------------------------------------------- helpers

def need(tool: str, install_hint: str) -> str:
    path = shutil.which(tool)
    if not path:
        sys.exit(f"'{tool}' not found. Install it: {install_hint}")
    return path


def run(cmd: list, cwd=ROOT, env=None, capture=False) -> str:
    print("$ " + " ".join([pathlib.Path(cmd[0]).stem, *cmd[1:]]))
    res = subprocess.run(cmd, cwd=cwd, env=env, text=True, capture_output=capture)
    if res.returncode:
        sys.exit(f"command failed with exit code {res.returncode}\n{res.stderr if capture else ''}")
    return res.stdout if capture else ""


def az(*args) -> dict:
    return json.loads(run([need("az", "https://aka.ms/installazurecli"), *args, "-o", "json"], capture=True))


def terraform_env() -> dict:
    env = {**os.environ, "ARM_SUBSCRIPTION_ID": az("account", "show")["id"]}
    env.setdefault("TF_VAR_client_ip", os.environ.get("CLIENT_IP") or
                   urllib.request.urlopen("https://api.ipify.org", timeout=10).read().decode().strip())
    return env


def config() -> dict:
    if not CFG.exists():
        sys.exit("No deployment found. Run: python ops.py deploy")
    cfg = json.loads(CFG.read_text())
    os.environ["LAKE_ACCOUNT_NAME"] = cfg["lake_account_name"]  # pipeline/lake.py now talks to Azure
    return cfg


def credential():
    from azure.identity import DefaultAzureCredential
    return DefaultAzureCredential(exclude_interactive_browser_credential=True)


def bronze_client(cfg: dict):
    from azure.storage.blob import BlobServiceClient
    return BlobServiceClient(f"https://{cfg['lake_account_name']}.blob.core.windows.net", credential=credential())


def upload(cfg: dict, blob: str, data: bytes) -> None:
    from azure.core.exceptions import HttpResponseError
    try:
        bronze_client(cfg).get_blob_client("bronze", blob).upload_blob(data, overwrite=True)
    except HttpResponseError as exc:
        if exc.status_code == 403:
            sys.exit("403 from storage: new role assignments can take ~5 minutes to apply. Retry shortly.")
        raise
    print(f"  uploaded bronze/{blob} ({len(data) / 1e6:.1f} MB)")


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


# ---------------------------------------------------------------- commands

def deploy() -> None:
    terraform = need("terraform", "winget install Hashicorp.Terraform")
    func = need("func", "winget install Microsoft.Azure.FunctionsCoreTools")
    env = terraform_env()
    print(f"Synapse firewall will allow {env['TF_VAR_client_ip']}")
    run([terraform, "-chdir=infra", "init", "-input=false"], env=env)
    run([terraform, "-chdir=infra", "apply"], env=env)  # prints the plan and asks you to type yes
    outputs = json.loads(run([terraform, "-chdir=infra", "output", "-json"], env=env, capture=True))
    cfg = {k: v["value"] for k, v in outputs.items()}
    CFG.write_text(json.dumps(cfg, indent=2))
    sql = (ROOT / "serving" / "setup.sql").read_text().replace("__LAKE_ACCOUNT__", cfg["lake_account_name"])
    (ROOT / "serving" / "setup.generated.sql").write_text(sql)
    # func exits 1 if its post-deploy health check runs before the new role assignments apply;
    # the package is deployed anyway, so warn instead of stopping.
    res = subprocess.run([func, "azure", "functionapp", "publish", cfg["function_app_name"], "--python"],
                         cwd=ROOT / "pipeline")
    if res.returncode:
        print("WARNING: publish reported the app unhealthy. Usually role propagation: wait 5 minutes and "
              "re-run `func azure functionapp publish <app> --python` from pipeline/ if batches do not run.")
    print(f"""
Deployed. Next:
  1. Wait ~5 minutes (new role assignments take time to apply).
  2. python ops.py batch 1    (creates the Delta tables)
  3. Open Synapse Studio: {cfg['synapse_studio_url']}
     Develop > + SQL script > paste serving/setup.generated.sql > connect to "Built-in" > Run.
     (The views infer columns from the tables, so this must run after batch 1.)
  4. Run serving/demo.sql block 1, then python ops.py batch 2.""")


def batch(n: str, manifest_only: bool = False) -> None:
    cfg = config()
    batch_id, folder = f"B{n}", BATCHES / f"B{n}"
    if not folder.exists():
        run([sys.executable, "tools/splitter.py"])
    since = utc_now()
    files = [] if manifest_only else sorted(folder.glob("*.csv"))
    for f in files + [folder / "_manifest.json"]:  # manifest LAST = "batch complete"
        upload(cfg, f"batch_id={batch_id}/{f.name}", f.read_bytes())
    wait_for_run(batch_id, since)


def wait_for_run(batch_id: str, since: dt.datetime, timeout_s: int = 900) -> None:
    import steps
    print(f"waiting for {batch_id}: Event Grid -> Service Bus -> Function -> silver/gold ", end="", flush=True)
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        time.sleep(10)
        print(".", end="", flush=True)
        runs = steps.read_table("gold", steps.RUNS)
        rows = [] if runs is None else [r for r in runs.to_pylist()
                                        if r["batch_id"] == batch_id and r["started_at"] >= since]
        if rows:
            print()
            show_run(rows[-1])
            return
    print("\nNo run yet. Check `python ops.py status` and the Function's logs in Application Insights.")


def show_run(r: dict) -> None:
    print(f"  {r['batch_id']} at {r['started_at']:%H:%M:%S} UTC in {r['duration_s']}s | read {r['rows_read']:,}, "
          f"quarantined {r['rows_quarantined']:,}, inserted {r['rows_inserted']:,}, updated {r['rows_updated']:,}\n"
          f"  gold: MATCHED {r['matched']:,} | AMOUNT_MISMATCH {r['amount_mismatch']:,} | "
          f"UNPAID_PENDING {r['unpaid_pending']:,} | ORPHAN_PAYMENT {r['orphan_payment']:,} | "
          f"paid_total {r['paid_total']}")


def poison() -> None:
    cfg = config()
    upload(cfg, "batch_id=POISON/orders.csv", b"this,is,not\nthe,orders,file\n")
    token = credential().get_token("https://servicebus.azure.net/.default").token
    url = f"https://{cfg['servicebus_namespace']}.servicebus.windows.net/{cfg['queue_name']}/messages"
    req = urllib.request.Request(url, data=b"hello, I am not an Event Grid event", method="POST",
                                 headers={"Authorization": f"Bearer {token}", "Content-Type": "text/plain"})
    urllib.request.urlopen(req, timeout=30)
    print("  sent a junk message to the queue")
    print("Both fail 3 times, then land in the dead-letter queue; other messages keep flowing.\n"
          "In ~1 minute: python ops.py status   (or Portal > Service Bus > bronze-events > Service Bus Explorer)")


def status() -> None:
    cfg = config()
    import steps
    runs = steps.read_table("gold", steps.RUNS)
    print("Last pipeline runs:")
    for r in sorted(runs.to_pylist() if runs is not None else [], key=lambda r: r["started_at"])[-5:]:
        show_run(r)
    counts = az("servicebus", "queue", "show", "-g", cfg["resource_group"], "--namespace-name",
                cfg["servicebus_namespace"], "-n", cfg["queue_name"], "--query", "countDetails")
    print(f"Queue {cfg['queue_name']}: active {counts['activeMessageCount']}, "
          f"dead-lettered {counts['deadLetterMessageCount']}")
    files = bronze_client(cfg).get_container_client("quarantine").list_blobs(name_starts_with="files/")
    for b in files:
        print(f"  rejected: quarantine/{b.name}")


def destroy() -> None:
    terraform = need("terraform", "winget install Hashicorp.Terraform")
    run([terraform, "-chdir=infra", "destroy"], env=terraform_env())  # asks you to type yes
    CFG.unlink(missing_ok=True)


if __name__ == "__main__":
    cmd, arg = (sys.argv[1:] + ["", ""])[:2]
    if cmd == "deploy":
        deploy()
    elif cmd == "batch" and arg:
        batch(arg)
    elif cmd == "replay" and arg:
        batch(arg, manifest_only=True)
    elif cmd == "poison":
        poison()
    elif cmd == "status":
        status()
    elif cmd == "destroy":
        destroy()
    else:
        print(__doc__)
