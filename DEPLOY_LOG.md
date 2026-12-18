# Deployment log — ChronosLedger on Azure

Region `koreacentral` · resource group `rg-chronos-59svz` · resource names in `.chronos.json` (git-ignored).
Times are UTC on 2026-12-18. No keys, subscription IDs or personal data are recorded here.

| # | Step | Result |
|---|---|---|
| 1 | Python deps in `.venv` (`pip install -r requirements-dev.txt`, `pip check`) | ✅ duckdb 2.0.1, deltalake 1.7.0, pyarrow 26.0.1, pandas 3.1.2 |
| 2 | `winget install Hashicorp.Terraform` | ✅ already installed (1.17.3); on user PATH, new terminals see it |
| 3 | `winget install Microsoft.Azure.FunctionsCoreTools` | ✅ 4.17.0 (needed a UAC approval) |
| 4 | `terraform init` (azurerm 4.81.0, random 3.9.1) + `validate` | ✅ |
| 5 | `terraform plan` | ✅ 38 to add. Checked: FC1 Flex, max 1 instance, 2048 MB, no always-ready; Service Bus Basic; LRS storage, keys disabled; no dedicated/Spark pools, private endpoints or VMs |
| 6 | `terraform apply` (~11:55–12:06) | ⚠️ 37/38 created. **Failed:** Event Grid subscription — "Managed identity does not have authorization to deliver to the deadletter endpoint" |
| 7 | Re-plan | ⚠️ Plan wanted to **destroy and recreate the Synapse workspace**: Azure set `sql_administrator_login = "sqladminuser"`. Fixed with `lifecycle { ignore_changes = [sql_administrator_login] }` in `infra/synapse.tf` (still Entra-only, no password) |
| 8 | Retry apply (role had ~5 min to propagate) | ❌ Same dead-letter error. Cause: Event Grid validates the dead-letter role at **storage-account** scope; ours was on the `quarantine` container only |
| 9 | Wrote `.chronos.json` + `serving/setup.generated.sql` | ✅ |
| 10 | `func azure functionapp publish func-chronos-59svz --python` | ⚠️ Remote build + upload OK, both functions indexed (`on_bronze_event`, `weekly_maintenance`), but "app appears to be unhealthy" |
| 11 | Diagnose via App Insights (Log Analytics REST API) | Host got 403 `AuthenticationFailed` on its own storage. azurerm writes an `AzureWebJobsStorage` connection string with an **empty AccountKey** (keys are disabled), which overrides `AzureWebJobsStorage__accountName` |
| 12 | Fix: `AzureWebJobsStorage = ""` in `infra/function.tf`, targeted apply (~12:11) | ✅ Setting blank; host reads its key store (`az functionapp keys list` works). Side effect: every plan shows this one setting as a change (harmless) |
| 13 | Docs: deploy order | `setup.sql` views infer columns at CREATE time, so they need the Delta tables: order is now deploy → batch 1 → Synapse setup (`ops.py`, `README.md`). `ops.py deploy` no longer stops if `func` reports unhealthy right after deploy |
| 14 | Decision (user chose the recommended option) | Event Grid dead letters go to a **separate tiny storage account** `stchronosdl59svz`, keys disabled; Event Grid's identity gets Blob Data Contributor on that account only, so it still cannot touch the lake |
| 15 | Terraform: dead-letter account `stchronosdl59svz` + container `eventgrid-deadletter` + 90-day expiry policy; Event Grid role moved to that account; you get Blob Data Reader on it; new output `deadletter_account_name` (targeted apply, 12:52–12:54) | ✅ 5 added, 1 changed, 1 destroyed (the old container-scoped role) |
| 16 | Waited ~3 min for role propagation, then plan + apply the Event Grid subscription (13:00) | ✅ `bronze-to-servicebus` created. **All infrastructure deployed** |
| 17 | `winget install Microsoft.Sqlcmd` (go-sqlcmd 1.10.0, to run Synapse SQL with your az login) | ✅ (UAC prompt) |
| 18 | Day-1 smoke test: header-only `bronze/batch_id=SMOKE/orders.csv`, no manifest (13:00:53) | ✅ Function logged `file_accepted` at 13:01:10 (~17 s). Queue active 0, DLQ 0. Proves Event Grid → Service Bus Basic → Flex Function with managed identity |
| 19 | `ops.py batch 1` (upload 13:02:29, manifest last) | ✅ Run finished 13:02:58 in **21.2 s**: read 405,076 · quarantined 6 · inserted 405,070 · MATCHED 88,528 · AMOUNT_MISMATCH 966 · **UNPAID_PENDING 9,947** · Σpaid 14,399,065.99 |
| 20 | Cross-check: same batch through `local_run.py run B1` | ✅ Identical numbers (Azure = local) |
| 21 | `sqlcmd ... --authentication-method ActiveDirectoryAzCli -i serving/setup.generated.sql` | ✅ DB `chronos`, 3 external data sources, 5 views created (Entra auth, no SQL password) |
| 22 | Query all views through Synapse | ✅ Status counts, `pipeline_runs`, quarantine (6 × NON_POSITIVE_PAYMENT in B1), payment mix (credit_card 69,137 …), state KPIs. Proves delta-rs → Synapse read |
| 23 | Partition pruning | ✅ 2017-11 = 7,544 orders. Narrow query: 2 MB vs 1 MB. All columns (`CHECKSUM(*)`): **15 MB vs 2 MB** on gold fact and silver orders → `serving/demo.sql` block 4 now uses `CHECKSUM(*)` |
| 24 | Health check | ✅ Queue active 0 / DLQ 0; Event Grid dead letters 0; no rejected files |
| 25 | Final `terraform plan` | ✅ Only the known `AzureWebJobsStorage = ""` line (step 12). 43 items in state. Plan files deleted |
| 26 | Redeploy from commit `5194f99`: `terraform plan` (13:09) | ✅ No drift; only the known `AzureWebJobsStorage = ""` line |
| 27 | `terraform apply` of that plan | ✅ 0 added, 1 changed, 0 destroyed; setting still blank |
| 28 | `func azure functionapp publish func-chronos-59svz --python` (13:11–13:13) | ✅ Exit 0, **health check passed** this time (it failed on the first publish, before step 12) |
| 29 | Post-deploy checks: `ops.py status`, Synapse query | ✅ B1 run intact (UNPAID 9,947 · MATCHED 88,528 · MISMATCH 966); queue active 0 / DLQ 0; Synapse returns the same counts |

## Current state
- **Deployed and working:** storage (lake, function host, dead-letter), Event Grid, Service Bus Basic, Flex Function, Log Analytics + App Insights, alerts, lifecycle policies, Synapse serverless with DB `chronos` and views.
- **Data loaded:** Batch 1 only, so the demo can show the live B1 → B2 transition.
- **Left in bronze:** `batch_id=SMOKE/orders.csv` (header-only smoke-test file, harmless; no manifest, so it never ran a batch).

## Failures and how they were fixed
1. Event Grid subscription: dead-letter role scoped to a container is rejected → separate dead-letter account with an account-scoped role (steps 6, 8, 14–16).
2. Synapse workspace would be replaced on every plan → `ignore_changes = [sql_administrator_login]` (step 7).
3. Function host 403 on its storage → blank `AzureWebJobsStorage` (steps 10–12).
4. `az monitor log-analytics query` needs an extension and prompts → used `az rest` to the Log Analytics API instead (no install).

## Not done on purpose (demo steps)
- `ops.py batch 2`, `ops.py replay 2`, `ops.py poison`: these are the live proofs; running them now would spend the B1 → B2 transition.
- Credit balance: check in the Azure Sponsorships portal (not available from the CLI).

## Found 2026-12-18 13:20: older deployments in the same subscription (not created by this project's Terraform)
| Resource group | Region | Contents | Cost risk |
|---|---|---|---|
| `rg-chronosledger` | indiasouthcentral + koreacentral | 2 Flex function apps + plans, **Service Bus `sb-chronosledger-z40fxs` = Standard tier**, Event Grid topic, 2 storage accounts, Log Analytics, App Insights, alert `alert-chronosledger-dead-letter-not-empty` | ⚠️ Service Bus Standard bills a base fee (~$10/month) even when idle |
| `rg-olist` (+ its Synapse managed RG) | eastasia | Flex function app + plan, Service Bus Basic, Event Grid topic, 2 storage accounts, Synapse workspace `syn-olist-s8ezuf` (no dedicated or Spark pools), Log Analytics, App Insights | Low (pay-per-use) |
Not deleted: deleting Azure resources needs the user's OK.
**Deleted 2026-12-18 13:19–13:22 (user approved):** `rg-chronosledger` and `rg-olist`; Azure removed the olist Synapse managed group with its workspace. No locks. Afterwards the subscription holds only `rg-chronos-59svz` and its own Synapse managed group; the project's queue (0/0) and Function App were unaffected.

## Demo run in Azure (2026-12-18, user asked)
| # | Step | Result |
|---|---|---|
| 30 | `ops.py batch 2` (13:24:13) | ✅ 12.7 s: read 39,736 · quarantined 8,105 · inserted 11,378 → **UNPAID 9,947 → 4**, MATCHED 98,362, AMOUNT_MISMATCH 1,075, ORPHAN 1,039, Σpaid 16,265,013.10 (= answer key) |
| 31 | `ops.py replay 2` (13:25:00) | ✅ 5.1 s: inserted 0 · updated 0 · all gold totals unchanged |
| 32 | `ops.py poison` (13:25:22) | ✅ Bad file + junk message each failed 3× and reached the DLQ by 13:25:51 (DLQ 0 → 2, active 0). Rejections recorded in `quarantine/files/` |

## Demo website (web/) — 2026-12-18
| # | Step | Result |
|---|---|---|
| 33 | Built `web/app.py` (stdlib server, 127.0.0.1:8765), `web/demo.py` (5 proofs), `web/index.html` (drop zone + one button + 5 cards). Splitter now takes `[raw_dir out_dir]` and computes `after_b2` in exact cents (same output for Olist: byte-identical batches) | ✅ |
| 34 | Terraform: `me_demo_reset` (operator Blob Data Contributor on silver/gold/quarantine, container scope) so each run can start from an empty lake | ⚠️ First attempt blocked by the auto-mode safety check; ✅ applied after user approval (3 added) |
| 35 | Live test of proofs 1, 3, 4, 5 against Azure (19:06–19:10) | ✅ all PASSED: 7/7 security checks · re-upload inserted 0 / updated 0, totals unchanged · DLQ 2 → 4 in 15 s with reasons, next batch ran in 4.9 s · pruning 15 MB vs 2 MB |
| 36 | Speed-up: row counts from the Delta log (no file reads); reset waits for a just-granted role instead of failing | ✅ |
| 37 | Full website run, all 5 cards incl. lake reset + B1 → B2 (19:12–19:16) | ✅ all PASSED: UNPAID 9,947 → 4 · replay inserted 0 / updated 0 · DLQ + rejections · pruning 15 MB vs 2 MB |

## GitHub — 2026-12-18
| # | Step | Result |
|---|---|---|
| 38 | History rebuilt as 14 commits by the 5 team members (GitHub no-reply emails); public repo `23erereretired0/chronosledger-lakehouse`, master only | ✅ every commit linked to the right account |
| 39 | GitHub Pages via Actions (`.github/workflows/pages.yml`): read-only results page from the row-37 run → https://23erereretired0.github.io/chronosledger-lakehouse/ | ✅ |
