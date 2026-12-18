# ChronosLedger

Event-driven order reconciliation and SLA lakehouse on Azure, built for the NIT Calicut hackathon (Cloud & Data Engineering track) on the Olist dataset. No AI/ML anywhere.

```
splitter ─upload, manifest LAST─► bronze/ ─BlobCreated─► Event Grid ─► Service Bus queue (Basic)
              undeliverable → dead-letter account            3 failed attempts → dead-letter queue
                                                                       │
   Azure Function (Flex Consumption, Python + DuckDB, 1 instance, managed identity) ◄─┘
     ├─► quarantine/  bad rows with error_reason, rejected files with a reason
     ├─► silver/      4 Delta tables, deduplicated, partitioned by purchase_year/purchase_month
     ├─► gold/        fact_order_reconciliation, agg_state_monthly_kpis, _runs (run log)
     └─► App Insights one JSON log line per batch
   Synapse serverless SQL: views over silver/ + gold/ (pay per TB scanned, partition pruning)
```

All infrastructure is in Terraform (`infra/`). The lake's account keys are disabled and nothing in the repo is a secret: every component authenticates with Entra ID and a managed identity, and each role is scoped to a single container or queue.

## How it meets the brief

| Requirement | Where |
|---|---|
| 2 incremental batches (10% delayed payments, 5% replays, 1% orphans, 2% invalid) | `tools/splitter.py` (seed 42; holds back whole orders) |
| Object creation → message queue → serverless compute, poison → DLQ | `infra/events.tf`, `pipeline/function_app.py` |
| Row-level quarantine with `error_reason`, never crash or drop | `pipeline/tables.py` (rules as SQL), `steps.quarantine_rows` |
| Idempotent dedup on natural keys | `steps.clean_sql` (in-batch) + `steps.merge_into_silver` (MERGE on key + row hash) |
| Delta, partitioned by year/month of purchase | `silver/*` and `gold/*` (items, payments and customers inherit their order's month) |
| Reconciliation (pre-aggregate, then join), SLA fields, incremental update | `pipeline/sql/gold_fact.sql`, `steps.rebuild_gold` (rebuilds only the touched partitions) |
| KPIs + payment-method breakdown | `pipeline/sql/gold_kpis.sql`, `serving/setup.sql` |
| Serverless SQL + partition pruning proof | `serving/demo.sql` (2017-11 vs all months) |
| Least privilege, zero secrets, lifecycle policy, structured logs, cost guardrails | `infra/iam.tf`, `infra/guardrails.tf`, `steps.log_event` |

## Run it locally (no Azure, ~15 s)

```powershell
python -m venv .venv; .venv\Scripts\python -m pip install -r requirements-dev.txt
# put the 4 Olist CSVs in data\raw\
.venv\Scripts\python tools\splitter.py
.venv\Scripts\python pipeline\local_run.py demo     # B1, B2, re-upload B2, poison + answer-key checks
```

Expected result: after B1, UNPAID_PENDING = 9,947. After B2: UNPAID_PENDING = 4, MATCHED = 98,362, AMOUNT_MISMATCH = 1,075, ORPHAN_PAYMENT = 1,039. Re-uploading B2 inserts 0 and updates 0 rows.

## Deploy to Azure (Azure for Students: about $1–5 of credit)

Prerequisites: `az login`, then `winget install Hashicorp.Terraform` and `winget install Microsoft.Azure.FunctionsCoreTools`.

```powershell
.venv\Scripts\python ops.py deploy        # terraform apply (type yes) + publish the Function
# wait ~5 minutes: new role assignments take time to apply
.venv\Scripts\python ops.py batch 1       # creates the Delta tables
# Synapse Studio: run serving\setup.generated.sql once on the Built-in pool
#   (views infer their columns from the tables, so run it AFTER batch 1), then serving\demo.sql block 1
#   or from the terminal (winget install Microsoft.Sqlcmd):
#   sqlcmd -S <synapse_sql_endpoint> -d master --authentication-method ActiveDirectoryAzCli -i serving\setup.generated.sql
.venv\Scripts\python ops.py batch 2       # state transition
.venv\Scripts\python ops.py batch 2       # again: idempotency proof
.venv\Scripts\python ops.py poison        # DLQ proof
.venv\Scripts\python ops.py status
.venv\Scripts\python ops.py destroy       # after the event
```

The region defaults to `koreacentral`. Of the regions the student policy allows, only koreacentral, eastasia and malaysiawest offer every service this project needs.

## Live demo website (all five proofs in one click)

**Results page: https://23erereretired0.github.io/chronosledger-lakehouse/** shows a read-only copy of the last full run against Azure (all five proofs passed, 18 Dec 2026). GitHub Pages publishes `web/index.html` + `web/snapshot.json`; a new live run needs an Azure sign-in, so it runs from the laptop:

```powershell
.venv\Scripts\python web\app.py           # opens http://127.0.0.1:8765
```

Drop the Olist CSVs on the page (any you skip come from `data/raw`), press **Run all proofs**, and watch the five cards fill in live against Azure (about 4–6 minutes):

| Card | What it shows |
|---|---|
| 1. IaC & security | Terraform resource count, live checks (shared keys off, Service Bus SAS off, Synapse Entra-only, managed identity, repo secret scan) and every role with its scope |
| 2. Batch 1 → Batch 2 | UNPAID_PENDING after Batch 1, then what happened to those exact orders after Batch 2 (MATCHED / AMOUNT_MISMATCH), against the expected numbers |
| 3. Idempotency | Batch 2 re-uploaded live: gold rows, GMV and revenue before vs after, MERGE inserted 0 / updated 0 |
| 4. Quarantine & DLQ | Invalid rows per table with `error_reason`; a malformed file and a junk message reaching the dead-letter queue; the pipeline still running afterwards |
| 5. Partition pruning | The same Synapse query for one month vs all months, with "data scanned" |

Each run clears `silver/`, `gold/` and `quarantine/` first so the Batch 1 → Batch 2 change can be shown again (that is what the operator's `me_demo_reset` role in `infra/iam.tf` is for). The page listens on 127.0.0.1 only, because it acts with your `az login`. It needs go-sqlcmd for Synapse (`winget install Microsoft.Sqlcmd`).
