# ChronosLedger — project guide for Claude

NIT Calicut hackathon, Cloud & Data Engineering track. Event-driven Azure lakehouse over the Olist dataset: ingest 2 incremental batches, quarantine bad rows, dedupe idempotently, reconcile orders vs payments, track delivery SLAs, serve SQL with partition pruning. Graded on architecture, data quality, incremental reconciliation, storage optimization, SQL serving, IaC/security.

## Hard rules
- No AI/ML/LLMs anywhere (track rule).
- Python 3.11 (simple: functions, not classes) + SQL. Libs: `azure-functions`, `azure-identity`, `azure-storage-blob`, `duckdb`, `deltalake`; `pandas` only in `tools/`. Ask before adding others.
- Zero secrets in the repo: no keys, SAS, connection strings, passwords. Use `DefaultAzureCredential` (az login locally, managed identity in Azure). Never commit `*.tfstate*`, `*.tfvars`, `local.settings.json`, `.env`, `data/`.
- Ask the user before: `terraform apply/destroy`, creating/deleting any Azure resource, uploading to Azure, or changing a decision in this file.
- Never create (burns the $100 credit): Synapse dedicated SQL or Spark pools, Functions Premium/App Service plans, Service Bus Standard/Premium, private endpoints, VMs, Flex always-ready instances.
- Prove logic locally (Build order step 3) before deploying.

## Subscription facts (checked 2026-12-18)
- Azure for Students: $100 credit, 12 months, hard limit. At $0 the subscription is disabled and the demo dies. Check balance in the Azure Sponsorships portal.
- Policy allows only `indiasouthcentral, malaysiawest, eastasia, koreacentral, indonesiacentral`. All required services exist only in `koreacentral`, `eastasia`, `malaysiawest` → **deploy everything in `koreacentral`** (fallback `eastasia`). One region.
- Providers already registered: Synapse, EventGrid, ServiceBus, Web, Storage, Insights, OperationalInsights, Consumption.
- Local: Windows, Python 3.11.9 + project venv `.venv` (`requirements-dev.txt`), az CLI 2.94.1 (logged in), git, Terraform 1.17.3, Functions Core Tools 4.17.0, go-sqlcmd 1.10.0 (all winget; open a new terminal after install so PATH has them). Use `.venv\Scripts\python ops.py <cmd>` (no make).
- Pinned and tested: duckdb 2.0.1, deltalake 1.7.0, pyarrow 26.0.1, azurerm `~> 4.81` (v5 exists; 4.81 is the validated one), Terraform 1.17.

## Deployed architecture (live since 2026-12-18 · koreacentral · `rg-chronos-59svz`)
Everything is Terraform (`infra/`), names end in suffix `59svz` (`.chronos.json` holds them; `DEPLOY_LOG.md` has the full history). The subscription holds only this project (older `rg-chronosledger` and `rg-olist` were deleted 2026-12-18).
```
 OPERATOR LAPTOP (az login, no keys)                AZURE · koreacentral · rg-chronos-59svz
 web/app.py :8765  ops.py  splitter ── CSVs, then _manifest.json LAST ──► stchronoslake59svz/bronze/batch_id=Bn/
                                                                                │ BlobCreated (bronze only, complete writes)
                                                                                ▼
                    stchronosdl59svz/eventgrid-deadletter ◄─undeliverable── egst-chronos-59svz (system topic, MI)
                                                                                │ subscription bronze-to-servicebus
                                                                                ▼
                    built-in DLQ ◄── fails 3× ──  sb-chronos-59svz · queue bronze-events (Basic, SAS off)
                                                                                │ 1 message at a time
                                                                                ▼
                    func-chronos-59svz (Flex FC1, Python 3.11, 1 instance, MI) ── on_bronze_event / weekly_maintenance
                      ├─► stchronoslake59svz/quarantine  rows/<entity> (Delta) + files/<name>.json (rejections)
                      ├─► stchronoslake59svz/silver      4 Delta tables, MERGE, partitioned purchase_year/month
                      ├─► stchronoslake59svz/gold        fact_order_reconciliation, agg_state_monthly_kpis, _runs
                      └─► appi-chronos-59svz → log-chronos-59svz → 2 alerts (DLQ > 0, batch_failed/file_rejected)
 go-sqlcmd / Synapse Studio (Entra) ──────► syn-chronos-59svz serverless · DB chronos · 5 views over gold/silver/quarantine
```

Flow: (1) operator uploads Batch n data files, manifest last. (2) Event Grid sends one message per blob to the queue. (3) Data-file message → header gate only; manifest message → `run_batch` (see Pipeline rules). (4) Bad file/message raises → 3 deliveries → DLQ, reason written to `quarantine/files/`; an event Event Grid cannot deliver (24 h, 10 tries) goes to the dead-letter account. (5) Synapse reads the Delta tables through views using the caller's identity.

| Resource | Service | Key settings |
|---|---|---|
| `stchronoslake59svz` | ADLS Gen2 (the lake) | HNS, LRS, shared keys off, TLS 1.2; containers `bronze silver gold quarantine synapse`; lifecycle: bronze Cool 30d → Archive 90d → delete 365d, `quarantine/files/` delete 90d (never Delta tables) |
| `stchronosfn59svz` | Storage, Function host | keys off; container `deployments` (Flex package); host auth by identity (`AzureWebJobsStorage__accountName`, `AzureWebJobsStorage = ""`) |
| `stchronosdl59svz` | Storage, Event Grid dead letters | keys off; container `eventgrid-deadletter`; delete after 90d. Separate account because Event Grid only accepts an account-scoped role |
| `egst-chronos-59svz` | Event Grid system topic on the lake | system MI; subscription `bronze-to-servicebus`: BlobCreated, subject begins `/blobServices/default/containers/bronze/`, `data.api` in PutBlob/PutBlockList/FlushWithClose, MI delivery + MI dead-letter |
| `sb-chronos-59svz` | Service Bus **Basic** | local (SAS) auth off; queue `bronze-events`: `max_delivery_count=3`, lock 1 min (Function renews up to 30 min), built-in DLQ |
| `asp-chronos-59svz`, `func-chronos-59svz` | Functions **Flex Consumption** (FC1) | Python 3.11, 2048 MB, max 1 instance, no always-ready, system MI; `on_bronze_event` (SB trigger, `maxConcurrentCalls=1`), `weekly_maintenance` (Sun 03:00 UTC, vacuum 7d); settings `ServiceBusConnection__fullyQualifiedNamespace`, `LAKE_ACCOUNT_NAME`, `SB_MAX_DELIVERY=3`, `DUCKDB_MEMORY_LIMIT=1500MB` |
| `log-chronos-59svz`, `appi-chronos-59svz` | Log Analytics + App Insights | 0.5 GB/day cap, 30-day retention; one JSON line per file/batch event |
| `alert-chronos-59svz-dlq` | Metric alert | `DeadletteredMessages` > 0 on `bronze-events` |
| `alert-chronos-59svz-pipeline-errors` | Log alert | traces with `batch_failed` or `file_rejected`, every 15 min |
| `syn-chronos-59svz` | Synapse, **serverless only** | Entra-only auth (admin = operator, no SQL password); firewall rule `AllowClientIP` (web demo moves it to the current IP); no dedicated/Spark pools; managed RG `synapseworkspace-managedrg-8080fffc-…` |
| *not deployed* | | email action group + budget (only if `alert_email` is set); teammate reader roles (only if `team_member_object_ids` is set) |

Serving (`serving/setup.sql`, run once after batch 1): DB `chronos` (Latin1_General_100_BIN2_UTF8), daily scan limit 1 TB, external data sources `gold silver quarantine` (no credential = passthrough), views `fact_order_reconciliation`, `agg_state_monthly_kpis`, `pipeline_runs`, `payment_method_breakdown`, `quarantine_rows`.

RBAC as deployed (18 assignments, each on one container, queue or single account; none at resource-group or subscription scope):
| Identity | Role → scope |
|---|---|
| Function MI | Blob Data Reader → lake/bronze · Blob Data Contributor → lake/silver, gold, quarantine · SB Data Receiver → queue · Blob Data Owner → host storage account |
| Event Grid MI | SB Data Sender → queue · Blob Data Contributor → dead-letter account |
| Synapse MI | Blob Data Contributor → lake/synapse |
| Operator (you) | Blob Data Contributor → lake/bronze (uploads) and lake/silver, gold, quarantine (`me_demo_reset`: web demo clears the lake) · Blob Data Reader → lake/silver, gold, quarantine (Synapse passthrough) and dead-letter account · SB Data Sender → queue (poison demo) |
| Teammates | Blob Data Reader → lake/silver, gold, quarantine via `team_member_object_ids` (none set) |

## Data layout
- `bronze/batch_id=B1/{orders,order_items,order_payments,customers}.csv` + `_manifest.json` (batch_id, files, row counts), uploaded last.
- `quarantine/rows/<entity>/_batch_id=<id>/` Delta: original columns as strings + `error_reason, _raw_line` (malformed CSV lines only)`, _source_row, _batch_id, _source_file, _ingested_at`. `quarantine/files/<name>.json` = rejected files/messages. Event Grid dead letters land in the dead-letter account (container `eventgrid-deadletter`, 90-day expiry).
- `silver/<entity>/purchase_year=YYYY/purchase_month=M/` (all 4 tables). Orders use their own `order_purchase_timestamp`; items/payments inherit via `order_id`, customers via `customer_id`; no matching order → parked in `0/0`.
- `gold/fact_order_reconciliation/`, `gold/agg_state_monthly_kpis/` (same partitions, orphans in `0/0`), `gold/_runs/` (run log).

## Pipeline rules
1. Bad row → quarantine with `error_reason`; never throw. Bad file (not CSV, unknown entity, header mismatch, rows ≠ manifest, non-Event-Grid message) → raise → DLQ; on the last delivery attempt write `quarantine/files/<name>.json` first.
2. Every write is idempotent: Delta MERGE on natural key, update only if row hash changed; gold = replace touched partitions by predicate. A rerun is a no-op.
3. Single writer (one instance, one message).

Data-file message → schema gate only. Manifest message → `run_batch(batch_id)`: orders → customers → order_items → order_payments (validate → quarantine → dedupe + type → attach partition → MERGE) → resolve parked `0/0` rows → rebuild touched gold partitions → compact → log one JSON line (`batch_id, entity, rows_read, rows_valid, rows_quarantined, inserted, updated, partitions, duration_s`) to App Insights and `gold/_runs`.

`pipeline/tables.py` holds keys, partition source and rules as SQL predicates; a new table/rule is a config edit. Rules are repo code only, never loaded from input.

| Entity | Natural key | Rules → `error_reason` (`;`-joined) |
|---|---|---|
| orders | order_id | MISSING_KEY (order_id/customer_id), BAD_PURCHASE_TS, BAD_ESTIMATED_TS, BAD_TIMESTAMP:<col> (optional date present but unparseable) |
| order_items | order_id, order_item_id | MISSING_KEY, BAD_PRICE, NEGATIVE_PRICE, BAD_FREIGHT, NEGATIVE_FREIGHT, BAD_TIMESTAMP:shipping_limit_date |
| order_payments | order_id, payment_sequential | MISSING_KEY, BAD_PAYMENT_VALUE, NON_POSITIVE_PAYMENT (≤ 0), BAD_INSTALLMENTS |
| customers | customer_id | MISSING_KEY |

Any entity: MALFORMED_ROW:<type> (CSV line DuckDB could not parse, kept in `_raw_line`). Read CSVs `all_varchar`; validate before dedupe; money `DECIMAL(12,2)`; NULL optional dates are valid; log rows_read = valid + quarantined.

## Business logic
- Splitter (`tools/splitter.py`, seed 42): B1 = all orders/items/customers + payments for 90% of **order_ids** (hold back whole orders; 2,961 orders have several payments). B2 = held-back payments + 5% replays per table + ~1% orphan payments (random 32-hex ids) + ~2% invalid **copies** per table (never mutate held-back rows).
- Fact: pre-aggregate items `SUM(price+freight_value)` and payments `SUM(payment_value)` by order_id, then orders LEFT JOIN items, FULL OUTER JOIN payments, LEFT JOIN customers; missing totals = 0.00.
- Status precedence: ORPHAN_PAYMENT (no order) → UNPAID_PENDING (paid = 0) → MATCHED (|diff| ≤ 0.01) → AMOUNT_MISMATCH.
- `is_late_delivery` = delivered > estimated (timestamps); `delivery_delay_days` = date diff delivered − estimated; both NULL if not delivered.
- KPIs per (purchase_year, purchase_month, customer_state), orphans excluded: orders, GMV Σexpected, Σpaid, `COUNT(DISTINCT customer_unique_id)` (recompute per partition, never sum), mismatch % = mismatches/orders, late % = late/delivered.
- Payment-method view over silver payments: payment_type, count, Σpayment_value.
- SQL in `pipeline/sql/*.sql` (DuckDB) and `serving/*.sql` (Synapse T-SQL).

## Answer key (any deviation = bug)
- Source: orders 99,441 · items 112,650 · payments 103,886 · customers 99,441 · unique customers 96,096 · 25 months (2016-09 → 2018-10).
- All data loaded: MATCHED 98,362 · AMOUNT_MISMATCH 1,075 · UNPAID_PENDING 4 · ORPHAN_PAYMENT 1,039 (in `0/0`) · fact rows 100,480 · Σpaid 16,265,013.10. Exact DECIMAL math; float math wrongly gives 98,283/1,154.
- Quirks: 9 payments with value 0 → quarantine; 775 orders without items; 2,965 null delivered dates (valid); late 7,827 = 8.11% of delivered; 1,292 late on the estimated day (delay 0).
- After B1: UNPAID_PENDING 9,947 (9,944 held-back orders + natural unpaid ones), quarantined 6. B2: quarantined 8,105. Replaying B2: MERGE inserted 0 / updated 0, gold counts and sums unchanged, quarantine not duplicated.
- `data/batches/expected.json` (written by the splitter) is what `local_run.py demo` checks against.
- Pruning demo month: 2017-11 (7,544 orders).

## Gotchas
- Event Grid filter covers bronze only (else the Function retriggers itself). Delivery is unordered and at-least-once, hence the manifest.
- delta-rs: write tz-aware (UTC) timestamps so Synapse can read the table (no `timestampNtz`); authenticate with an Entra token in `storage_options={"bearer_token": ...}`.
- Synapse: views over `OPENROWSET(BULK ..., FORMAT='DELTA')`; external data sources without a credential (passthrough); no Delta time travel, so use `gold/_runs` for before/after.
- Terraform azurerm: `storage_use_azuread = true` (keys disabled); Flex resource is `azurerm_function_app_flex_consumption`.
- Day 1, on a tiny file: prove Event Grid → Service Bus Basic delivery and delta-rs → Synapse read. Fallbacks: Storage Queue + poison queue; plain Parquet.
- DuckDB in the Function: `memory_limit='1500MB'`, `temp_directory='/tmp/duckdb'`. `optimize.compact()` touched partitions; `vacuum` weekly.
- Lifecycle runs once a day: show the policy, not its effect.
- Pruning demo: Parquet is columnar, so narrow queries scan ~1–2 MB either way; `SUM(CAST(CHECKSUM(*) AS BIGINT))` reads all columns → 15 MB (all) vs 2 MB (2017-11).
- DuckDB 2: `.arrow()` returns a reader → use `.to_arrow_table()`; use `fetchall()` (an open `fetchone()` result blocks the next query).
- Windows console is cp1252: scripts call `sys.stdout.reconfigure(encoding="utf-8")`.
- Flex + identity-based `AzureWebJobsStorage`, Event Grid → SB Basic delivery and RBAC propagation (up to ~10 min) are the day-1 risks; prove them before the demo.
- Learned on first deploy (2026-12-18): azurerm 4.81 writes `AzureWebJobsStorage` with an empty AccountKey → host 403 `AuthenticationFailed`; fixed by `AzureWebJobsStorage = ""` (plan always shows it; harmless). Azure sets Synapse `sql_administrator_login` → `ignore_changes` or every plan replaces the workspace. Event Grid rejects a **container-scoped** role for MI dead-lettering ("not authorized to deliver to the deadletter endpoint"); it validates at storage-account scope. Synapse views infer schema at CREATE → run `setup.sql` after batch 1.

## Repo layout
```
infra/     main.tf variables.tf events.tf function.tf synapse.tf iam.tf guardrails.tf outputs.tf
pipeline/  function_app.py tables.py steps.py lake.py local_run.py host.json requirements.txt sql/gold_*.sql
serving/   setup.sql demo.sql
tools/     splitter.py
ops.py     deploy | batch <n> | replay <n> | poison | status | destroy
web/       app.py (stdlib server, 127.0.0.1:8765) demo.py (the 5 proofs) index.html snapshot.json (recorded run)
.github/   workflows/pages.yml → GitHub Pages https://23erereretired0.github.io/chronosledger-lakehouse/ (index.html + snapshot.json only, read-only)
README.md  DEPLOY_LOG.md  requirements-dev.txt  .gitignore
data/      raw/ (Olist CSVs)  batches/  lake/ (local Delta)  web/ (demo uploads + batches)   # git-ignored
```

## Build order
1. ✅ `git init`, `.gitignore`, CSVs in `data/raw/`, Terraform + Functions Core Tools installed.
2. ✅ `python tools/splitter.py` → `data/batches/B1|B2` + manifests + `expected.json`.
3. ✅ `python pipeline/local_run.py demo` → ALL CHECKS PASSED (also `reset | run Bn | replay Bn | poison | report`). No Azure.
4. ✅ Deployed 2026-12-18 (koreacentral, suffix `59svz`; names in `.chronos.json`; full record in `DEPLOY_LOG.md`).
5. ✅ Smoke test passed (~17 s upload → Function); ✅ `ops.py batch 1` in Azure = local numbers (21 s).
6. ✅ `serving/setup.generated.sql` run via go-sqlcmd (`--authentication-method ActiveDirectoryAzCli`); views verified.
7. ✅ Live demo run (batch 2, replay, poison) and web demo (`web/`) built; proofs 1, 3, 4, 5 passed live. ⬜ Full web run incl. card 2 (reset role applied 2026-12-18). ⬜ Rehearse twice. After the event: `python ops.py destroy`.

## Demo checklist
| Proof | Do | Show |
|---|---|---|
| IaC & security | open `infra/` | MI + scoped RBAC, keys disabled, no secrets in git |
| B1 → B2 | `ops.py batch 1`, query; `ops.py batch 2`, query | UNPAID 9,947 → 4 |
| Idempotency | `ops.py replay 2` | MERGE 0/0; same counts and Σpaid |
| Quarantine & DLQ | query quarantine; `ops.py poison` | error_reason counts; DLQ message + reason; next batch still runs |
| Pruning | `serving/demo.sql`: 2017-11 vs all | "Total size of data scanned" in Synapse Messages |

All five in one click: `.venv\Scripts\python web\app.py` → drop CSVs → **Run all proofs** (clears silver/gold/quarantine first).

## Cost
Expected ≈ $1–5 of the $100 credit. Credit killers: Synapse dedicated pool (≥ $1.2/h), Functions Premium (~$5/day), Service Bus Standard (~$10/mo), private endpoints (~$7/mo each). Check credit before and after each deploy; destroy after the event.
