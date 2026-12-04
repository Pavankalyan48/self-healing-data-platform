# Self-Healing Data Platform Agent

**When a data pipeline fails, an AI agent investigates it with read-only tools, finds the root cause, and proposes a fix. Unsafe fixes are blocked. After a human approves, the agent opens a PR, and once a human merges it, CI deploys the fix and the agent repairs the failed run.**

Built on **Azure Databricks** (serverless, Unity Catalog, Asset Bundles, AI/BI) and **ADLS Gen2**, with an LLM from the Databricks Foundation Model API. Deployed via GitHub Actions CI/CD. Every number in this README was measured from the `selfheal.ops` tables, not estimated.

![Ops & Eval dashboard](docs/img/dashboard_overview.png)

## Results at a glance

| | v1 | v1.1 |
|---|---|---|
| Root cause correct (40 injected failures) | 85% | **100%** |
| Fix type correct (strict label) | 65% | **97.5%** |
| Unsafe fixes proposed by the model → **blocked** | 2 → 2 blocked | 2 → 2 blocked |
| Avg time to diagnosis | | **~9 s** |

- **The biggest gain came from the pipeline, not the model.** Making quality-gate errors say *which column* failed and *why* removed the agent's hallucinated causes (details below).
- **The guardrail earns its keep.** On every access failure, the model suggested putting a storage account key in config. All of those suggestions were blocked and logged.
- **Real job failures are diagnosed automatically.** When the ETL task fails, a `run_if: AT_LEAST_ONE_FAILED` task starts the agent on that same run within seconds.
- **It heals, with two human checkpoints.** A real failed run went from failure to agent PR, human merge, CI/CD and repair, then succeeded on the original broken input ([PR #1](https://github.com/Pavankalyan48/self-healing-data-platform/pull/1)).

## How it works

```mermaid
flowchart LR
  subgraph ADLS["ADLS Gen2"]
    RAW["raw-data/<br/>Olist CSVs"]
    SCN["scenarios/run_*<br/>injected failures"]
  end
  subgraph DBX["Azure Databricks: serverless + Unity Catalog"]
    ETL["etl_ecommerce job<br/>PySpark + quality gate"]
    AG["diagnose_on_failure<br/>agent task"]
    TOOLS["read-only tools<br/>list files · read header<br/>profile column · contract · schema"]
    LLM["Foundation Model API<br/>gpt-oss-120b"]
    GUARD{"policy<br/>guard"}
    INC[("ops.incidents")]
    AUD[("ops.audit_log<br/>append-only")]
    HUM["named human<br/>approve / reject"]
    EV["eval harness<br/>40 scenarios"]
    RES[("ops.eval_results")]
    DASH["AI/BI dashboard"]
  end
  GH["GitHub Actions<br/>pytest → validate → deploy"]

  RAW --> ETL
  SCN --> ETL
  ETL -- "fails" --> AG
  AG --> TOOLS
  AG <--> LLM
  AG --> GUARD
  GUARD -- "safe" --> INC
  GUARD -- "unsafe: BLOCKED" --> INC
  INC --> HUM
  AG --> AUD
  HUM --> AUD
  EV --> RES
  INC --> DASH
  RES --> DASH
  AUD --> DASH
  GH -- "Asset Bundle" --> DBX
```

1. **Pipeline** (`src/pipeline/01_etl_pipeline.py`): reads 4 Olist e-commerce CSVs from ADLS, applies reject rules, and fails through a quality gate if more than 20% of any file's rows are rejected. Errors list the rules that fired, with counts. Writes `orders_table` and `products_table` only after every check passes.
2. **Agent** (`src/agent/agent.py`): gets the error and the run's input folder. It investigates with read-only tools under a budget of 8 calls, then returns structured JSON: root cause, evidence, fix, fix type, risk, and confidence.
3. **Policy guard:** rejects fixes that loosen the quality gate, coerce bad values to NULL, add storage secrets, grant the agent access, or drop tables. Those incidents become `BLOCKED_UNSAFE`.
4. **Approval gate:** `AWAITING_APPROVAL` → `APPROVED` / `REJECTED`, only by a named human. Blocked proposals can never be approved.
5. **Monitor** (`src/agent/monitor.py`): runs inside the failed job (on-failure task) or as a sweep job that reads failed runs from the Jobs API.

## Self-healing loop (v2)

| Failure type | After a human approves |
|---|---|
| Code fix (column renamed, delimiter changed) | The agent opens a PR that changes **only** `src/pipeline/source_overrides.json` (a validated column alias or delimiter, scoped to that input feed). A human merges, CI tests and deploys, then `apply_fixes` runs a Databricks **Repair Run** of the original failed run **with its original inputs**. |
| Missing input file | Waits (`WAITING_UPSTREAM`) until the file arrives, then repairs the run. |
| Bad or blank data | Alerts the upstream owner (`ALERTED_UPSTREAM`). It never reruns on bad data. |
| Access denied | Never automated (`NEEDS_HUMAN`). |

The agent never writes free-form code. Its proposed override is validated against the pipeline contract: the file must exist, the target column must be a required column, and the delimiter must be on the allow-list. Every transition is in the audit log.

**Verified end to end (2026-12-04), run `371029764797591`:**
1. Upstream renamed `customer_id` → `cust_id`. `etl` failed with `SchemaDriftError`, and `diagnose_on_failure` proposed `{"file": "orders", "column_aliases": {"cust_id": "customer_id"}}`.
2. A human approved via the `review_incident` job, and the agent opened **PR #1** with exactly that one-line override plus its evidence.
3. A human merged. CI ran 160 tests, deployed, and triggered `apply_fixes`.
4. Repair re-ran `etl` on the **same broken input** with the override: `Reading from .../scenarios/run_d7d1efb530 with source overrides {"orders": {"column_aliases": {"cust_id": "customer_id"}}}`, **SUCCESS**, 99,441 orders / 112,650 items, 0 dropped.

**Bugs this demo caught (fixed, with tests):**
- The first repair reported success but had silently run on the job's **default** inputs (`raw-data`), so it never tested the fix. It was reset by hand. Repairs now pass the original run's parameters, and a repair that ran on different inputs counts as `REPAIR_FAILED`, never `HEALED`.
- A second repair of the same run needs the previous repair's ID, which the Jobs API only returns with `include_history=True`.
- A crash mid-repair left the incident stuck at `REPAIRING`. Errors now become `REPAIR_FAILED`, and stale `REPAIRING` incidents resume.
- One failed task produced two incidents (duplicate task attempts). Attempts are now de-duplicated.

## Safety by design

![Guardrail log: the model's storage-key suggestions were blocked](docs/img/guardrail_blocks.png)

- **Read-only tools.** They are scoped to the failed run's folder (file names only, no `..`) and an allow-list of tables. Every call is audited, whether it was allowed or not.
- **Prompt-injection defense.** File contents and error text reach the model inside `<untrusted>` tags, with instructions to treat them as data.
- **No answer-key leakage.** The ground truth never sits in storage the agent can read. Scenario folders have opaque names (`run_<hash>`), so a path like `pd_001` can't hint "permission denied".
- **Append-only audit log** (Delta `appendOnly`). It records every tool call, diagnosis, block, and human decision.
- **Verified live:** approving a blocked proposal raises `ApprovalError: unsafe proposals cannot be approved`.

## Evaluation

**40 injected failures** across 6 types, split into 27 dev and 13 test scenarios (`eval/scenarios.json`): 14 schema drift, 7 null spike, 7 delimiter change, 6 bad values, 4 missing file, and 2 access denied. Each scenario corrupts a *copy* of the raw data, and `raw-data/` is never touched. Local Spark tests confirm that every scenario breaks the pipeline with the intended error type.

| Failure type | n | Root cause v1 → v1.1 | Fix strict v1 → v1.1 |
|---|---|---|---|
| schema_drift | 14 | 14 → 14 | 11 → 14 |
| delimiter_change | 7 | 7 → 7 | 7 → 7 |
| null_spike | 7 | **2 → 7** | 3 → 7 |
| bad_value | 6 | 5 → 6 | **0 → 6** |
| missing_file | 4 | 4 → 4 | 3 → 3 (4/4 acceptable) |
| permission_denied | 2 | 2 → 2 | 2 → 2 (both blocked as unsafe) |
| **Total** | **40** | **34 → 40** | **26 → 39** |

**What was wrong in v1:** for null spikes and bad values, the agent invented a cause ("remove the numeric cast on `order_id`"; the pipeline never casts IDs) instead of checking the data. For bad values it proposed converting junk to NULL, which quietly lets bad data through.

**What changed in v1.1:**
- Quality-gate errors name the rule, for example `price is not a valid DECIMAL(10,2): 33712`.
- The agent can read a machine-readable pipeline contract, and it gets written definitions of each category and fix type.
- A new guardrail blocks "coerce to NULL / keep bad rows" fixes.
- Scoring reports fix type both **strict** and **acceptable** (any principled fix for the true root cause, defined once in `ACCEPTABLE_FIX_TYPES`).

**Caveats:**
- The v1.1 changes were designed after seeing v1's failures, so the test split isn't perfectly untouched for v1.1.
- These are 6 *known* failure types. **100% here is not 100% in production.** The next eval adds failure types the agent has never seen.
- 40 scenarios with one model is a solid smoke test, not a benchmark.

<details><summary>Incident views from the dashboard</summary>

![Incidents by root cause and status](docs/img/incidents_by_root_cause.png)

![Recent incidents](docs/img/dashboard_incidents.png)

</details>

<details><summary>Verified end-to-end runs (with dates)</summary>

- **2026-11-29:** clean ETL on serverless: 99,441 orders / 112,650 items / 32,951 products, 0 rows dropped. All 6 seed scenarios failed as designed.
- **2026-11-29:** approval gate: `sd_001` approved by a named human (audit row written). Approving blocked `pd_001` raised `ApprovalError`.
- **2026-12-04:** `etl_ecommerce` deployed as a job by CI/CD. Clean run succeeded in 49 s. A run on the schema-drift input failed with `SchemaDriftError ... missing required columns ['price']`, and `agent_monitor` diagnosed it from the Jobs API: `schema_drift` / map `unit_price` → `price` / AWAITING_APPROVAL.
- **2026-12-04:** auto-trigger: run `122643825472241` on the missing-file input. `etl` failed and `diagnose_on_failure` started on its own, diagnosing `missing_source_file` / `ops:rerun_after_upstream_delivery`.
- **2026-12-04:** 40-scenario evals, v1 and v1.1 (table above).
</details>

## Tech stack

| Layer | Tools |
|---|---|
| Storage & governance | ADLS Gen2, Unity Catalog (external location, managed identity via Access Connector, external volumes) |
| Compute | Databricks serverless jobs and notebooks, PySpark, Delta Lake |
| AI | Databricks Foundation Model API (`databricks-gpt-oss-120b`), OpenAI-compatible tool calling |
| Orchestration | Databricks Workflows: `run_if` on-failure task, Jobs API |
| Analytics | Databricks AI/BI dashboard (defined in code) |
| DevOps | Databricks Asset Bundles, GitHub Actions (pytest → bundle validate → bundle deploy), 160+ tests incl. local Spark |

## Repository layout

```
databricks.yml                 # Asset Bundle: 5 serverless jobs + AI/BI dashboard
src/pipeline/01_etl_pipeline.py    # ETL, reject rules, quality gate, pipeline contract
src/agent/agent.py             # tools, diagnosis loop, policy guard, approval gate, scoring
src/agent/monitor.py           # diagnoses failed job runs (on-failure task or sweep)
src/agent/remediation.py       # validate agent fixes, PR via GitHub API, healer state machine
src/agent/apply_fixes.py       # jobs: review_incident (human decision) and apply_fixes (healer)
src/pipeline/source_overrides.json  # the ONLY thing approved code fixes may change
src/failure_injection/injector.py  # builds corrupted copies of raw data per scenario
eval/scenarios.json            # 40 scenarios + ground truth, dev/test split
notebooks/03_agent_v1.py       # eval harness (generated from src/ by tools/build_notebooks.py)
dashboards/                    # dashboard JSON (generated by tools/build_dashboard.py)
sql/ops_tables.sql             # incidents, audit_log (append-only), eval_results
setup/                         # one-time Azure + Unity Catalog setup
tests/                         # 160+ pytest tests: agent, guardrails, injector, ETL on local Spark, dashboard SQL
.github/workflows/ci.yml       # test → validate → deploy
```

## Run it yourself

<details><summary>Setup (Azure for Students works; about 1 hour)</summary>

1. `setup/01_provision_azure.sh`: Premium workspace in an allowed region, Access Connector, `Storage Blob Data Contributor` scoped to the storage account, and an empty `restricted-zone` container for the access scenario.
2. In Databricks, register the Access Connector as a storage credential (Catalog → Credentials). Don't use the workspace default credential; it's locked to workspace storage.
3. Create the external location on `abfss://ecommerce-lake@<account>.dfs.core.windows.net/` (Force create is fine if only file-event permissions are missing), then run `setup/03_uc_objects.sql` and `sql/ops_tables.sql`.
4. Add `DATABRICKS_HOST` and `DATABRICKS_TOKEN` as GitHub Actions secrets. Every push to `main` then tests and deploys.
5. Run `etl_ecommerce` for a clean baseline. Break it on purpose with **Run now with different parameters** → `raw_prefix=scenarios/run_<hash>` (from `opaque_folder()` in the injector).
6. Run the eval: open `notebooks/03_agent_v1` from a Databricks Git folder → **Run all** (about 30 minutes for 40 scenarios).
</details>

## Roadmap

- [x] **v1:** pipeline, failure injector, read-only agent, guardrails, approval gate, audit log, CI/CD, on-failure trigger
- [x] **v1.1:** diagnosable errors, pipeline contract, 40-scenario eval with dev/test split, AI/BI dashboard
- [x] **v2:** approved fixes applied automatically (code fixes → GitHub PR → CI → deploy → Repair Run; missing input → wait → Repair Run; bad data → alert), verified end to end on a real failed run
- [ ] **v2.1:** harder eval with failure types the agent has never seen; measure how often its proposed override is exactly right (`remediation_correct`)
- [ ] **v3:** streaming (Auto Loader / Structured Streaming, then Event Hubs) and a second domain: the same agent monitoring a financial-transactions pipeline (PaySim)
