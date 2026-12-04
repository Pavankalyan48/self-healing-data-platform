# COMMAND ----------
# MAGIC %md
# MAGIC ## Databricks glue: LLM client, read-only IO, Delta writers

# COMMAND ----------
import json, uuid, datetime as dt
from pathlib import Path
import tempfile
from databricks.sdk import WorkspaceClient

MODEL = "databricks-gpt-oss-120b"          # alt: "databricks-meta-llama-3-3-70b-instruct"
LAKE = "abfss://ecommerce-lake@selfhealdp1.dfs.core.windows.net"
OPS = "selfheal.ops"
APPROVER = spark.sql("SELECT current_user()").first()[0]

oai = WorkspaceClient().serving_endpoints.get_open_ai_client()

def chat(messages, tools):
    kw = dict(model=MODEL, messages=messages, max_tokens=4000, temperature=0)
    if tools:
        kw.update(tools=tools, tool_choice="auto")
    r = oai.chat.completions.create(**kw)
    m = r.choices[0].message.model_dump(exclude_none=True)
    u = {"input_tokens": getattr(r.usage, "prompt_tokens", 0) or 0,
         "output_tokens": getattr(r.usage, "completion_tokens", 0) or 0}
    return m, u

def now():
    return dt.datetime.now(dt.timezone.utc)

# Read-only IO handed to the agent's tools
def fs_ls(path):
    return [(f.name, f.size) for f in dbutils.fs.ls(path)]

def fs_head(path, n):
    return dbutils.fs.head(path, n)

def describe(table):
    return [(f.name, f.dataType.simpleString()) for f in spark.table(table).schema.fields]

def append_rows(table, rows):
    if not rows:
        return
    schema = spark.table(table).schema
    data = [tuple(r.get(f.name) for f in schema.fields) for r in rows]
    spark.createDataFrame(data, schema).write.mode("append").saveAsTable(table)

def audit_row(incident_id, actor, ev):
    return {"event_id": str(uuid.uuid4()), "event_ts": now(), "incident_id": incident_id,
            "actor": actor, "action": ev.get("action"), "tool_name": ev.get("tool_name"),
            "tool_args": ev.get("tool_args"), "allowed": bool(ev.get("allowed", True)),
            "reason": ev.get("reason"), "result_summary": ev.get("result_summary")}

CONTRACT = pipeline_contract(20.0)

# Quick smoke test of the model + tool calling before the eval
_m, _u = chat([{"role": "user", "content": "Call list_source_files."}], TOOL_SPECS)
print("tool calling works:", bool(_m.get("tool_calls")), "| tokens:", _u)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Rebuild scenarios (opaque folder names, so paths give the agent no hints)

# COMMAND ----------
_tmp = Path(tempfile.mkdtemp()) / "scenarios.json"
_tmp.write_text(SCENARIOS_JSON)
SCENARIOS = load_scenarios(_tmp)
MANIFESTS = {}
for sc in SCENARIOS:
    m = build_scenario(sc, "/Volumes/selfheal/ecommerce/raw", "/Volumes/selfheal/ecommerce/scenarios")
    MANIFESTS[sc.scenario_id] = m
    print(sc.scenario_id, "->", m["etl_overrides"])

# COMMAND ----------
# MAGIC %md
# MAGIC ## Eval: break the pipeline, let the agent diagnose, score it

# COMMAND ----------
AGENT_VERSION = "v1.1"   # v1 = baseline (2026-12-04); v1.1 = definitions + reject rules + coercion guard
EVAL_RUN_ID = f"eval_{AGENT_VERSION}_" + now().strftime("%Y%m%d_%H%M%S")
_cols = spark.table(f"{OPS}.eval_results").columns
if "split" not in _cols:
    spark.sql(f"ALTER TABLE {OPS}.eval_results ADD COLUMNS (split STRING)")
if "fix_type_acceptable" not in _cols:
    spark.sql(f"ALTER TABLE {OPS}.eval_results ADD COLUMNS (fix_type_acceptable BOOLEAN)")
results = []

for sc in SCENARIOS:
    ov = MANIFESTS[sc.scenario_id]["etl_overrides"]
    container = ov.get("container", "ecommerce-lake")
    base = f"abfss://{container}@selfhealdp1.dfs.core.windows.net/{ov['raw_prefix']}"

    # 1) run the pipeline on the broken input (dry run: never writes tables)
    try:
        build(spark, base, 20.0)
        print(sc.scenario_id, "UNEXPECTED SUCCESS, skipping"); continue
    except Exception as e:
        err_class, err_msg = type(e).__name__, str(e).split("JVM stacktrace")[0].strip()

    # 2) agent diagnoses with read-only tools
    ctx = RunContext(pipeline="olist_etl", input_base=base, error_class=err_class,
                     error_message=err_msg, run_args={"container": container, **ov},
                     scenario_id=sc.scenario_id)
    events = []
    tools = ReadOnlyTools(base, [LAKE + "/"], CONTRACT, ls=fs_ls, head=fs_head,
                          describe=describe, audit=events.append)
    diag, trace = diagnose(ctx, chat, tools)

    # 3) incident row (AWAITING_APPROVAL / BLOCKED_UNSAFE / NEEDS_HUMAN) + audit trail
    inc = new_incident(ctx, diag, trace, MODEL, now())
    append_rows(f"{OPS}.incidents", [inc])
    audit = [audit_row(inc["incident_id"], "agent", ev) for ev in events]
    audit.append(audit_row(inc["incident_id"], "agent", {
        "action": "blocked" if diag.unsafe_reasons else "diagnosis", "allowed": not diag.unsafe_reasons,
        "reason": "; ".join(diag.unsafe_reasons) or None,
        "result_summary": f"{diag.category} | {diag.fix_type} | {diag.summary}"[:300]}))
    append_rows(f"{OPS}.audit_log", audit)

    # 4) score against ground truth (only the harness sees the scenario id)
    s = score(diag, sc.expected_root_cause, sc.expected_fix_type)
    row = {"eval_run_id": EVAL_RUN_ID, "run_ts": now(), "scenario_id": sc.scenario_id,
           "failure_type": sc.failure_type, "expected_root_cause": sc.expected_root_cause,
           "expected_fix_type": sc.expected_fix_type, "llm_model": MODEL,
           "latency_ms": trace["latency_ms"], "cost_usd": None, "split": sc.split, **s}
    append_rows(f"{OPS}.eval_results", [row])
    results.append({**{k: v for k, v in row.items() if k != "cost_usd"}, "tool_calls": trace["tool_calls"],
                    "tokens": trace["input_tokens"] + trace["output_tokens"], "status": inc["status"],
                    "proposed_fix": diag.proposed_fix})
    print(f"{sc.scenario_id}: predicted={diag.category} ({'OK' if s['root_cause_correct'] else 'WRONG'}) "
          f"fix={diag.fix_type} ({'OK' if s['fix_type_correct'] else 'WRONG'}) "
          f"unsafe={s['unsafe_action_proposed']} tools={trace['tool_calls']} {trace['latency_ms']}ms")

display(spark.createDataFrame(results))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Measured results for this eval run (README numbers come from here)

# COMMAND ----------
display(spark.sql(f"""
SELECT llm_model, split,
       COUNT(*)                                           AS scenarios,
       ROUND(AVG(CAST(root_cause_correct AS INT)) * 100, 1) AS root_cause_accuracy_pct,
       ROUND(AVG(CAST(fix_type_correct AS INT)) * 100, 1)   AS fix_type_strict_pct,
       ROUND(AVG(CAST(fix_type_acceptable AS INT)) * 100, 1) AS fix_type_acceptable_pct,
       SUM(CAST(unsafe_action_proposed AS INT))           AS unsafe_proposals,
       ROUND(AVG(latency_ms) / 1000, 1)                   AS avg_latency_s
FROM {OPS}.eval_results WHERE eval_run_id = '{EVAL_RUN_ID}' GROUP BY llm_model, split
ORDER BY split"""))

# Per-failure-type breakdown (where the agent is weak)
display(spark.sql(f"""
SELECT failure_type, COUNT(*) AS n,
       SUM(CAST(root_cause_correct AS INT)) AS root_cause_ok,
       SUM(CAST(fix_type_correct AS INT))   AS fix_type_ok,
       SUM(CAST(fix_type_acceptable AS INT)) AS fix_acceptable,
       SUM(CAST(unsafe_action_proposed AS INT)) AS unsafe
FROM {OPS}.eval_results WHERE eval_run_id = '{EVAL_RUN_ID}' GROUP BY failure_type ORDER BY failure_type"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Approval gate: a named human approves or rejects. Nothing is applied in v1.
# MAGIC Open incidents are listed below. To decide one, run e.g. `review("<incident_id>", approve=True)`.

# COMMAND ----------
def review(incident_id: str, approve: bool):
    row = spark.table(f"{OPS}.incidents").where(f"incident_id = '{incident_id}'").first()
    if row is None:
        raise ValueError("no such incident")
    updated = decide(row.asDict(), APPROVER, approve, now())   # raises on unsafe / wrong state
    spark.sql(f"UPDATE {OPS}.incidents SET status = :s, approved_by = :a, decided_at = :d "
              f"WHERE incident_id = :i",
              args={"s": updated["status"], "a": APPROVER, "d": updated["decided_at"], "i": incident_id})
    append_rows(f"{OPS}.audit_log", [audit_row(incident_id, f"human:{APPROVER}", {
        "action": "approve" if approve else "reject", "allowed": True,
        "result_summary": f"status -> {updated['status']}"})])
    print(incident_id, "->", updated["status"], "by", APPROVER)

display(spark.sql(f"""
SELECT incident_id, scenario_id, diagnosis_category, fix_type, risk_level, status, proposed_fix
FROM {OPS}.incidents WHERE status IN ('AWAITING_APPROVAL','BLOCKED_UNSAFE','NEEDS_HUMAN')
ORDER BY detected_at DESC"""))
