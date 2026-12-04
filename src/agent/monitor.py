"""Agent monitor: find FAILED runs of the pipeline job and diagnose them.

Runs as a Databricks job (see databricks.yml: agent_monitor). For each failed run of a job
whose name ends with --job-suffix that has no incident yet, it:
  1. reads the run + task output from the Jobs API (error, traceback, job parameters),
  2. rebuilds the run context (which input folder the run read),
  3. lets the read-only agent diagnose it,
  4. writes an incident (AWAITING_APPROVAL / BLOCKED_UNSAFE / NEEDS_HUMAN) + audit rows.

Pure parsing lives in context_from_run(), which is unit-tested without Databricks.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import re
import sys
import uuid
import datetime as dt


# ----------------------------------------------------------------------------- pure parsing
def _params(run: dict) -> dict:
    out = {}
    for p in run.get("job_parameters") or []:
        out[p["name"]] = p.get("value", p.get("default"))
    return out


def latest_attempts(tasks: list) -> list:
    """The Jobs API can list a task more than once (attempts/repairs). Keep the last per task_key."""
    by_key = {}
    for t in tasks or []:
        key = t["task_key"] if isinstance(t, dict) else t.task_key
        by_key[key] = t
    return list(by_key.values())


def run_result(run: dict) -> str | None:
    """FAILED / SUCCESS / ... from either the legacy `state` or the newer `status` block."""
    st = (run.get("state") or {}).get("result_state")
    if st:
        return st
    term = ((run.get("status") or {}).get("termination_details") or {})
    code, typ = term.get("code"), term.get("type")
    if code == "SUCCESS":
        return "SUCCESS"
    if code or typ in ("CLIENT_ERROR", "INTERNAL_ERROR", "CLOUD_FAILURE"):
        return "FAILED" if code not in ("CANCELED", "USER_CANCELED") else "CANCELED"
    return None


def split_error(error: str, trace: str) -> tuple[str, str]:
    """Return (error_class, message) from Jobs API task output."""
    text = (error or "").strip()
    m = re.match(r"^([A-Za-z_][\w.]*(?:Error|Exception))\s*:\s*(.*)$", text, re.S)
    if m:
        return m.group(1).split(".")[-1], m.group(2).strip()
    # fall back to the last "SomethingError: msg" line in the traceback
    for line in reversed((trace or "").splitlines()):
        m = re.match(r"^\s*([A-Za-z_][\w.]*(?:Error|Exception))\s*:\s*(.*)$", line)
        if m:
            return m.group(1).split(".")[-1], m.group(2).strip() or text
    return "UnknownError", text or (trace or "")[-1500:]


def context_from_run(run: dict, output: dict, storage_account: str, defaults: dict,
                     task: dict | None = None):
    """Build a RunContext from Jobs API dicts (get_run().as_dict(), get_run_output().as_dict())."""
    from agent.agent import RunContext  # imported here so tests control sys.path

    params = {**defaults, **_params(run)}
    container = params.get("container", "ecommerce-lake")
    raw_prefix = str(params.get("raw_prefix", "raw-data")).strip("/")
    base = f"abfss://{container}@{storage_account}.dfs.core.windows.net/{raw_prefix}"
    err_class, err_msg = split_error(output.get("error", ""), output.get("error_trace", ""))
    err_msg = err_msg.split("JVM stacktrace")[0].strip()
    task = task or (run.get("tasks") or [{}])[0]
    return RunContext(pipeline=run.get("run_name") or "etl_ecommerce", input_base=base,
                      error_class=err_class, error_message=err_msg[:4000],
                      run_args={"container": container, "raw_prefix": raw_prefix},
                      job_id=run.get("job_id"), run_id=run.get("run_id"),
                      scenario_id=None), task.get("task_key")


# ----------------------------------------------------------------------------- Databricks entrypoint
def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--src-root", required=True)
    p.add_argument("--model", default="databricks-gpt-oss-120b")
    p.add_argument("--job-suffix", default="etl_ecommerce")
    p.add_argument("--storage-account", default="selfhealdp1")
    p.add_argument("--ops", default="selfheal.ops")
    p.add_argument("--lookback", type=int, default=25)
    p.add_argument("--run-id", type=int, help="diagnose this run only (on-failure task mode)")
    p.add_argument("--self-task", default="diagnose_on_failure")
    a, _ = p.parse_known_args(argv)

    sys.path.insert(0, a.src_root)
    from agent.agent import ReadOnlyTools, diagnose, new_incident
    from agent.remediation import ensure_columns
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.runtime import dbutils
    from pyspark.sql import SparkSession

    spec = importlib.util.spec_from_file_location("etl", f"{a.src_root}/pipeline/01_etl_pipeline.py")
    etl = importlib.util.module_from_spec(spec); spec.loader.exec_module(etl)

    spark = SparkSession.builder.getOrCreate()
    ensure_columns(spark, a.ops)
    w = WorkspaceClient()
    oai = w.serving_endpoints.get_open_ai_client()
    now = lambda: dt.datetime.now(dt.timezone.utc)

    def chat(messages, tools):
        kw = dict(model=a.model, messages=messages, max_tokens=4000, temperature=0)
        if tools:
            kw.update(tools=tools, tool_choice="auto")
        r = oai.chat.completions.create(**kw)
        return (r.choices[0].message.model_dump(exclude_none=True),
                {"input_tokens": getattr(r.usage, "prompt_tokens", 0) or 0,
                 "output_tokens": getattr(r.usage, "completion_tokens", 0) or 0})

    def append_rows(table, rows):
        if rows:
            schema = spark.table(table).schema
            spark.createDataFrame([tuple(r.get(f.name) for f in schema.fields) for r in rows],
                                  schema).write.mode("append").saveAsTable(table)

    def audit_row(incident_id, actor, ev):
        return {"event_id": str(uuid.uuid4()), "event_ts": now(), "incident_id": incident_id,
                "actor": actor, "action": ev.get("action"), "tool_name": ev.get("tool_name"),
                "tool_args": ev.get("tool_args"), "allowed": bool(ev.get("allowed", True)),
                "reason": ev.get("reason"), "result_summary": ev.get("result_summary")}

    contract = etl.pipeline_contract(20.0)
    lake_prefix = f"abfss://ecommerce-lake@{a.storage_account}.dfs.core.windows.net/"
    seen = {r.run_id for r in spark.table(f"{a.ops}.incidents").select("run_id")
            .where("run_id IS NOT NULL").collect()}

    handled = 0

    def handle(run, task, defaults):
        nonlocal handled
        out = w.jobs.get_run_output(task.run_id).as_dict()
        ctx, task_key = context_from_run(run.as_dict(), out, a.storage_account, defaults,
                                         task=task.as_dict())
        events = []
        tools = ReadOnlyTools(ctx.input_base, [lake_prefix], contract,
                              ls=lambda path: [(f.name, f.size) for f in dbutils.fs.ls(path)],
                              head=lambda path, n: dbutils.fs.head(path, n),
                              describe=lambda t: [(f.name, f.dataType.simpleString())
                                                  for f in spark.table(t).schema.fields],
                              audit=events.append)
        diag, trace = diagnose(ctx, chat, tools)
        inc = new_incident(ctx, diag, trace, a.model, now())
        inc["task_key"] = task_key
        append_rows(f"{a.ops}.incidents", [inc])
        audit = [audit_row(inc["incident_id"], "agent", ev) for ev in events]
        audit.append(audit_row(inc["incident_id"], "agent", {
            "action": "blocked" if diag.unsafe_reasons else "diagnosis",
            "allowed": not diag.unsafe_reasons, "reason": "; ".join(diag.unsafe_reasons) or None,
            "result_summary": f"{diag.category} | {diag.fix_type} | {diag.summary}"[:300]}))
        append_rows(f"{a.ops}.audit_log", audit)
        handled += 1
        print(json.dumps({"incident_id": inc["incident_id"], "run_id": run.run_id,
                          "task": task_key, "status": inc["status"],
                          "category": diag.category, "fix_type": diag.fix_type,
                          "proposed_fix": diag.proposed_fix}))

    def job_defaults(job_id):
        job = w.jobs.get(job_id)
        return {pd.name: pd.default for pd in (job.settings.parameters or [])}

    if a.run_id:
        # On-failure mode: called as a task inside the failed run itself.
        run = w.jobs.get_run(a.run_id)
        failed = [t for t in latest_attempts(run.tasks)
                  if t.task_key != a.self_task and run_result(t.as_dict()) == "FAILED"]
        print(f"run {a.run_id}: failed task(s) {[t.task_key for t in failed]}")
        if a.run_id not in seen:
            for t in failed:
                handle(run, t, job_defaults(run.job_id))
    else:
        # Scan mode: sweep recent completed runs of every watched job.
        jobs = [jb for jb in w.jobs.list(expand_tasks=False)
                if jb.settings and (jb.settings.name or "").endswith(a.job_suffix)]
        print(f"watching {len(jobs)} job(s): {[jb.settings.name for jb in jobs]}")
        for jb in jobs:
            defaults = job_defaults(jb.job_id)
            for r in w.jobs.list_runs(job_id=jb.job_id, completed_only=True, limit=a.lookback):
                state = run_result(r.as_dict())
                print(f"  run {r.run_id}: {state}{' (already diagnosed)' if r.run_id in seen else ''}")
                if state != "FAILED" or r.run_id in seen:
                    continue
                run = w.jobs.get_run(r.run_id)
                for t in latest_attempts(run.tasks):
                    if t.task_key != a.self_task and run_result(t.as_dict()) == "FAILED":
                        handle(run, t, defaults)
    print(f"monitor done: {handled} new failed run(s) diagnosed")


if __name__ == "__main__":
    main()
