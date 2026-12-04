"""Job entrypoints: `review` (a human approves/rejects) and `apply` (the healer pass).

  review: --incident-id X --decision approve|reject  (approver = the user running the job)
          then triggers the apply_fixes job so the fix starts right away.
  apply:  moves APPROVED / PR_OPEN / WAITING_UPSTREAM real incidents forward (see remediation.py).
"""
from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import json
import sys
import uuid


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["review", "apply"])
    p.add_argument("--src-root", required=True)
    p.add_argument("--ops", default="selfheal.ops")
    p.add_argument("--repo", default="Pavankalyan48/self-healing-data-platform")
    p.add_argument("--secret-scope", default="selfheal")
    p.add_argument("--secret-key", default="github_token")
    p.add_argument("--incident-id")
    p.add_argument("--decision", choices=["approve", "reject"])
    p.add_argument("--apply-job-suffix", default="apply_fixes")
    p.add_argument("--repair-timeout-min", type=int, default=25)
    a, _ = p.parse_known_args(argv)

    sys.path.insert(0, a.src_root)
    from agent.agent import ApprovalError, decide
    from agent.monitor import run_result
    from agent.remediation import GitHub, Healer, ensure_columns
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.runtime import dbutils
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    w = WorkspaceClient()
    now = lambda: dt.datetime.now(dt.timezone.utc)
    inc_t, aud_t = f"{a.ops}.incidents", f"{a.ops}.audit_log"
    ensure_columns(spark, a.ops)

    def update(incident_id, **fields):
        sets = ", ".join(f"{k} = NULL" if v is None else f"{k} = :{k}" for k, v in fields.items())
        params = {k: v for k, v in fields.items() if v is not None}
        spark.sql(f"UPDATE {inc_t} SET {sets} WHERE incident_id = :_id",
                  args={**params, "_id": incident_id})

    def audit(incident_id, action, actor="agent", allowed=True, reason=None, result_summary=None):
        schema = spark.table(aud_t).schema
        row = {"event_id": str(uuid.uuid4()), "event_ts": now(), "incident_id": incident_id,
               "actor": actor, "action": action, "tool_name": None, "tool_args": None,
               "allowed": allowed, "reason": reason, "result_summary": result_summary}
        spark.createDataFrame([tuple(row.get(f.name) for f in schema.fields)], schema) \
            .write.mode("append").saveAsTable(aud_t)

    if a.mode == "review":
        me = w.current_user.me().user_name
        row = spark.table(inc_t).where(f"incident_id = '{a.incident_id}'").first()
        if row is None:
            raise SystemExit(f"no incident {a.incident_id}")
        try:
            updated = decide(row.asDict(), me, a.decision == "approve", now())
        except ApprovalError as e:
            audit(a.incident_id, "blocked", actor=f"human:{me}", allowed=False, reason=str(e),
                  result_summary=f"{a.decision} refused")
            raise
        update(a.incident_id, status=updated["status"], approved_by=me, decided_at=updated["decided_at"])
        audit(a.incident_id, a.decision, actor=f"human:{me}",
              result_summary=f"status -> {updated['status']}")
        print(f"{a.incident_id} -> {updated['status']} by {me}")
        if a.decision == "approve":
            for job in w.jobs.list(expand_tasks=False):
                if job.settings and (job.settings.name or "").endswith(a.apply_job_suffix):
                    w.jobs.run_now(job_id=job.job_id)
                    print(f"triggered {job.settings.name}")
        return

    # ---------------------------------------------------------------- apply
    spec = importlib.util.spec_from_file_location("etl", f"{a.src_root}/pipeline/01_etl_pipeline.py")
    etl = importlib.util.module_from_spec(spec); spec.loader.exec_module(etl)
    contract = etl.pipeline_contract(20.0)
    with open(f"{a.src_root}/pipeline/source_overrides.json") as f:
        deployed = json.load(f)
    try:
        token = dbutils.secrets.get(a.secret_scope, a.secret_key)
    except Exception as e:  # missing scope/secret: code fixes wait, ops fixes still proceed
        print(f"no GitHub token ({type(e).__name__}); code fixes will wait")
        token = None
    gh = GitHub(a.repo, token) if token else None

    def run_params(run_id):
        run = w.jobs.get_run(run_id)
        params = {}
        job = w.jobs.get(run.job_id)
        for pd in job.settings.parameters or []:
            params[pd.name] = pd.default
        for jp in run.job_parameters or []:
            if jp.value is not None:
                params[jp.name] = jp.value
        return params

    def inputs_present(container, prefix):
        base = f"abfss://{container}@selfhealdp1.dfs.core.windows.net/{prefix}"
        try:
            names = {f.name for f in dbutils.fs.ls(base)}
        except Exception:
            return False, list(etl.FILES.values())
        missing = [n for n in etl.FILES.values() if n not in names]
        return not missing, missing

    def repair(run_id, task_key, job_parameters):
        run = w.jobs.get_run(run_id, include_history=True)   # repair_history only with this flag
        repairs = [h.id for h in (run.repair_history or [])
                   if h.id is not None and not (h.type and h.type.value == "ORIGINAL")]
        # Re-run with the ORIGINAL inputs. Without this, Databricks falls back to the job's
        # default parameters and a "successful" repair would not have tested the fix at all.
        waiter = w.jobs.repair_run(run_id=run_id, rerun_tasks=[task_key],
                                   latest_repair_id=repairs[-1] if repairs else None,
                                   job_parameters={k: str(v) for k, v in job_parameters.items()
                                                   if v is not None})
        repair_id = getattr(waiter.response, "repair_id", None)
        try:
            done = waiter.result(timeout=dt.timedelta(minutes=a.repair_timeout_min))
        except Exception as e:
            return repair_id, False, f"{type(e).__name__}: {str(e)[:200]}"
        attempts = [t for t in done.tasks if t.task_key == task_key]
        state = run_result(attempts[-1].as_dict()) if attempts else None
        used = {jp.name: jp.value if jp.value is not None else jp.default
                for jp in (done.job_parameters or [])}
        drift = {k: (v, used.get(k)) for k, v in job_parameters.items()
                 if v is not None and str(used.get(k)) != str(v)}
        if drift:
            return repair_id, False, f"repair ran with different inputs {drift}; not counted as healed"
        return repair_id, state == "SUCCESS", f"task {task_key} -> {state} on {job_parameters}"

    healer = Healer(contract, run_params, inputs_present, repair, update, audit, now,
                    github=gh, deployed_overrides=deployed)
    rows = spark.sql(f"SELECT * FROM {inc_t} WHERE scenario_id IS NULL "
                     f"AND status IN ('APPROVED', 'PR_OPEN', 'WAITING_UPSTREAM', 'REPAIRING')").collect()
    print(f"{len(rows)} incident(s) to move forward")
    for r in rows:
        inc = r.asDict()
        before = inc["status"]
        after = healer.process(inc)
        print(json.dumps({"incident_id": inc["incident_id"], "from": before, "to": after,
                          "fix_type": inc.get("fix_type")}))


if __name__ == "__main__":
    main()
