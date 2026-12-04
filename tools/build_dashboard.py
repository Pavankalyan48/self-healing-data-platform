"""Generate dashboards/self_healing_ops.lvdash.json (Databricks AI/BI dashboard) from code.
Run:  python tools/build_dashboard.py      (CI checks the committed file is up to date)"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OPS = "selfheal.ops"
VERSION_EXPR = ("coalesce(nullif(regexp_extract(eval_run_id, 'eval_(v[0-9.]+)_', 1), ''), 'v1')")

DATASETS = {
    "kpis": f"""
SELECT SUM(CASE WHEN scenario_id IS NULL THEN 1 ELSE 0 END)                        AS pipeline_incidents,
       SUM(CASE WHEN scenario_id IS NULL AND status = 'AWAITING_APPROVAL' THEN 1 ELSE 0 END)
                                                                                  AS awaiting_approval,
       SUM(CASE WHEN scenario_id IS NOT NULL THEN 1 ELSE 0 END)                    AS eval_diagnoses,
       SUM(CASE WHEN status = 'HEALED' THEN 1 ELSE 0 END)                          AS healed,
       SUM(CASE WHEN status = 'BLOCKED_UNSAFE' THEN 1 ELSE 0 END)                  AS blocked_unsafe,
       ROUND(AVG(latency_ms) / 1000, 1)                                            AS avg_diagnosis_s,
       ROUND(SUM(COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0)) / 1000, 0) AS llm_tokens_k
FROM {OPS}.incidents""",
    "eval_runs": f"""
WITH runs AS (
  SELECT eval_run_id, {VERSION_EXPR} AS agent_version, MIN(run_ts) AS run_ts, COUNT(*) AS scenarios,
         ROUND(AVG(CAST(root_cause_correct AS INT)) * 100, 1) AS root_cause_pct,
         ROUND(AVG(CAST(fix_type_correct  AS INT)) * 100, 1) AS fix_strict_pct
  FROM {OPS}.eval_results GROUP BY eval_run_id HAVING COUNT(*) >= 40)
SELECT concat(agent_version, ' (', date_format(run_ts, 'MM-dd HH:mm'), ')') AS eval_run,
       run_ts, 'Root cause %' AS metric, root_cause_pct AS value FROM runs
UNION ALL
SELECT concat(agent_version, ' (', date_format(run_ts, 'MM-dd HH:mm'), ')'),
       run_ts, 'Fix type % (strict)', fix_strict_pct FROM runs""",
    "latest_by_type": f"""
WITH runs AS (SELECT eval_run_id, MIN(run_ts) AS started FROM {OPS}.eval_results
              GROUP BY eval_run_id HAVING COUNT(*) >= 40),
     latest AS (SELECT eval_run_id FROM runs ORDER BY started DESC LIMIT 1)
SELECT failure_type,
       ROUND(AVG(CAST(root_cause_correct AS INT)) * 100, 1) AS root_cause_pct,
       COUNT(*) AS scenarios
FROM {OPS}.eval_results WHERE eval_run_id IN (SELECT eval_run_id FROM latest)
GROUP BY failure_type""",
    "incidents_by_category": f"""
SELECT diagnosis_category, status, COUNT(*) AS incidents
FROM {OPS}.incidents GROUP BY diagnosis_category, status""",
    "recent_incidents": f"""
SELECT date_format(detected_at, 'yyyy-MM-dd HH:mm') AS detected,
       COALESCE(scenario_id, concat('run ', CAST(run_id AS STRING))) AS source,
       diagnosis_category, fix_type, status, COALESCE(pr_url, '') AS pr_url, proposed_fix
FROM {OPS}.incidents ORDER BY detected_at DESC LIMIT 100""",
    "guardrail_events": f"""
SELECT date_format(event_ts, 'yyyy-MM-dd HH:mm') AS event_time, actor, action,
       COALESCE(reason, '') AS reason, result_summary
FROM {OPS}.audit_log
WHERE action IN ('blocked', 'approve', 'reject', 'open_pr', 'repair', 'alert_upstream',
                 'waiting_upstream', 'needs_human') OR allowed = false
ORDER BY event_ts DESC LIMIT 100""",
}


def q(dataset, fields):
    return [{"name": "main_query", "query": {
        "datasetName": dataset, "disaggregated": True,
        "fields": [{"name": f, "expression": f"`{f}`"} for f in fields]}}]


def counter(name, field, title, x, y):
    return {"widget": {"name": name, "queries": q("kpis", [field]), "spec": {
        "version": 2, "widgetType": "counter",
        "encodings": {"value": {"fieldName": field, "displayName": title}},
        "frame": {"showTitle": True, "title": title}}},
        "position": {"x": x, "y": y, "width": 1, "height": 3}}


def bar(name, dataset, xf, yf, title, pos, color=None, x_title=None, y_title=None, grouped=False):
    enc = {"x": {"fieldName": xf, "scale": {"type": "categorical"}, "displayName": x_title or xf},
           "y": {"fieldName": yf, "scale": {"type": "quantitative"}, "displayName": y_title or yf}}
    fields = [xf, yf]
    spec = {"version": 3, "widgetType": "bar", "encodings": enc,
            "frame": {"showTitle": True, "title": title}}
    if color:
        enc["color"] = {"fieldName": color, "scale": {"type": "categorical"}, "displayName": color}
        fields.append(color)
        if grouped:
            spec["mark"] = {"layout": "group"}
    return {"widget": {"name": name, "queries": q(dataset, fields), "spec": spec}, "position": pos}


def table(name, dataset, cols, title, pos):
    return {"widget": {"name": name, "queries": q(dataset, cols), "spec": {
        "version": 2, "widgetType": "table",
        "encodings": {"columns": [{"fieldName": c, "displayName": c} for c in cols]},
        "frame": {"showTitle": True, "title": title}}}, "position": pos}


def text(name, md, pos):
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": md.splitlines(keepends=True)}},
            "position": pos}


def build():
    layout = [
        text("title", "# Self-Healing Data Platform Agent\n"
             "Failed pipeline runs → read-only diagnosis → guardrails → human approval. "
             "Source: `selfheal.ops` (incidents, audit_log, eval_results).",
             {"x": 0, "y": 0, "width": 6, "height": 2}),
        counter("c_incidents", "pipeline_incidents", "Real pipeline incidents", 0, 2),
        counter("c_awaiting", "awaiting_approval", "Awaiting approval (real)", 1, 2),
        counter("c_healed", "healed", "Runs healed after approval", 2, 2),
        counter("c_blocked", "blocked_unsafe", "Unsafe fixes blocked", 3, 2),
        counter("c_latency", "avg_diagnosis_s", "Avg diagnosis (s)", 4, 2),
        counter("c_tokens", "llm_tokens_k", "LLM tokens (thousands)", 5, 2),
        bar("b_eval_runs", "eval_runs", "eval_run", "value",
            "Eval accuracy by agent version (40 scenarios)",
            {"x": 0, "y": 5, "width": 3, "height": 6}, color="metric",
            x_title="Eval run", y_title="%", grouped=True),
        bar("b_latest_type", "latest_by_type", "failure_type", "root_cause_pct",
            "Latest eval: root-cause accuracy by failure type",
            {"x": 3, "y": 5, "width": 3, "height": 6}, x_title="Failure type", y_title="%"),
        bar("b_categories", "incidents_by_category", "diagnosis_category", "incidents",
            "Incidents by diagnosed root cause and status",
            {"x": 0, "y": 11, "width": 6, "height": 6}, color="status",
            x_title="Root cause", y_title="Incidents"),
        table("t_incidents", "recent_incidents",
              ["detected", "source", "diagnosis_category", "fix_type", "status", "pr_url", "proposed_fix"],
              "Recent incidents", {"x": 0, "y": 17, "width": 6, "height": 8}),
        table("t_guardrails", "guardrail_events",
              ["event_time", "actor", "action", "reason", "result_summary"],
              "Guardrails, approvals and healing actions (audit log)", {"x": 0, "y": 25, "width": 6, "height": 7}),
    ]
    return {
        "datasets": [{"name": n, "displayName": n, "queryLines": [l + "\n" for l in sql.strip().splitlines()]}
                     for n, sql in DATASETS.items()],
        "pages": [{"name": "overview", "displayName": "Overview", "layout": layout}],
    }


def main():
    out = ROOT / "dashboards/self_healing_ops.lvdash.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(build(), indent=2) + "\n")
    print("wrote", out)


if __name__ == "__main__":
    main()
