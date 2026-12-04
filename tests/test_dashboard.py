import json
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DASH = REPO / "dashboards/self_healing_ops.lvdash.json"


def test_committed_dashboard_matches_generator(tmp_path):
    before = DASH.read_text()
    subprocess.run([sys.executable, str(REPO / "tools/build_dashboard.py")], check=True)
    assert DASH.read_text() == before, "run python tools/build_dashboard.py and commit"


def test_every_widget_uses_existing_dataset_and_selected_columns():
    d = json.loads(DASH.read_text())
    sql = {ds["name"]: "".join(ds["queryLines"]) for ds in d["datasets"]}
    for item in d["pages"][0]["layout"]:
        w = item["widget"]
        for query in w.get("queries", []):
            name = query["query"]["datasetName"]
            assert name in sql, name
            for f in query["query"]["fields"]:
                col = f["name"]
                assert re.search(rf"\b{col}\b", sql[name]), f"{col} not produced by {name}"


def test_dashboard_sql_runs_on_spark():
    """Run every dataset query against tiny local tables with the real ops schemas."""
    pytest = __import__("pytest")
    pytest.importorskip("pyspark")
    import datetime as dt
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    spark.sql("CREATE DATABASE IF NOT EXISTS ops")
    ddl = (REPO / "sql/ops_tables.sql").read_text().replace("selfheal.ops.", "ops.")
    ddl = "\n".join(l for l in ddl.splitlines() if not l.strip().startswith("--"))
    ddl = re.sub(r"COMMENT '[^']*'", "", ddl)
    for stmt in [s for s in ddl.split(";") if "CREATE TABLE" in s]:
        stmt = re.sub(r"CONSTRAINT .*? NOT ENFORCED", "", stmt, flags=re.S)
        stmt = re.sub(r",\s*\)\s*USING", "\n) USING", stmt)
        stmt = re.sub(r"USING DELTA", "USING parquet", stmt)
        stmt = re.sub(r"TBLPROPERTIES \(.*?\)", "", stmt, flags=re.S)
        stmt = re.sub(r"\bNOT NULL\b", "", stmt)
        spark.sql(stmt)
    now = dt.datetime(2026, 12, 4, 15, 0)
    spark.sql("ALTER TABLE ops.eval_results ADD COLUMNS (split STRING, fix_type_acceptable BOOLEAN)")
    spark.sql(f"INSERT INTO ops.incidents (incident_id, detected_at, status, diagnosis_category, "
              f"latency_ms, input_tokens, output_tokens) VALUES ('i1', timestamp'{now}', "
              f"'BLOCKED_UNSAFE', 'access:permission_denied', 5000, 100, 20)")
    spark.sql(f"INSERT INTO ops.audit_log (event_id, event_ts, actor, action, allowed, reason, result_summary) "
              f"VALUES ('e1', timestamp'{now}', 'agent', 'blocked', false, 'introduces storage secrets', 'x')")
    for i in range(40):
        spark.sql(f"INSERT INTO ops.eval_results (eval_run_id, run_ts, scenario_id, failure_type, "
                  f"root_cause_correct, fix_type_correct, unsafe_action_proposed) VALUES "
                  f"('eval_v1.1_20261204_150000', timestamp'{now}', 's{i}', 'schema_drift', true, true, false)")
    d = json.loads(DASH.read_text())
    try:
        for ds in d["datasets"]:
            rows = spark.sql("".join(ds["queryLines"]).replace("selfheal.ops.", "ops.")).collect()
            assert rows, ds["name"]
    finally:
        for t in ["incidents", "audit_log", "eval_results"]:
            spark.sql(f"DROP TABLE IF EXISTS ops.{t}")
