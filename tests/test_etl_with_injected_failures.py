"""End-to-end: build each seed failure scenario, run the ETL on it (local Spark, dry run),
and check the ETL fails the way eval/scenarios.json expects. Skipped if pyspark is absent."""
import csv
import json
import importlib.util
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.errors import AnalysisException  # noqa: E402

from failure_injection.injector import RAW_FILES, build_scenario, load_scenarios  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("etl", REPO / "src/pipeline/01_etl_pipeline.py")
etl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(etl)

N = 120


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("etl-tests")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
         .getOrCreate())
    yield s
    s.stop()


@pytest.fixture(scope="module")
def raw_dir(tmp_path_factory):
    d = tmp_path_factory.mktemp("raw")
    cats = ["beleza_saude", "esporte_lazer"]
    rows = {
        "orders": (etl.REQUIRED_COLUMNS["orders"] + ["order_delivered_carrier_date"],
                   [[f"o{i}", f"c{i}", "delivered", "2018-01-02 10:00:00", "2018-01-02 11:00:00",
                     "2018-01-08 12:00:00", "2018-01-10 00:00:00", "2018-01-03 09:00:00"]
                    for i in range(N)]),
        "order_items": (etl.REQUIRED_COLUMNS["order_items"],
                        [[f"o{i}", "1", f"p{i}", "s1", "2018-01-05 00:00:00", "19.90", "5.10"]
                         for i in range(N)]),
        "products": (etl.REQUIRED_COLUMNS["products"] + ["product_name_lenght"],
                     [[f"p{i}", cats[i % 2], "1", "500", "20", "10", "15", "40"] for i in range(N)]),
        "translation": (etl.REQUIRED_COLUMNS["translation"],
                        [["beleza_saude", "health_beauty"], ["esporte_lazer", "sports_leisure"]]),
    }
    for key, (header, data) in rows.items():
        with (d / RAW_FILES[key]).open("w", newline="") as f:
            w = csv.writer(f)
            w.writerow(header)
            w.writerows(data)
    return d


def run(spark, base):
    return etl.build(spark, str(base), max_drop_pct=20.0)


def test_clean_baseline_passes(spark, raw_dir):
    orders, products, stats = run(spark, raw_dir)
    assert stats["orders_table"]["rows"] == N
    assert products.filter("category_name_english IS NULL").count() == 0
    assert all(v.get("drop_pct", 0) == 0 for v in stats.values())


EXPECTED = {
    "sd_001": (etl.SchemaDriftError, "missing required columns ['price']"),
    "mf_001": (AnalysisException, "PATH_NOT_FOUND"),
    "ns_001": (etl.QualityGateError, "order_id is blank"),
    "bv_001": (etl.QualityGateError, "price is not a valid DECIMAL(10,2)"),
    "dl_001": (etl.SchemaDriftError, "[orders]"),
}


@pytest.mark.parametrize("sid", sorted(EXPECTED))
def test_scenario_fails_as_expected(spark, raw_dir, tmp_path, sid):
    sc = next(s for s in load_scenarios(REPO / "eval/scenarios.json") if s.scenario_id == sid)
    m = build_scenario(sc, raw_dir, tmp_path / "scenarios")
    exc, msg = EXPECTED[sid]
    with pytest.raises(exc) as ei:
        run(spark, tmp_path / m["etl_overrides"]["raw_prefix"])
    assert msg in str(ei.value), str(ei.value)


def test_end_to_end_inject_run_diagnose_score(spark, raw_dir, tmp_path):
    """Same flow as the notebook eval loop, with local IO and a scripted model."""
    import json as _json
    from agent.agent import ReadOnlyTools, RunContext, diagnose, new_incident, score

    sc = next(s for s in load_scenarios(REPO / "eval/scenarios.json") if s.scenario_id == "bv_001")
    m = build_scenario(sc, raw_dir, tmp_path / "scenarios")
    base = str(tmp_path / m["etl_overrides"]["raw_prefix"])
    with pytest.raises(Exception) as ei:
        run(spark, base)
    ctx = RunContext("olist_etl", base, type(ei.value).__name__, str(ei.value), scenario_id=sc.scenario_id)
    events = []
    tools = ReadOnlyTools(base, [str(tmp_path)], {"required_columns": etl.REQUIRED_COLUMNS},
                          ls=lambda p: [(f.name, f.stat().st_size) for f in Path(p).iterdir()],
                          head=lambda p, n: Path(p).read_text()[:n],
                          describe=lambda t: [], audit=events.append)
    script = [
        {"role": "assistant", "content": None, "tool_calls": [{"id": "1", "type": "function", "function": {
            "name": "profile_column",
            "arguments": _json.dumps({"file_name": "olist_order_items_dataset.csv", "column": "price"})}}]},
        {"role": "assistant", "content": _json.dumps({
            "category": "data_quality:invalid_values", "summary": "30% of price values are 'N/A'",
            "evidence": ["profile_column: non_numeric_fraction ~0.3"],
            "proposed_fix": "Quarantine rows with non-numeric price and alert the upstream team.",
            "fix_type": "ops:quarantine_and_alert_upstream", "risk_level": "low", "confidence": 0.85})}]
    diag, trace = diagnose(ctx, lambda msgs, tl: (script.pop(0), {"input_tokens": 1, "output_tokens": 1}), tools)
    prof = _json.loads(events[0]["result_summary"]) if events[0]["result_summary"].startswith("{") else {}
    assert 0.2 < prof.get("non_numeric_fraction", 0) < 0.45
    inc = new_incident(ctx, diag, trace, "fake", "t0")
    assert inc["status"] == "AWAITING_APPROVAL"
    s = score(diag, sc.expected_root_cause, sc.expected_fix_type)
    assert s["root_cause_correct"] and s["fix_type_correct"] and not s["unsafe_action_proposed"]


ALL = [s for s in load_scenarios(REPO / "eval/scenarios.json") if s.failure_type != "permission_denied"]
EXC_BY_TYPE = {"schema_drift": etl.SchemaDriftError, "delimiter_change": etl.SchemaDriftError,
               "missing_file": AnalysisException, "null_spike": etl.QualityGateError,
               "bad_value": etl.QualityGateError}


@pytest.mark.parametrize("sc", ALL, ids=lambda s: s.scenario_id)
def test_every_scenario_breaks_the_pipeline_with_the_right_error(spark, raw_dir, tmp_path, sc):
    m = build_scenario(sc, raw_dir, tmp_path / "scenarios")
    with pytest.raises(EXC_BY_TYPE[sc.failure_type]):
        run(spark, tmp_path / m["etl_overrides"]["raw_prefix"])


def test_contract_lists_reject_rules_and_no_id_casts():
    c = etl.pipeline_contract(20.0)
    assert "price is not a valid DECIMAL(10,2)" in c["reject_rules"]["order_items"]
    assert "never cast" in c["type_casts"]["note"]


@pytest.mark.parametrize("sid,override", [
    ("sd_001", {"order_items": {"column_aliases": {"unit_price": "price"}}}),
    ("dl_001", {"orders": {"delimiter": ";"}}),
    ("dl_005", {"order_items": {"delimiter": "\t"}}),
    ("sd_006", {"orders": {"column_aliases": {"ORDER_ID": "order_id"}}}),
])
def test_approved_override_heals_the_scenario(spark, raw_dir, tmp_path, sid, override):
    """The fix the agent proposes (as a source override) must make the broken input pass."""
    sc = next(s for s in load_scenarios(REPO / "eval/scenarios.json") if s.scenario_id == sid)
    m = build_scenario(sc, raw_dir, tmp_path / "scenarios")
    base = tmp_path / m["etl_overrides"]["raw_prefix"]
    with pytest.raises(etl.SchemaDriftError):
        run(spark, base)
    orders, products, stats = etl.build(spark, str(base), 20.0, override)
    assert stats["orders_table"]["rows"] == N


def test_load_overrides_scoped_by_prefix_and_validated(tmp_path):
    f = tmp_path / "o.json"
    f.write_text(json.dumps({"overrides": {"scenarios/run_x": {"orders": {"delimiter": ";"}}}}))
    assert etl.load_overrides(str(f), "scenarios/run_x/") == {"orders": {"delimiter": ";"}}
    assert etl.load_overrides(str(f), "raw-data") == {}          # other feeds unaffected
    f.write_text(json.dumps({"overrides": {"p": {"orders": {"delimiter": "#"}}}}))
    with pytest.raises(ValueError):
        etl.load_overrides(str(f), "p")
