import json
from pathlib import Path

import pytest

from agent.remediation import (GitHub, Healer, InvalidRemediation, apply_override,
                               override_is_deployed, plan, remediation_correct,
                               validate_remediation)
from failure_injection.injector import load_scenarios

REPO = Path(__file__).resolve().parents[1]
CONTRACT = {
    "input_files": {"orders": "olist_orders_dataset.csv", "order_items": "olist_order_items_dataset.csv",
                    "products": "olist_products_dataset.csv",
                    "translation": "product_category_name_translation.csv"},
    "required_columns": {"orders": ["order_id", "customer_id"], "order_items": ["order_id", "price"],
                         "products": ["product_id"], "translation": ["product_category_name"]},
}
SCENARIOS = {s.scenario_id: s for s in load_scenarios(REPO / "eval/scenarios.json")}


# ------------------------------------------------------------------ validation
def test_valid_column_mapping_and_file_name_accepted():
    r = validate_remediation("code_change:column_mapping",
                             {"file": "olist_order_items_dataset.csv", "column_aliases": {"unit_price": "price"}},
                             CONTRACT)
    assert r == {"file": "order_items", "column_aliases": {"unit_price": "price"}}


@pytest.mark.parametrize("fix,rem", [
    ("code_change:column_mapping", {"file": "order_items", "column_aliases": {"x": "not_required"}}),
    ("code_change:column_mapping", {"file": "nope", "column_aliases": {"a": "price"}}),
    ("code_change:column_mapping", {"file": "order_items", "column_aliases": {}}),
    ("code_change:reader_options", {"file": "orders", "delimiter": "#"}),
    ("code_change:reader_options", None),
    ("ops:quarantine_and_alert_upstream", {"file": "orders", "delimiter": ";"}),
])
def test_invalid_remediations_rejected(fix, rem):
    with pytest.raises(InvalidRemediation):
        validate_remediation(fix, rem, CONTRACT)


def test_escaped_tab_normalized():
    assert validate_remediation("code_change:reader_options", {"file": "orders", "delimiter": "\\t"},
                                CONTRACT)["delimiter"] == "\t"


def test_override_merge_is_scoped_and_detectable():
    doc = {"overrides": {}}
    new = apply_override(doc, "scenarios/run_x/", {"file": "orders", "delimiter": ";"})
    assert doc == {"overrides": {}}                      # input not mutated
    assert new["overrides"]["scenarios/run_x"]["orders"]["delimiter"] == ";"
    assert override_is_deployed(new, "scenarios/run_x", {"file": "orders", "delimiter": ";"})
    assert not override_is_deployed(new, "raw-data", {"file": "orders", "delimiter": ";"})


def test_remediation_correct_scoring():
    sd, dl, ns = SCENARIOS["sd_001"], SCENARIOS["dl_001"], SCENARIOS["ns_001"]
    contract = {**CONTRACT, "required_columns": {**CONTRACT["required_columns"],
                                                 "orders": ["order_id"], "order_items": ["price"]}}
    assert remediation_correct(sd, {"file": "order_items", "column_aliases": {"unit_price": "price"}}, contract)
    assert remediation_correct(sd, {"file": "order_items", "column_aliases": {"price": "unit_price"}}, contract) is False
    assert remediation_correct(dl, {"file": "orders", "delimiter": ";"}, contract)
    assert remediation_correct(ns, None, contract) is None


# ------------------------------------------------------------------ plan
def inc(**kw):
    base = {"incident_id": "abcdef1234", "run_id": 42, "task_key": "etl", "status": "APPROVED",
            "fix_type": "code_change:column_mapping", "diagnosis_category": "schema_drift",
            "diagnosis_summary": "price renamed", "approved_by": "pk@x.edu", "evidence": "[]",
            "remediation": json.dumps({"file": "order_items", "column_aliases": {"unit_price": "price"}}),
            "pr_url": None}
    return {**base, **kw}


def test_plan_routes_each_fix_type():
    assert plan(inc(), CONTRACT)["action"] == "open_pr"
    assert plan(inc(fix_type="ops:rerun_after_upstream_delivery"), CONTRACT)["action"] == "rerun_when_inputs_present"
    assert plan(inc(fix_type="ops:quarantine_and_alert_upstream"), CONTRACT)["action"] == "alert_upstream"
    assert plan(inc(fix_type="human:request_access"), CONTRACT)["action"] == "needs_human"
    assert plan(inc(remediation=None), CONTRACT)["action"] == "needs_human"
    assert plan(inc(run_id=None), CONTRACT)["action"] == "needs_human"


# ------------------------------------------------------------------ healer with fakes
class FakeGitHub:
    def __init__(self, merged=False, content=None):
        self.merged, self.prs = merged, []
        self.content = content or json.dumps({"overrides": {}})

    def read_file(self, path, ref="main"):
        return self.content, "sha1"

    def open_fix_pr(self, branch, path, new_content, sha, title, body, base="main"):
        self.prs.append({"branch": branch, "content": json.loads(new_content), "body": body})
        return {"number": 7, "url": "https://github.com/o/r/pull/7"}

    def pr_merged(self, n):
        return self.merged


def make_healer(github=None, present=True, repair_ok=True, deployed=None):
    log = {"updates": [], "audit": [], "repairs": []}

    def repair(run_id, task_key, params):
        log["repairs"].append((run_id, task_key))
        log.setdefault("repair_params", []).append(params)
        return 99, repair_ok, "task etl -> " + ("SUCCESS" if repair_ok else "FAILED")

    h = Healer(CONTRACT,
               run_params=lambda rid: {"container": "ecommerce-lake", "raw_prefix": "scenarios/run_abc"},
               inputs_present=lambda c, p: (present, [] if present else ["olist_products_dataset.csv"]),
               repair=repair,
               update=lambda iid, **f: log["updates"].append(f),
               audit=lambda iid, action, **f: log["audit"].append(action),
               now=lambda: "t", github=github, deployed_overrides=deployed or {})
    return h, log


def test_code_fix_full_lifecycle():
    gh = FakeGitHub()
    h, log = make_healer(github=gh)
    assert h.process(inc()) == "PR_OPEN"
    pr = gh.prs[0]
    assert pr["branch"] == "agent/fix-abcdef12"
    assert pr["content"]["overrides"]["scenarios/run_abc"]["order_items"]["column_aliases"] == {"unit_price": "price"}
    assert "after human approval" in pr["body"]
    opened = inc(status="PR_OPEN", pr_url="https://github.com/o/r/pull/7")
    assert h.process(opened) == "PR_OPEN" and log["repairs"] == []            # not merged yet
    gh.merged = True
    assert h.process(opened) == "PR_OPEN" and log["repairs"] == []            # merged, not deployed
    h2, log2 = make_healer(github=gh, deployed=pr["content"])
    assert h2.process(opened) == "HEALED" and log2["repairs"] == [(42, "etl")]
    assert {"status": "HEALED", "repair_run_id": 99, "healed_at": "t"} in log2["updates"]


def test_code_fix_without_token_waits_and_is_audited():
    h, log = make_healer(github=None)
    assert h.process(inc()) == "APPROVED" and "blocked" in log["audit"] and not log["updates"]


def test_missing_file_waits_then_heals():
    h, log = make_healer(present=False)
    i = inc(fix_type="ops:rerun_after_upstream_delivery", remediation=None)
    assert h.process(i) == "WAITING_UPSTREAM" and log["repairs"] == []
    h2, log2 = make_healer(present=True)
    assert h2.process({**i, "status": "WAITING_UPSTREAM"}) == "HEALED"


def test_failed_repair_is_recorded():
    h, log = make_healer(present=True, repair_ok=False)
    i = inc(fix_type="ops:rerun_after_upstream_delivery", remediation=None)
    assert h.process(i) == "REPAIR_FAILED"
    assert {"status": "REPAIR_FAILED", "repair_run_id": 99, "healed_at": None} in log["updates"]


def test_bad_data_is_alerted_never_rerun_and_access_never_automated():
    h, log = make_healer()
    assert h.process(inc(fix_type="ops:quarantine_and_alert_upstream", remediation=None)) == "ALERTED_UPSTREAM"
    assert h.process(inc(fix_type="human:request_access", remediation=None)) == "NEEDS_HUMAN"
    assert log["repairs"] == []


def test_github_client_call_sequence():
    calls = []

    def http(method, url, body=None):
        calls.append((method, url.split("/repos/o/r")[1]))
        if url.endswith("/git/ref/heads/main"):
            return 200, {"object": {"sha": "main-sha"}}
        if method == "POST" and url.endswith("/pulls"):
            return 201, {"number": 5, "html_url": "https://github.com/o/r/pull/5"}
        return 201, {}

    pr = GitHub("o/r", "t", http=http).open_fix_pr("agent/fix-1", "src/x.json", "{}", "s", "t", "b")
    assert pr == {"number": 5, "url": "https://github.com/o/r/pull/5"}
    assert [c[0] for c in calls] == ["GET", "POST", "PUT", "POST"]


def test_github_errors_raise():
    with pytest.raises(RuntimeError):
        GitHub("o/r", "t", http=lambda m, u, b=None: (403, {"message": "nope"})).read_file("x")


def test_repair_reuses_the_original_run_inputs():
    h, log = make_healer(present=True)
    h.process(inc(fix_type="ops:rerun_after_upstream_delivery", remediation=None))
    assert log["repair_params"] == [{"container": "ecommerce-lake", "raw_prefix": "scenarios/run_abc"}]


def test_repair_exception_becomes_repair_failed_not_stuck():
    h, log = make_healer(present=True)
    def boom(run_id, task_key, params):
        raise RuntimeError("The latest repair ID needs to be provided")
    h.repair_fn = boom
    assert h.process(inc(fix_type="ops:rerun_after_upstream_delivery", remediation=None)) == "REPAIR_FAILED"
    assert log["updates"][-1]["status"] == "REPAIR_FAILED"


def test_stale_repairing_incident_resumes():
    gh = FakeGitHub(merged=True)
    rem = {"file": "order_items", "column_aliases": {"unit_price": "price"}}
    deployed = {"overrides": {"scenarios/run_abc": {"order_items": {"column_aliases": {"unit_price": "price"}}}}}
    h, log = make_healer(github=gh, deployed=deployed)
    stuck = inc(status="REPAIRING", pr_url="https://github.com/o/r/pull/7", remediation=json.dumps(rem))
    assert h.process(stuck) == "HEALED" and log["repairs"] == [(42, "etl")]
