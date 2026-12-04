"""Applying APPROVED fixes: the "healing" half of the self-healing loop.

State machine for real (non-eval) incidents, after a named human approves:

  code fix (code_change:*)              APPROVED -> PR_OPEN -> (human merges, CI deploys)
                                                 -> REPAIRING -> HEALED | REPAIR_FAILED
  missing input (ops:rerun_after_...)   APPROVED -> WAITING_UPSTREAM -> (file arrives)
                                                 -> REPAIRING -> HEALED | REPAIR_FAILED
  bad data (ops:quarantine_and_alert)   APPROVED -> ALERTED_UPSTREAM  (rows stay out; owner notified)
  access (human:request_access) / anything unverifiable
                                        APPROVED -> NEEDS_HUMAN       (never automated)

Safety properties:
  * The agent never writes free-form code. A code fix is a small JSON override (column alias or
    delimiter) that is validated against the pipeline contract, then goes through a PR that a
    human merges, then CI tests and deploys it. Only then is the failed run repaired.
  * Repairs re-run the ORIGINAL failed run (Databricks Repair Run), so the result is auditable.
  * Every transition is written to the append-only audit log.
"""
from __future__ import annotations

import base64
import copy
import json
from typing import Callable, Optional

ALLOWED_DELIMITERS = [",", ";", "|", "\t"]
OVERRIDES_PATH = "src/pipeline/source_overrides.json"

# Columns added after v1. Each writer calls ensure_columns() so old tables migrate themselves.
MIGRATIONS = [
    ("incidents", "remediation", "STRING"),
    ("incidents", "repair_run_id", "BIGINT"),
    ("incidents", "healed_at", "TIMESTAMP"),
    ("eval_results", "split", "STRING"),
    ("eval_results", "fix_type_acceptable", "BOOLEAN"),
    ("eval_results", "remediation_correct", "BOOLEAN"),
]


def ensure_columns(spark, ops: str) -> None:
    for table, col, typ in MIGRATIONS:
        if col not in spark.table(f"{ops}.{table}").columns:
            spark.sql(f"ALTER TABLE {ops}.{table} ADD COLUMNS ({col} {typ})")


# ----------------------------------------------------------------------------- validation
class InvalidRemediation(ValueError):
    pass


def validate_remediation(fix_type: str, rem: Optional[dict], contract: dict) -> dict:
    """Return a normalized remediation or raise InvalidRemediation."""
    if fix_type not in ("code_change:column_mapping", "code_change:reader_options"):
        raise InvalidRemediation(f"{fix_type} is not a code fix")
    if not isinstance(rem, dict):
        raise InvalidRemediation("code fix has no machine-applicable remediation")
    files = contract["input_files"]
    key = rem.get("file")
    if key not in files:                       # allow the file name too
        key = next((k for k, v in files.items() if v == key), None)
    if key is None:
        raise InvalidRemediation(f"unknown file {rem.get('file')!r}")
    if fix_type == "code_change:column_mapping":
        aliases = rem.get("column_aliases")
        if not isinstance(aliases, dict) or not aliases:
            raise InvalidRemediation("column_mapping needs column_aliases")
        required = set(contract["required_columns"][key])
        for incoming, expected in aliases.items():
            if expected not in required:
                raise InvalidRemediation(f"{expected!r} is not a required column of {key}")
            if not incoming or incoming == expected:
                raise InvalidRemediation(f"bad alias {incoming!r} -> {expected!r}")
        return {"file": key, "column_aliases": {str(k): str(v) for k, v in aliases.items()}}
    delim = rem.get("delimiter")
    if delim == "\\t":
        delim = "\t"
    if delim not in ALLOWED_DELIMITERS:
        raise InvalidRemediation(f"delimiter {delim!r} not allowed")
    return {"file": key, "delimiter": delim}


def apply_override(overrides_doc: dict, raw_prefix: str, rem: dict) -> dict:
    """Return a NEW overrides document with the remediation merged in for this input prefix."""
    doc = copy.deepcopy(overrides_doc)
    entry = doc.setdefault("overrides", {}).setdefault(raw_prefix.strip("/"), {}).setdefault(rem["file"], {})
    if "column_aliases" in rem:
        entry.setdefault("column_aliases", {}).update(rem["column_aliases"])
    if "delimiter" in rem:
        entry["delimiter"] = rem["delimiter"]
    return doc


def override_is_deployed(deployed_doc: dict, raw_prefix: str, rem: dict) -> bool:
    entry = ((deployed_doc.get("overrides") or {}).get(raw_prefix.strip("/"), {}) or {}).get(rem["file"], {})
    if "delimiter" in rem:
        return entry.get("delimiter") == rem["delimiter"]
    aliases = entry.get("column_aliases") or {}
    return all(aliases.get(k) == v for k, v in rem["column_aliases"].items())


def plan(incident: dict, contract: dict) -> dict:
    """Decide what to do with an APPROVED incident. Pure; no side effects."""
    fix = incident.get("fix_type")
    if incident.get("run_id") is None:
        return {"action": "needs_human", "reason": "no job run to repair (eval incident)"}
    if fix in ("code_change:column_mapping", "code_change:reader_options"):
        try:
            rem = validate_remediation(fix, json.loads(incident.get("remediation") or "null"), contract)
        except (InvalidRemediation, json.JSONDecodeError) as e:
            return {"action": "needs_human", "reason": f"remediation not applicable: {e}"}
        return {"action": "open_pr", "remediation": rem}
    if fix == "ops:rerun_after_upstream_delivery":
        return {"action": "rerun_when_inputs_present"}
    if fix == "ops:quarantine_and_alert_upstream":
        return {"action": "alert_upstream"}
    return {"action": "needs_human", "reason": f"{fix} is never automated"}


def remediation_correct(scenario, rem: Optional[dict], contract: dict) -> Optional[bool]:
    """Eval: did the agent produce the exact override that heals this scenario?
    None for scenarios whose fix is not a code change."""
    if scenario.failure_type == "schema_drift":
        want = {"file": scenario.target,
                "column_aliases": {scenario.params["new_name"]: scenario.params["column"]}}
        fix = "code_change:column_mapping"
    elif scenario.failure_type == "delimiter_change":
        want = {"file": scenario.target, "delimiter": scenario.params["delimiter"]}
        fix = "code_change:reader_options"
    else:
        return None
    try:
        return validate_remediation(fix, rem, contract) == want
    except InvalidRemediation:
        return False


# ----------------------------------------------------------------------------- GitHub
class GitHub:
    """Minimal GitHub REST client. `http(method, url, json=None) -> (status, body_dict)`."""

    def __init__(self, repo: str, token: str, http: Optional[Callable] = None):
        self.repo, self.token = repo, token
        self.api = f"https://api.github.com/repos/{repo}"
        self.http = http or self._requests

    def _requests(self, method, url, json_body=None):
        import requests
        r = requests.request(method, url, json=json_body, timeout=30, headers={
            "Authorization": f"Bearer {self.token}", "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28"})
        return r.status_code, (r.json() if r.content else {})

    def _ok(self, method, path, body=None):
        status, data = self.http(method, f"{self.api}{path}", body)
        if status >= 300:
            raise RuntimeError(f"GitHub {method} {path} -> {status}: {str(data)[:300]}")
        return data

    def read_file(self, path: str, ref: str = "main") -> tuple[str, str]:
        d = self._ok("GET", f"/contents/{path}?ref={ref}")
        return base64.b64decode(d["content"]).decode(), d["sha"]

    def open_fix_pr(self, branch: str, path: str, new_content: str, file_sha: str,
                    title: str, body: str, base: str = "main") -> dict:
        head_sha = self._ok("GET", f"/git/ref/heads/{base}")["object"]["sha"]
        self._ok("POST", "/git/refs", {"ref": f"refs/heads/{branch}", "sha": head_sha})
        self._ok("PUT", f"/contents/{path}", {
            "message": title, "branch": branch, "sha": file_sha,
            "content": base64.b64encode(new_content.encode()).decode()})
        pr = self._ok("POST", "/pulls", {"title": title, "head": branch, "base": base, "body": body})
        return {"number": pr["number"], "url": pr["html_url"]}

    def pr_merged(self, number: int) -> bool:
        return bool(self._ok("GET", f"/pulls/{number}").get("merged"))


def pr_body(incident: dict, rem: dict, raw_prefix: str) -> str:
    ev = json.loads(incident.get("evidence") or "[]")
    lines = [
        "Opened by the self-healing agent **after human approval**.",
        "",
        f"- **Incident:** `{incident['incident_id']}` (job run `{incident.get('run_id')}`)",
        f"- **Root cause:** `{incident.get('diagnosis_category')}`: {incident.get('diagnosis_summary')}",
        f"- **Approved by:** {str(incident.get('approved_by') or '').split('@')[0]} (human approval recorded in the audit log)",
        f"- **Change:** source override for input `{raw_prefix}`, file `{rem['file']}`: "
        f"`{json.dumps({k: v for k, v in rem.items() if k != 'file'})}`",
        "",
        "**Evidence**",
        *[f"- {e}" for e in ev[:8]],
        "",
        "After merge, CI tests and deploys this change, then `apply_fixes` repairs the failed run.",
    ]
    return "\n".join(lines)


def raw_prefix_of(incident_or_ctx_args: dict) -> str:
    return str(incident_or_ctx_args.get("raw_prefix", "raw-data")).strip("/")


# ----------------------------------------------------------------------------- the healer
TERMINAL = {"HEALED", "REPAIR_FAILED", "ALERTED_UPSTREAM", "NEEDS_HUMAN", "REJECTED", "BLOCKED_UNSAFE"}


class Healer:
    """Moves APPROVED / PR_OPEN / WAITING_UPSTREAM incidents forward. All IO is injected:

    run_params(run_id) -> {"container":..., "raw_prefix":...}
    inputs_present(container, raw_prefix) -> (bool, [missing file names])
    repair(run_id, task_key, job_parameters) -> (repair_id, ok: bool, message)
        must re-run with the ORIGINAL run's inputs and report ok=False if it could not
    update(incident_id, **fields)          audit(incident_id, action, **fields)
    github: GitHub | None                  deployed_overrides: dict (what CI deployed)
    """

    def __init__(self, contract, run_params, inputs_present, repair, update, audit, now,
                 github=None, deployed_overrides=None):
        self.contract, self.run_params, self.inputs_present = contract, run_params, inputs_present
        self.repair_fn, self.update, self.audit, self.now = repair, update, audit, now
        self.github, self.deployed = github, deployed_overrides or {}

    def process(self, inc: dict) -> str:
        """Returns the incident's status after this pass."""
        params = self.run_params(inc["run_id"]) if inc.get("run_id") is not None else {}
        container = params.get("container", "ecommerce-lake")
        prefix = raw_prefix_of(params)
        status = inc["status"]
        self._params = params
        if status == "APPROVED":
            return self._approved(inc, container, prefix)
        if status == "PR_OPEN":
            return self._pr_open(inc, prefix)
        if status == "WAITING_UPSTREAM":
            return self._try_rerun(inc, container, prefix)
        if status == "REPAIRING":
            # apply_fixes runs one at a time and waits for its repairs, so a REPAIRING incident
            # seen at the start of a pass was left by a crashed pass: re-check and resume.
            if inc.get("fix_type", "").startswith("code_change"):
                return self._pr_open(inc, prefix)
            return self._try_rerun(inc, container, prefix)
        return status

    # -- states
    def _approved(self, inc, container, prefix):
        p = plan(inc, self.contract)
        iid = inc["incident_id"]
        if p["action"] == "open_pr":
            rem = p["remediation"]
            if self.github is None:
                self.audit(iid, "blocked", allowed=False, reason="no GitHub token configured",
                           result_summary="code fix approved but PR cannot be opened")
                return "APPROVED"
            content, sha = self.github.read_file(OVERRIDES_PATH)
            doc = json.loads(content)
            new_doc = apply_override(doc, prefix, rem)
            if new_doc == doc:                      # fix already on main
                self.update(iid, status="PR_OPEN", remediation=json.dumps(rem), pr_url=None)
                self.audit(iid, "open_pr", result_summary="override already on main; no PR needed")
                return self._pr_open({**inc, "status": "PR_OPEN", "remediation": json.dumps(rem),
                                      "pr_url": None}, prefix)
            title = f"agent: {inc.get('diagnosis_category')} fix for {rem['file']} ({iid[:8]})"
            pr = self.github.open_fix_pr(f"agent/fix-{iid[:8]}", OVERRIDES_PATH,
                                         json.dumps(new_doc, indent=2) + "\n", sha, title,
                                         pr_body(inc, rem, prefix))
            self.update(iid, status="PR_OPEN", remediation=json.dumps(rem), pr_url=pr["url"])
            self.audit(iid, "open_pr", result_summary=f"PR #{pr['number']} {pr['url']}")
            return "PR_OPEN"
        if p["action"] == "rerun_when_inputs_present":
            return self._try_rerun(inc, container, prefix)
        if p["action"] == "alert_upstream":
            self.update(iid, status="ALERTED_UPSTREAM")
            self.audit(iid, "alert_upstream", result_summary=(
                f"owner of {container}/{prefix} notified: {inc.get('diagnosis_summary')}")[:300])
            return "ALERTED_UPSTREAM"
        self.update(iid, status="NEEDS_HUMAN")
        self.audit(iid, "needs_human", reason=p.get("reason"))
        return "NEEDS_HUMAN"

    def _pr_open(self, inc, prefix):
        rem = json.loads(inc["remediation"])
        url = inc.get("pr_url")
        if url and not self.github:
            return "PR_OPEN"
        if url and not self.github.pr_merged(int(url.rstrip("/").rsplit("/", 1)[1])):
            return "PR_OPEN"                                    # waiting for a human to merge
        if not override_is_deployed(self.deployed, prefix, rem):
            return "PR_OPEN"                                    # merged; waiting for CI deploy
        return self._repair(inc)

    def _try_rerun(self, inc, container, prefix):
        ok, missing = self.inputs_present(container, prefix)
        if not ok:
            if inc["status"] != "WAITING_UPSTREAM":
                self.update(inc["incident_id"], status="WAITING_UPSTREAM")
                self.audit(inc["incident_id"], "waiting_upstream",
                           result_summary=f"waiting for {missing} in {container}/{prefix}")
            return "WAITING_UPSTREAM"
        return self._repair(inc)

    def _repair(self, inc):
        iid = inc["incident_id"]
        self.update(iid, status="REPAIRING")
        self.audit(iid, "repair_started", result_summary=f"repairing run {inc['run_id']}")
        try:
            repair_id, ok, msg = self.repair_fn(inc["run_id"], inc.get("task_key") or "etl",
                                                dict(self._params))
        except Exception as e:                      # never leave an incident stuck in REPAIRING
            repair_id, ok, msg = None, False, f"repair call failed: {type(e).__name__}: {str(e)[:200]}"
        status = "HEALED" if ok else "REPAIR_FAILED"
        self.update(iid, status=status, repair_run_id=repair_id,
                    healed_at=self.now() if ok else None)
        self.audit(iid, "repair", allowed=True, result_summary=f"{status}: {msg}"[:300])
        return status
