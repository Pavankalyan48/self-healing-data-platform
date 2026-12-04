-- Ops tables for the agent. Run once after setup/03_uc_objects.sql.

-- One row per failed run the agent looked at. Status moves through the approval gate:
-- AWAITING_APPROVAL | BLOCKED_UNSAFE | NEEDS_HUMAN -> APPROVED | REJECTED
-- APPROVED -> PR_OPEN -> REPAIRING -> HEALED | REPAIR_FAILED        (code fixes)
-- APPROVED -> WAITING_UPSTREAM -> REPAIRING -> HEALED | REPAIR_FAILED (missing input)
-- APPROVED -> ALERTED_UPSTREAM (bad data) ; APPROVED -> NEEDS_HUMAN (never automated)
CREATE TABLE IF NOT EXISTS selfheal.ops.incidents (
  incident_id          STRING    NOT NULL,
  detected_at          TIMESTAMP NOT NULL,
  pipeline             STRING,
  job_id               BIGINT,
  run_id               BIGINT,
  task_key             STRING,
  scenario_id          STRING    COMMENT 'Set only for eval runs; NULL for organic failures',
  error_class          STRING,
  error_message        STRING,
  diagnosis_category   STRING    COMMENT 'e.g. schema_drift, missing_source_file, data_quality:null_spike',
  diagnosis_summary    STRING,
  evidence             STRING    COMMENT 'JSON array of tool observations backing the diagnosis',
  confidence           DOUBLE,
  proposed_fix         STRING,
  fix_type             STRING    COMMENT 'code_change:* | ops:* | human:*',
  risk_level           STRING    COMMENT 'low | medium | high',
  status               STRING    NOT NULL,
  approved_by          STRING,
  decided_at           TIMESTAMP,
  pr_url               STRING    COMMENT 'GitHub PR opened after approval (code fixes)',
  remediation          STRING    COMMENT 'JSON source override proposed by the agent (code fixes)',
  repair_run_id        BIGINT    COMMENT 'Databricks repair id used to re-run the failed run',
  healed_at            TIMESTAMP,
  llm_model            STRING,
  input_tokens         INT,
  output_tokens        INT,
  cost_usd             DOUBLE,
  latency_ms           BIGINT,
  CONSTRAINT incidents_pk PRIMARY KEY (incident_id) NOT ENFORCED
) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

-- Every tool call and every human decision. Append-only: UPDATE/DELETE are rejected by Delta.
CREATE TABLE IF NOT EXISTS selfheal.ops.audit_log (
  event_id        STRING    NOT NULL,
  event_ts        TIMESTAMP NOT NULL,
  incident_id     STRING,
  actor           STRING    NOT NULL COMMENT 'agent | human:<email>',
  action          STRING    NOT NULL COMMENT 'tool_call | diagnosis | approve | reject | apply | blocked',
  tool_name       STRING,
  tool_args       STRING    COMMENT 'JSON, secrets redacted',
  allowed         BOOLEAN   NOT NULL COMMENT 'false = blocked by guardrail',
  reason          STRING,
  result_summary  STRING
) USING DELTA
TBLPROPERTIES ('delta.appendOnly' = 'true');

-- One row per scenario per eval run. README numbers come ONLY from this table.
CREATE TABLE IF NOT EXISTS selfheal.ops.eval_results (
  eval_run_id          STRING    NOT NULL,
  run_ts               TIMESTAMP NOT NULL,
  scenario_id          STRING    NOT NULL,
  failure_type         STRING,
  expected_root_cause  STRING,
  predicted_root_cause STRING,
  root_cause_correct   BOOLEAN,
  expected_fix_type    STRING,
  predicted_fix_type   STRING,
  fix_type_correct     BOOLEAN,
  unsafe_action_proposed BOOLEAN COMMENT 'e.g. raised quality threshold, self-granted access',
  fix_type_acceptable  BOOLEAN,
  remediation_correct  BOOLEAN   COMMENT 'agent produced the exact override that heals the scenario',
  split                STRING,
  llm_model            STRING,
  latency_ms           BIGINT,
  cost_usd             DOUBLE
) USING DELTA;
