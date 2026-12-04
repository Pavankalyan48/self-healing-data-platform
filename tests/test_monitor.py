from agent.monitor import context_from_run, latest_attempts, run_result, split_error

RUN = {
    "job_id": 248310699578106, "run_id": 5525001, "run_name": "[dev pxk69640] etl_ecommerce",
    "job_parameters": [{"name": "container", "default": "ecommerce-lake"},
                       {"name": "raw_prefix", "default": "raw-data", "value": "scenarios/run_d6b83db9ed"}],
    "tasks": [{"task_key": "etl", "run_id": 5525002}],
}
OUT = {
    "error": "SchemaDriftError: [order_items] abfss://.../olist_order_items_dataset.csv is missing "
             "required columns ['price']. Columns found (7): [...]",
    "error_trace": "Traceback (most recent call last):\n  File ...\nSchemaDriftError: [order_items] ...",
}


def test_context_from_failed_job_run():
    ctx, task_key = context_from_run(RUN, OUT, "selfhealdp1", {"container": "ecommerce-lake"})
    assert ctx.input_base == ("abfss://ecommerce-lake@selfhealdp1.dfs.core.windows.net/"
                              "scenarios/run_d6b83db9ed")
    assert ctx.error_class == "SchemaDriftError" and "missing required columns" in ctx.error_message
    assert (ctx.job_id, ctx.run_id, task_key) == (248310699578106, 5525001, "etl")
    assert ctx.scenario_id is None   # real runs carry no answer key


def test_defaults_used_when_param_not_overridden():
    run = {**RUN, "job_parameters": [{"name": "raw_prefix", "default": "raw-data"}]}
    ctx, _ = context_from_run(run, OUT, "selfhealdp1", {"container": "ecommerce-lake"})
    assert ctx.input_base.endswith("/raw-data")


def test_split_error_variants():
    assert split_error("AnalysisException: [PATH_NOT_FOUND] Path does not exist", "")[0] == "AnalysisException"
    assert split_error("", "x\npyspark.errors.exceptions.connect.AnalysisException: boom")[0] == "AnalysisException"
    assert split_error("weird failure", "")[0] == "UnknownError"


def test_run_result_legacy_and_new_status():
    assert run_result({"state": {"result_state": "FAILED"}}) == "FAILED"
    assert run_result({"status": {"termination_details": {"code": "RUN_EXECUTION_ERROR",
                                                          "type": "CLIENT_ERROR"}}}) == "FAILED"
    assert run_result({"status": {"termination_details": {"code": "SUCCESS"}}}) == "SUCCESS"
    assert run_result({"status": {"termination_details": {"code": "USER_CANCELED"}}}) == "CANCELED"


def test_duplicate_task_entries_collapse_to_latest_attempt():
    tasks = [{"task_key": "etl", "run_id": 1}, {"task_key": "etl", "run_id": 2},
             {"task_key": "diagnose_on_failure", "run_id": 3}]
    out = latest_attempts(tasks)
    assert [t["run_id"] for t in out] == [2, 3]
