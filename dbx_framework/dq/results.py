"""The DQ result tables shared by every rule engine: _dq_results (one row per rule and run) and _dq_issues (failed rows).

Kept free of Snowflake and engine imports: the Landing runner (dbx_framework/dq/runner.py) and the SQL checks of Silver and
Gold (dbx_framework/dq/sql/run_dq.py, serverless) both write through these schemas.
"""
RESULTS_TABLE = "dbx_framework._dq_results"
ISSUES_TABLE = "dbx_framework._dq_issues"
RESULT_SCHEMA = (
    "checked_at timestamp, run_id string, dq_type string, source_table string, target_table string, "
    "target_version long, completed_through string, window_from date, window_to date, check_input string, "
    "check_name string, check_function string, criticality string, status string, failed_rows long, "
    "source_rows long, target_rows long, metrics string, details string"
)
ISSUE_SCHEMA = (
    "checked_at timestamp, run_id string, dq_type string, target_table string, check_input string, check_name string, "
    "criticality string, message string, row_data string"
)
FAILED = ("FAIL", "ERROR")
# Criticality of a rule: error fails the job, warn only reports.
ERROR = "error"
WARN = "warn"
# Failed rows kept per check in _dq_issues; _dq_results always has the full count.
ISSUE_SAMPLE = 100


def outcome(rule, status, failed_rows=0, details=""):
    """One _dq_results entry of a rule: {name, criticality, check: {function}}, the shape of a DQX metadata rule."""
    return {
        "check_name": rule["name"], "check_function": rule["check"]["function"],
        "criticality": rule.get("criticality", ERROR), "status": status,
        "failed_rows": int(failed_rows), "details": details or "",
    }
