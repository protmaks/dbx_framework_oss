"""DQX DQ without the DQX engine: rule plan, summary of DQX results, runner and jobs (dbx_framework/dq/dqx)."""
import json
import re
import subprocess
import sys
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")

from dbx_framework.dq import inputs
from dbx_framework.dq.dqx import rules
from dbx_framework.dq.dqx import run_dq
from tests.conftest import ROOT
from tests.unit.test_bronze_dq import (
    BRONZE_DQ_CONFIGS, CONFIG, dq_args, run_without_boundary, shipped_dq_config,
)


def all_rules(config):
    return [rule for found in rules.checks(config).values() for rule in found]


def test_rule_plan_covers_every_input_with_named_rules():
    plan = rules.checks(CONFIG)
    # diff is optional: only with dq_diff_days.
    assert set(plan) == set(inputs.INPUT_ORDER) - {"diff"}
    names = [r["name"] for r in all_rules(CONFIG)]
    assert len(names) == len(set(names))
    assert {"null_key_part_id", "duplicate_rows", "overlapping_rows", "schema_drift", "row_counts", "sample_rows",
            "deleted_versions", "source_duplicate_versions"} <= set(names)


def test_config_rules_are_added_to_bronze_input():
    extra = {"name": "positive_v", "criticality": "warn",
             "check": {"function": "is_not_less_than", "arguments": {"column": "v", "limit": 0}}}
    assert rules.checks({**CONFIG, "dq_checks": [extra]})["bronze"][-1] == extra


@pytest.mark.parametrize("override, message", [
    ({"dq_checks": [{"check": {"function": "is_not_null", "arguments": {"column": "v"}}}]}, "needs a name"),
    ({"dq_checks": [{"name": "schema_drift", "check": {"function": "is_not_null", "arguments": {"column": "v"}}}]},
     "Duplicate"),
])
def test_validate_rejects_bad_dq_checks(override, message):
    with pytest.raises(ValueError, match=message):
        rules.validate({**CONFIG, **override})


@pytest.mark.parametrize("path", BRONZE_DQ_CONFIGS, ids=lambda p: p.parent.name)
def test_shipped_bronze_configs_have_a_valid_dqx_plan(path):
    config = shipped_dq_config(path)
    rules.validate(config)
    assert all(r["check"]["function"] for r in all_rules(config))


RESULT_ITEM = "array<struct<name:string,message:string,skipped:boolean>>"


def checked_df(spark, rows):
    return spark.createDataFrame(rows, f"id string, dq_errors {RESULT_ITEM}, dq_warnings {RESULT_ITEM}")


def test_summary_statuses_follow_criticality_and_skips(spark):
    plan = [
        {"name": "e", "criticality": "error", "check": {"function": "is_not_null"}},
        {"name": "w", "criticality": "warn", "check": {"function": "is_unique"}},
        {"name": "s", "criticality": "error", "check": {"function": "has_valid_schema"}},
        {"name": "ok", "check": {"function": "is_not_null"}},
    ]
    checked = checked_df(spark, [
        ("1", [("e", "id is null", False), ("s", "column missing", True)], [("w", "dup", False)]),
        ("2", [("e", "id is null", False)], None),
        ("3", None, None),
    ])
    found = {o["check_name"]: (o["status"], o["failed_rows"])
             for o in run_dq.summarize(run_dq.issues(checked, ["id"]), plan)}
    assert found == {"e": ("FAIL", 2), "w": ("WARN", 1), "s": ("ERROR", 0), "ok": ("PASS", 0)}


def test_issue_sample_keeps_row_json_and_limits_rows_per_rule(spark):
    checked = checked_df(spark, [(str(i), [("e", "bad", False)], None) for i in range(5)])
    sample = run_dq.issue_sample(run_dq.issues(checked, ["id"]), limit=3).collect()
    assert sorted(json.loads(r["row_data"])["id"] for r in sample) == ["0", "1", "2"]
    assert {(r["check_name"], r["criticality"], r["message"]) for r in sample} == {("e", "error", "bad")}


def test_failing_input_becomes_error_outcomes_not_crash(spark):
    engine = MagicMock()
    engine.apply_checks_by_metadata.side_effect = RuntimeError("boom")
    plan = rules.checks(CONFIG)["source"]
    outcomes, sample = run_dq.run_input(engine, spark.createDataFrame([("a",)], "id string"), plan, {})
    assert {o["status"] for o in outcomes} == {"ERROR"} and len(outcomes) == len(plan)
    assert "boom" in outcomes[0]["details"] and sample == []


def test_dqx_run_writes_its_dq_type(monkeypatch, tmp_path):
    engine = MagicMock()
    engine.validate_checks.return_value.has_errors = False
    failed, session, _ = run_without_boundary(
        monkeypatch, tmp_path, lambda args, spark: run_dq.run(args, spark=spark, engine=engine))

    assert failed == {"bronze_load_boundary": "ERROR"}
    engine.apply_checks_by_metadata.assert_not_called()
    rows, _ = session.createDataFrame.call_args.args
    assert rows[0][2] == run_dq.DQX


def test_dqx_loads_without_the_snowflake_loader_and_connection():
    code = ("import sys, dbx_framework.dq.dqx.run_dq\n"
            "print([m for m in sys.modules if m.startswith('cryptography') or m in (\n"
            "    'dbx_framework.loads.snowflake_to_table_history', 'dbx_framework.loads.snowflake_to_volume',\n"
            "    'dbx_framework.connections.snowflake_connection')])")
    done = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


def test_runner_rejects_rules_dqx_cannot_run(tmp_path):
    args = run_dq.parse_args(dq_args(tmp_path))
    engine = MagicMock()
    engine.validate_checks.return_value.has_errors = True
    with pytest.raises(ValueError, match="Invalid DQX rules"):
        run_dq.run(args, spark=MagicMock(), engine=engine)


def test_dq_jobs_run_dqx_on_the_snowflake_cluster_with_the_bronze_config():
    yaml = pytest.importorskip("yaml")
    files = sorted((ROOT / "orchestration" / "dq").rglob("*__dq_bronze.job.yml"))
    # No such job is fine too: DQX compares with Snowflake only. test_onboarding_checks.py runs this rule on a made job.
    assert {p.parent.parent for p in files} <= {ROOT / "orchestration" / "dq" / "bronze"}, "orchestration/dq/bronze/<source>/"
    assert not list((ROOT / "orchestration" / "dq").rglob("*__dq_lnd.job.yml")), "Landing has no DQ job: Bronze is checked"
    for path in files:
        # A disabled job file is all comments.
        jobs = (yaml.safe_load(path.read_text(encoding="utf-8")) or {}).get("resources", {}).get("jobs", {})
        for key, job in jobs.items():
            source = path.parent.name
            entity = path.name[len(f"{source}__"): -len("__dq_bronze.job.yml")]
            assert path.name == f"{key}.job.yml" and key == f"{source}__{entity}__dq_bronze"
            assert job["name"] == f"{source}__{entity} - [dq_bronze]"
            assert job["tags"]["layers"] == "bronze" and job["tags"]["dq_engine"] == "dqx"
            (task,) = job["tasks"]
            assert task["task_key"] == "run_dq"
            # TEMP: the DQ jobs share the running all-purpose cluster of dev. uat and prd have no such cluster: before
            # a deploy there go back to job_cluster_key "dq" with ${var.single_d16_snowflake_run_15_4_LTS}.
            assert task["existing_cluster_id"] == "${var.dq_cluster_id}" and "job_clusters" not in job
            assert task["libraries"] == "${var.dqx_libraries}"
            assert task["spark_python_task"]["python_file"] == "../../../../dbx_framework/dq/dqx/run_dq.py"
            params = task["spark_python_task"]["parameters"]

            def param(name):
                return params[params.index(name) + 1].replace("${workspace.file_path}/", "")

            assert param("--config") == f"catalog/01_landing/lnd_{source}/{entity}/{entity}.json"
            assert param("--bronze-config") == f"catalog/02_bronze/bronze_{source}/{entity}/{entity}.json"
            assert param("--dq-config") == f"dq/bronze_{source}/{entity}/dqx.json"
            assert all((ROOT / param(n)).exists() for n in ("--config", "--bronze-config", "--dq-config"))


def test_dqx_library_is_pinned():
    yaml = pytest.importorskip("yaml")
    path = ROOT / "orchestration" / "_job_clusters" / "dqx_libraries.yml"
    variables = yaml.safe_load(path.read_text(encoding="utf-8"))["variables"]
    (library,) = variables["dqx_libraries"]["default"]
    assert re.fullmatch(r"databricks-labs-dqx==\d+\.\d+\.\d+", library["pypi"]["package"])


def test_bronze_rules_key_on_business_keys_and_start():
    plan = rules.checks(CONFIG)
    duplicates = next(r for r in plan["bronze"] if r["name"] == "duplicate_rows")
    assert duplicates["check"]["arguments"] == {"columns": ["id", "part", "__START_AT"], "nulls_distinct": False}
    assert plan["sample"][0]["check"]["arguments"]["columns"] == ["id", "part", "__START_AT"]
    assert plan["sample"][0]["check"]["arguments"]["exclude_columns"] == ["__STATUS"]
    # DELETED rows are history: no interval or overlap rule reads them.
    for name in ("invalid_interval", "overlapping_rows"):
        assert next(r for r in plan["bronze"] if r["name"] == name)["filter"] == "__STATUS <> 'DELETED'"


def test_row_diff_rule_only_with_diff_days():
    assert "diff" not in rules.checks(CONFIG)
    (rule,) = rules.checks({**CONFIG, "dq_diff_days": 2})["diff"]
    assert (rule["name"], rule["criticality"]) == ("row_diff", "warn")
    keys = ["id", "part", "__START_AT"]
    assert rule["check"]["arguments"] == {"columns": keys, "ref_columns": keys, "ref_df_name": "source_diff",
                                          "check_missing_records": True}


def test_same_day_rows_only_warn():
    plan = rules.checks(CONFIG)
    criticality = {r["name"]: r["criticality"] for name in ("counts", "sample", "sample_same_day") for r in plan[name]}
    assert criticality == {"row_counts": "error", "row_counts_same_day": "warn", "sample_rows": "error",
                           "sample_rows_same_day": "warn"}
    # The same comparison, of the same-day rows of the sample.
    (sample,), (same_day,) = plan["sample"], plan["sample_same_day"]
    assert same_day["check"]["arguments"] == {**sample["check"]["arguments"], "ref_df_name": "source_sample_same_day"}


def test_deleted_bronze_versions_only_warn():
    rule = next(r for r in rules.checks(CONFIG)["bronze"] if r["name"] == "deleted_versions")
    assert rule["criticality"] == "warn"
    assert rule["check"] == {"function": "sql_expression", "arguments": {
        "expression": "coalesce(__STATUS, '') <> 'DELETED'",
        "msg": "version removed in the source (hard delete), kept in Bronze as DELETED"}}
