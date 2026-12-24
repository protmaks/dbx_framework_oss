"""The _load_log rows of the notebooks of catalog/ (dbx_framework/notebook_log.py) and the job tasks that write them."""
from collections import defaultdict
from datetime import datetime, timezone
import json
import re

import pytest

from dbx_framework import notebook_log as nl
from dbx_framework.observability import NOTEBOOK_STEPS, SRC_LND, LND_BRONZE, notebook_record
from tests.conftest import ROOT, job_tasks


RECORD = notebook_record("/w/catalog/03_silver/silver_x/s__t/s__t.py", "lnd_bronze", "main", "42")


def test_success_row_keeps_what_the_notebook_returned():
    row = nl.outcome(RECORD, "SUCCESS", "SUCCESS", '{"sources": {"lnd_x.s__t": "41"}}', None, 1_000, 61_000)
    assert row["status"] == "SUCCESS" and row["error"] is None
    assert row["sources"] == {"lnd_x.s__t": "41"}
    assert (row["started_at"], row["finished_at"]) == (
        datetime(1970, 1, 1, 0, 0, 1, tzinfo=timezone.utc), datetime(1970, 1, 1, 0, 1, 1, tzinfo=timezone.utc))


def test_success_row_of_a_notebook_that_returned_nothing():
    assert nl.outcome(RECORD, "SUCCESS", "SUCCESS", None, None, 1, 2)["status"] == "SUCCESS"


def test_unknown_returned_keys_turn_success_into_failed():
    row = nl.outcome(RECORD, "SUCCESS", "SUCCESS", '{"source": {}}', None, 1, 2)
    assert row["status"] == "FAILED" and "source" in row["error"]


def test_failed_row_keeps_the_error_of_the_notebook():
    row = nl.outcome(RECORD, "FAILED", "FAILED", None, "AnalysisException: x", 1, 2)
    assert (row["status"], row["error"]) == ("FAILED", "AnalysisException: x")
    assert nl.outcome(RECORD, "FAILED", "TIMEDOUT", None, None, 1, 2)["error"] == "task TIMEDOUT"


def test_no_row_for_a_notebook_that_never_started():
    assert nl.outcome(RECORD, "FAILED", "UPSTREAM_FAILED", None, None, None, None) is None


def options(task):
    params = task["spark_python_task"]["parameters"]
    return dict(zip(params[::2], params[1::2]))


# Status of a log task -> its run_if; RUNNING runs before the notebook task, the others after it.
RUN_IF = {nl.RUNNING: None, nl.SUCCESS: "ALL_SUCCESS", nl.FAILED: "AT_LEAST_ONE_FAILED"}
NAME = re.compile(r"^__log_[a-z0-9_]+_[A-Z]+$")


def is_log_task(task):
    return task.get("spark_python_task", {}).get("python_file", "").endswith("dbx_framework/notebook_log.py")


def test_every_notebook_of_catalog_is_wrapped_by_its_log_tasks():
    """__log_<name>_RUNNING before the notebook task, __log_<name>_SUCCESS and _FAILED after it."""
    pytest.importorskip("yaml")
    jobs = defaultdict(dict)
    for path, task in job_tasks():
        jobs[path][task["task_key"]] = task
    for path, tasks in jobs.items():
        for key, task in tasks.items():
            notebook = task.get("notebook_task", {}).get("notebook_path", "")
            if "/catalog/" not in notebook:
                continue
            before = [tasks[d["task_key"]] for d in task["depends_on"] if is_log_task(tasks[d["task_key"]])]
            after = [t for t in tasks.values() if {"task_key": key} in t.get("depends_on", [])]
            assert all(is_log_task(t) for t in after), f"{path}: tasks after {key} must depend on its SUCCESS task"
            log_tasks = {options(t)["--status"]: t for t in before + after}
            assert len(before) == 1 and len(after) == 2 and set(log_tasks) == set(RUN_IF), (path, key)
            # One <name> for the three: __log_<name>_RUNNING, __log_<name>_SUCCESS, __log_<name>_FAILED.
            name = log_tasks[nl.RUNNING]["task_key"].removeprefix("__log_").removesuffix(f"_{nl.RUNNING}")
            expected = {status: f"__log_{name}_{status}" for status in RUN_IF}
            assert {status: t["task_key"] for status, t in log_tasks.items()} == expected, (path, key)
            for status, log_task in log_tasks.items():
                assert NAME.match(log_task["task_key"]), (path, log_task["task_key"])
                assert log_task.get("run_if") == RUN_IF[status], (path, log_task["task_key"])
                args = options(log_task)
                assert args["--step"] in NOTEBOOK_STEPS, (path, log_task["task_key"])
                assert args["--notebook"] == "${workspace.file_path}/catalog/" + notebook.split("/catalog/")[1]
                assert args["--catalog"] == task["notebook_task"]["base_parameters"]["catalog"]
                # One dataset for the three rows: a shared notebook names it, an entity notebook has it in its path.
                assert args.get("--dataset") == options(log_tasks[nl.RUNNING]).get("--dataset"), (path, key)
                if status != nl.RUNNING:
                    assert log_task["depends_on"] == [{"task_key": key}], (path, log_task["task_key"])
                    assert args["--task-run-id"] == f"{{{{tasks.{key}.run_id}}}}", (path, log_task["task_key"])


def test_notebooks_of_catalog_do_not_write_the_load_log():
    for notebook in (ROOT / "catalog").rglob("*.py"):
        text = notebook.read_text(encoding="utf-8")
        assert "load_run" not in text and "write_load_log" not in text, notebook


def test_a_loader_task_names_its_table_instead_of_a_notebook():
    args = nl.parse_args(["--status", "RUNNING", "--loader", "snowflake_to_table_history", "--dataset", "lnd_x.s__t",
                          "--step", "src_lnd", "--catalog", "c", "--run-id", "1"])
    assert (args.loader, args.dataset, args.notebook) == ("snowflake_to_table_history", "lnd_x.s__t", "")
    for wrong in (["--dataset", "lnd_x.s__t"], ["--loader", "l"], ["--notebook", "n.py", "--loader", "l"]):
        with pytest.raises(SystemExit):
            nl.parse_args(["--status", "RUNNING", "--step", "src_lnd", "--catalog", "c", "--run-id", "1", *wrong])


LOADS = "/dbx_framework/loads/"
FILE = "${workspace.file_path}/"


def test_every_load_is_wrapped_by_its_log_tasks():
    """__log_<name>_RUNNING before the task of any loader of dbx_framework/loads, __log_<name>_SUCCESS and _FAILED after
    it, <name> = the layer of its table (lnd, bronze), and Bronze after the SUCCESS of Landing. The log tasks name the
    dataset and the step the loader itself writes, otherwise they would not find its row.
    A project may have no load of a kind: test_onboarding_checks.py and test_demo.py run this rule on other jobs."""
    pytest.importorskip("yaml")
    jobs = defaultdict(dict)
    for path, task in job_tasks():
        jobs[path][task["task_key"]] = task
    for path, tasks in jobs.items():
        for key, task in tasks.items():
            python_file = task.get("spark_python_task", {}).get("python_file", "")
            if LOADS not in python_file:
                continue
            loader = python_file.split(LOADS)[1].removesuffix(".py")
            step = LND_BRONZE if loader == "table_to_table" else SRC_LND
            config = json.loads((ROOT / options(task)["--config"].removeprefix(FILE)).read_text(encoding="utf-8"))
            if loader == "snowflake_to_volume":  # writes files, its row names the source table
                dataset, name = config["source_table"], "volume"
            else:
                dataset = config["target_table"]
                name = dataset.split("_")[0]
                assert key == dataset.replace(".", "__"), (path, key)
            before, *after = (f"__log_{name}_{status}" for status in RUN_IF)
            assert task.get("depends_on") == [{"task_key": before}], f"{path}: {key} must depend on {before} only"
            found = [k for k, t in tasks.items() if {"task_key": key} in t.get("depends_on", [])]
            assert sorted(found) == sorted(after), f"{path}: only {after} depend on {key}, the next step on SUCCESS"
            for status, run_if in RUN_IF.items():
                log_task = tasks[f"__log_{name}_{status}"]
                assert is_log_task(log_task) and log_task.get("run_if") == run_if, (path, key, status)
                args = options(log_task)
                assert (args["--loader"], args["--dataset"], args["--step"], args["--status"]) == \
                    (loader, dataset, step, status), (path, key, status)
                assert (args["--catalog"], args["--run-id"]) == \
                    (options(task)["--catalog"], options(task)["--run-id"]), (path, key, status)
                if status != nl.RUNNING:
                    assert log_task["depends_on"] == [{"task_key": key}], (path, key, status)
                    assert args["--task-run-id"] == f"{{{{tasks.{key}.run_id}}}}", (path, key, status)
            if name == "lnd" and "__log_bronze_RUNNING" in tasks:
                assert tasks["__log_bronze_RUNNING"]["depends_on"] == [{"task_key": "__log_lnd_SUCCESS"}], path
