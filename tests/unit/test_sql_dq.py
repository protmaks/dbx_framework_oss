"""SQL checks of Silver and Gold (dbx_framework/dq/sql): check files, statuses, persisted rows, shipped checks and jobs."""
import json
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from dbx_framework.core.layout import object_file
from dbx_framework.dq import results
from dbx_framework.dq.sql import run_dq
from tests.conftest import ROOT


DQ = ROOT / "dq"
SHIPPED = sorted(DQ.glob("*/*/*.sql"))
HEADER = "-- check: id is unique\n-- expect: {expect}\n{extra}"


def write_check(root, text, schema="silver_x", obj="t", name="c"):
    """root/dq/<schema>/<obj>/<name>.sql"""
    folder = Path(root) / "dq" / schema / obj
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{name}.sql"
    path.write_text(text, encoding="utf-8")
    return path


def check(expect, query, extra=""):
    return HEADER.format(expect=expect, extra=extra) + query


def test_header_says_what_is_checked_and_what_passes(tmp_path):
    path = write_check(tmp_path, check("duplicates = 0", "SELECT 1 AS duplicates FROM {{catalog}}.silver_x.t;",
                                       "-- Criticality: WARN\n"), name="unique_id")
    rule = run_dq.parse_check(path, "main")
    assert (rule["name"], rule["target_table"], rule["criticality"]) == ("unique_id", "silver_x.t", results.WARN)
    assert rule["description"] == "id is unique" and rule["expect"] == "duplicates = 0"
    assert rule["check"] == {"function": "expect: duplicates = 0"}
    assert "main.silver_x.t" in rule["query"] and not rule["query"].endswith(";")


def test_criticality_defaults_to_error_and_no_rows_is_normalised(tmp_path):
    rule = run_dq.parse_check(write_check(tmp_path, check("No Rows", "SELECT 1")), "cat")
    assert rule["criticality"] == results.ERROR and rule["expect"] == run_dq.NO_ROWS


@pytest.mark.parametrize("text, name, message", [
    ("-- expect: x = 0\nSELECT 1", "c", "-- check"),
    ("-- check: something\nSELECT 1", "c", "-- expect"),
    (check("x = 0", "SELECT 1", "-- criticality: fatal\n"), "c", "criticality"),
    (check("x = 0", ""), "c", "no query"),
    (check("x = 0", "SELECT 1"), "Bad-Name", "snake_case"),
])
def test_unclear_check_files_are_rejected(tmp_path, text, name, message):
    with pytest.raises(ValueError, match=message):
        run_dq.parse_check(write_check(tmp_path, text, name=name), "cat")


def test_checks_of_one_object_its_dq_folder_or_one_file(tmp_path):
    write_check(tmp_path, check("x = 0", "SELECT 0 AS x"), "silver_x", "t", "b")
    a = write_check(tmp_path, check("x = 0", "SELECT 0 AS x"), "silver_x", "t", "a")
    folder = tmp_path / "dq" / "silver_x" / "t"
    assert [(r["target_table"], r["name"]) for r in run_dq.find_checks(folder, "cat")] == [
        ("silver_x.t", "a"), ("silver_x.t", "b")]
    assert [r["name"] for r in run_dq.find_checks(a, "cat")] == ["a"]
    with pytest.raises(ValueError, match="--checks"):
        run_dq.find_checks(tmp_path / "dq", "cat")
    (tmp_path / "dq" / "gold_x" / "empty").mkdir(parents=True)
    with pytest.raises(ValueError, match="No checks"):
        run_dq.find_checks(tmp_path / "dq" / "gold_x" / "empty", "cat")


def test_a_check_outside_dq_schema_object_is_rejected(tmp_path):
    path = tmp_path / "silver_x" / "c.sql"
    path.parent.mkdir(parents=True)
    path.write_text(check("x = 0", "SELECT 0 AS x"), encoding="utf-8")
    with pytest.raises(ValueError, match="dq/<schema>/<object>"):
        run_dq.parse_check(path, "cat")


def rule(expect, query, criticality=results.ERROR):
    return {"name": "r", "target_table": "silver_x.t", "criticality": criticality, "description": "id is unique",
            "check": {"function": f"expect: {expect}"}, "expect": expect, "query": query}


def test_expect_on_numbers(spark):
    spark.createDataFrame([(1,), (1,), (2,)], "id int").createOrReplaceTempView("sql_dq_t")
    counts = "SELECT count(*) AS cnt, count(*) - count(DISTINCT id) AS duplicates FROM sql_dq_t"

    failed, rows = run_dq.run_check(spark, rule("duplicates = 0", counts))
    assert (failed["status"], failed["failed_rows"]) == ("FAIL", 1)
    assert failed["metrics"] == {"rows": 1, "values": [{"cnt": 3, "duplicates": 1}]}
    assert failed["details"].startswith("id is unique: expect duplicates = 0 is false on 1 of 1 rows, first:")
    assert '"duplicates": 1' in failed["details"]
    assert [json.loads(r) for r in rows] == [{"cnt": 3, "duplicates": 1}]

    passed, rows = run_dq.run_check(spark, rule("cnt = 3", counts))
    assert passed["status"] == "PASS" and rows == [] and passed["metrics"]["values"] == [{"cnt": 3, "duplicates": 1}]
    assert passed["details"].startswith("id is unique: expect cnt = 3 holds, got")

    warned, _ = run_dq.run_check(spark, rule("duplicates = 0", counts, results.WARN))
    assert warned["status"] == "WARN"

    # A NULL condition is not a pass.
    unknown, _ = run_dq.run_check(spark, rule("duplicates = NULL", counts))
    assert unknown["status"] == "FAIL"


def test_expect_no_rows_lists_the_bad_rows(spark):
    spark.createDataFrame([(1,), (1,), (2,)], "id int").createOrReplaceTempView("sql_dq_rows")
    dup = "SELECT id, count(*) AS n FROM sql_dq_rows GROUP BY id HAVING count(*) > 1"

    failed, rows = run_dq.run_check(spark, rule(run_dq.NO_ROWS, dup))
    assert (failed["status"], failed["failed_rows"]) == ("FAIL", 1)
    assert [json.loads(r) for r in rows] == [{"id": 1, "n": 2}]

    passed, rows = run_dq.run_check(spark, rule(run_dq.NO_ROWS, "SELECT id FROM sql_dq_rows WHERE id > 5"))
    assert passed["status"] == "PASS" and rows == [] and passed["metrics"] == {"rows": 0, "values": []}


def test_a_query_that_cannot_run_is_error(spark):
    broken, rows = run_dq.run_check(spark, rule("x = 0", "SELECT * FROM no_such_table"))
    assert broken["status"] == "ERROR" and broken["details"] and rows == [] and broken["metrics"] is None


def test_run_persists_every_check_and_fails_only_on_error_checks(spark, tmp_path):
    spark.createDataFrame([(1,), (1,)], "id int").createOrReplaceTempView("sql_dq_run")
    write_check(tmp_path, check(run_dq.NO_ROWS, "SELECT id FROM sql_dq_run GROUP BY id HAVING count(*) > 1"),
                name="dup")
    write_check(tmp_path, check("cnt = 0", "SELECT count(*) AS cnt FROM sql_dq_run", "-- criticality: warn\n"),
                name="soft")
    write_check(tmp_path, check("cnt = 2", "SELECT count(*) AS cnt FROM sql_dq_run"), name="ok")

    session = MagicMock(wraps=spark)
    written = []
    session.createDataFrame.side_effect = lambda rows, schema: written.append((rows, schema)) or MagicMock()
    session.catalog.tableExists.return_value = False
    outcomes, failed = run_dq.run(
        SimpleNamespace(checks=str(tmp_path / "dq" / "silver_x" / "t"), catalog="cat", run_id="r1"), spark=session)

    assert {o["check_name"]: o["status"] for o in outcomes} == {"dup": "FAIL", "ok": "PASS", "soft": "WARN"}
    assert failed == {"silver_x.t.dup": "FAIL"}
    result_rows = [rows[0] for rows, schema in written if schema == results.RESULT_SCHEMA]
    columns = [f.split()[0] for f in results.RESULT_SCHEMA.split(", ")]
    result_rows = [dict(zip(columns, rows[0])) for rows, schema in written if schema == results.RESULT_SCHEMA]
    keys = ("dq_type", "source_table", "target_table", "target_version", "check_input", "check_name", "check_function")
    assert [tuple(r[k] for k in keys) for r in result_rows] == [
        ("SQL", None, "silver_x.t", None, "sql", "dup", "expect: no rows"),
        ("SQL", None, "silver_x.t", None, "sql", "ok", "expect: cnt = 2"),
        ("SQL", None, "silver_x.t", None, "sql", "soft", "expect: cnt = 0")]
    # What the query returned is kept for every status.
    assert json.loads(result_rows[1]["metrics"]) == {"rows": 1, "values": [{"cnt": 2}]}
    issue_columns = [f.split()[0] for f in results.ISSUE_SCHEMA.split(", ")]
    issue_rows = [dict(zip(issue_columns, row))
                  for rows, schema in written if schema == results.ISSUE_SCHEMA for row in rows]
    assert {(row["target_table"], row["check_name"]) for row in issue_rows} == {
        ("silver_x.t", "dup"), ("silver_x.t", "soft")}


def test_unsafe_catalog_is_rejected(tmp_path):
    with pytest.raises(ValueError, match="Unsafe catalog"):
        run_dq.run(SimpleNamespace(checks=str(tmp_path), catalog="x; DROP", run_id="r"), spark=MagicMock())


def try_check(spark, **parameters):
    """Run the notebook try_check.py; returns what it displayed."""
    text = (ROOT / "dbx_framework" / "dq" / "sql" / "try_check.py").read_text(encoding="utf-8")
    dbutils, shown = MagicMock(), []
    defaults = {}
    dbutils.widgets.text.side_effect = defaults.__setitem__
    dbutils.widgets.get.side_effect = lambda name: parameters.get(name, defaults[name])
    exec(compile(text, "try_check.py", "exec"), {"dbutils": dbutils, "spark": spark, "display": shown.append})
    return shown


def test_the_notebook_tries_one_check(spark, tmp_path, monkeypatch, capsys):
    write_check(tmp_path, check("cnt = 1", "SELECT 1 AS cnt, '{{catalog}}' AS catalog"), name="one")
    folder = tmp_path / "dbx_framework" / "dq" / "sql"
    folder.mkdir(parents=True)
    monkeypatch.chdir(folder)
    monkeypatch.setattr(sys, "path", list(sys.path))
    [shown] = try_check(spark, catalog="main", check="dq/silver_x/t/one.sql")
    assert [tuple(row) for row in shown.collect()] == [(1, "main")]
    output = capsys.readouterr().out
    assert "table:       main.silver_x.t" in output and "status:      PASS" in output


@pytest.mark.parametrize("parameters", [{}, {"catalog": "main"}, {"check": "dq/silver_x/t/one.sql"}])
def test_the_notebook_has_no_default_catalog_or_check(monkeypatch, parameters):
    monkeypatch.setattr(sys, "path", list(sys.path))
    with pytest.raises(ValueError, match="Set both parameters: catalog, and check"):
        try_check(None, **parameters)


@pytest.mark.parametrize("path", SHIPPED, ids=lambda p: f"{p.parts[-3]}.{p.parts[-2]}.{p.stem}")
def test_shipped_checks_are_clear_and_read_their_own_object(path):
    rule = run_dq.parse_check(path, "main")
    assert rule["target_table"].split("_")[0] in ("silver", "gold"), "SQL checks are for Silver and Gold schemas"
    schema, obj = path.parent.parent.name, path.parent.name
    assert object_file(f"{schema}.{obj}", ROOT, ".py").is_file(), "dq/<schema>/<object> names an existing object"
    assert f"main.{rule['target_table']}" in rule["query"]


def sql_dq_jobs():
    """{dq folder: (job file, key, job)} of every orchestration/dq/<layer>/<domain>/<domain>__<object>__dq_<layer>.job.yml."""
    yaml = pytest.importorskip("yaml")
    jobs = {}
    paths = [p for layer in ("silver", "gold") for p in (ROOT / "orchestration" / "dq" / layer).glob(f"*/*__dq_{layer}.job.yml")]
    for path in sorted(paths):
        for key, job in yaml.safe_load(path.read_text(encoding="utf-8"))["resources"]["jobs"].items():
            (task,) = job["tasks"]
            params = task["spark_python_task"]["parameters"]
            folder = dict(zip(params[::2], params[1::2]))["--checks"].replace("${workspace.file_path}/", "")
            assert ROOT / folder not in jobs, f"{folder} has two DQ jobs"
            jobs[ROOT / folder] = (path, key, job)
    return jobs


def test_every_table_with_checks_has_its_own_dq_job():
    folders = {p.parent for p in SHIPPED}
    jobs = sql_dq_jobs()
    assert set(jobs) == folders, f"dq folders without a job: {folders - set(jobs)}; jobs without checks: " \
                                 f"{set(jobs) - folders}"
    for folder, (path, key, job) in jobs.items():
        schema, obj = folder.parent.name, folder.name
        layer, domain = schema.split("_", 1)
        assert path == ROOT / "orchestration" / "dq" / layer / domain / f"{domain}__{obj}__dq_{layer}.job.yml"
        assert key == f"{domain}__{obj}__dq_{layer}" and job["name"] == f"{domain}__{obj} - [dq_{layer}]"
        assert job["tags"]["entity"] == obj and job["tags"]["layers"] == layer and job["tags"]["dq_engine"] == "sql"
        (task,) = job["tasks"]
        assert (path.parent / task["spark_python_task"]["python_file"]).resolve() == \
            ROOT / "dbx_framework" / "dq" / "sql" / "run_dq.py"
        params = task["spark_python_task"]["parameters"]
        assert dict(zip(params[::2], params[1::2])) == {
            "--checks": f"${{workspace.file_path}}/dq/{schema}/{obj}",
            "--catalog": "${var.catalog}", "--run-id": "{{job.run_id}}"}
