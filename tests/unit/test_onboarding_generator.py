"""The onboarding generator: which files a row makes, in a fictional project in a temporary folder."""
import ast
import json

import pytest

pytest.importorskip("openpyxl")
pytest.importorskip("pyspark")
yaml = pytest.importorskip("yaml")

from dbx_framework.onboarding import __main__ as command, generator  # noqa: E402
from dbx_framework.onboarding.generator import config_text, generate  # noqa: E402
from dbx_framework.onboarding.workbook import WorkbookError  # noqa: E402
from tests.unit.test_onboarding_workbook import DELTA, FULL_RELOAD, SETTINGS, VERSIONS, write  # noqa: E402, F401


LND = "catalog/01_landing/lnd_demo"
BRONZE = "catalog/02_bronze/bronze_demo"
TABLE = "shop__orders_hist"
SRC_JOBS, DQ_JOBS = "orchestration/src/demo", "orchestration/dq/bronze/demo"
DQ_JOB = f"{DQ_JOBS}/demo__{TABLE}__dq_bronze.job.yml"
FULL = {**DELTA, "schedule": "0 0 6 * * ?", "silver_model": "silver_sales.sales_order"}


@pytest.fixture
def root(tmp_path):
    """A project with everything the rows name and nothing of the source demo yet."""
    root = tmp_path / "project"
    for path, text in {
        "databricks.yml": "targets: {dev: {default: true, variables: {catalog: devcat}}, prd: {}}",
        "config/base/plugins.json": "{}",
        "config/dev/connectors/snowflake_spark.json": "{}",
        "config/prd/connectors/snowflake_spark.json": "{}",
        "orchestration/_job_clusters/small.yml": "",
        "catalog/03_silver/silver_sales/sales_order/sales_order.py": "",
    }.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(text, encoding="utf-8")
    return root


def files(root):
    """{path: text} of the project."""
    return {path.relative_to(root).as_posix(): path.read_text(encoding="utf-8")
            for path in root.rglob("*") if path.is_file()}


def job_of(root, path):
    [(key, job)] = yaml.safe_load((root / path).read_text(encoding="utf-8"))["resources"]["jobs"].items()
    assert path.endswith(f"/{key}.job.yml")
    return job


def test_a_new_source_gets_every_file(write, root):
    before = files(root)
    made = generate(write(FULL), root)
    assert set(made) == {
        f"{LND}/lnd_demo.sql", f"{LND}/{TABLE}/{TABLE}.json",
        f"{BRONZE}/bronze_demo.sql", f"{BRONZE}/bronze_demo__shop.py", f"{BRONZE}/{TABLE}/{TABLE}.json",
        f"dq/bronze_demo/{TABLE}/dqx.json", DQ_JOB, f"{SRC_JOBS}/demo__{TABLE}__src_lnd_bronze_silver.job.yml",
    }
    after = files(root)
    assert set(after) == {*before, *made} and before.items() <= after.items()
    assert "SET TAGS ('layer' = 'bronze', 'source' = 'demo')" in after[f"{BRONZE}/bronze_demo.sql"]
    notebook = after[f"{BRONZE}/bronze_demo__shop.py"]
    ast.parse(notebook)
    assert 'dbutils.widgets.text("catalog", "devcat")' in notebook


def test_the_paths_of_the_jobs_lead_to_the_files(write, root):
    made = generate(write(FULL), root)
    for path in (path for path in made if path.endswith(".yml")):
        for task in job_of(root, path)["tasks"]:
            run = task.get("spark_python_task") or task["notebook_task"]
            script = ((root / path).parent / (run.get("python_file") or run["notebook_path"])).resolve()
            in_framework = script.is_relative_to(root / "dbx_framework")
            assert (generator.ROOT / script.relative_to(root) if in_framework else script).is_file(), script
            for value in [*run.get("parameters", []), *run.get("base_parameters", {}).values()]:
                if value.startswith("${workspace.file_path}/"):
                    value = value.replace("${var.connector_env}", "dev")
                    assert (root / value.removeprefix("${workspace.file_path}/")).is_file(), value


def test_the_load_job_follows_the_row(write, root):
    generate(write({**FULL, "timeout_seconds": 60}), root)
    job = job_of(root, f"{SRC_JOBS}/demo__{TABLE}__src_lnd_bronze_silver.job.yml")
    assert job["name"] == f"demo__{TABLE} - [src_lnd_bronze_silver]"
    assert job["tags"] == {"type": "src_lnd_bronze_silver", "source": "demo", "entity": TABLE,
                           "layers": "src,lnd,bronze,silver"}
    assert job["schedule"]["quartz_cron_expression"] == "0 0 6 * * ?" and job["schedule"]["timezone_id"] == "UTC"
    assert job["timeout_seconds"] == 60
    assert job["job_clusters"] == [{"job_cluster_key": "file_loading", "new_cluster": "${var.small}"}]
    keys = [task["task_key"] for task in job["tasks"]]
    assert [key for key in keys if not key.startswith("__log_")] == [
        f"lnd_demo__{TABLE}", f"bronze_demo__{TABLE}", "silver_sales__sales_order"]
    known = set()
    for task in job["tasks"]:  # every task waits for one above it, only the first for none
        assert {d["task_key"] for d in task.get("depends_on", [])} <= known and bool(known) == ("depends_on" in task)
        known.add(task["task_key"])


def test_a_table_without_versions_gets_only_its_lnd_files(write, root):
    made = generate(write(FULL_RELOAD), root)
    job = f"{SRC_JOBS}/demo__{TABLE}__src_lnd.job.yml"
    assert set(made) == {f"{LND}/lnd_demo.sql", f"{LND}/{TABLE}/{TABLE}.json", job}
    assert "schedule" not in job_of(root, job) and "When:" not in (root / job).read_text(encoding="utf-8")


def test_the_dq_of_a_table_that_stops_at_lnd_is_not_deployed(write, root):
    generate(write({**DELTA, "layers": "lnd"}), root)
    text = (root / DQ_JOB).read_text(encoding="utf-8")
    assert text.startswith(f"# Disabled: bronze_demo.{TABLE} has no Bronze build")
    assert yaml.safe_load(text) is None
    assert job_of(root, f"{SRC_JOBS}/demo__{TABLE}__src_lnd.job.yml")


def test_a_disabled_table_has_its_jobs_commented_out(write, root):
    jobs = [path for path in generate(write(DELTA), root) if path.endswith(".yml")]
    active = {path: (root / path).read_text(encoding="utf-8") for path in jobs}
    assert generate(write({**DELTA, "_status": "disabled"}), root) == jobs
    for path in jobs:
        reason, header, *lines = (root / path).read_text(encoding="utf-8").splitlines()
        assert reason.startswith("# Disabled: not deployed for now.")
        assert [header, *(line.removeprefix("# ") for line in lines)] == active[path].splitlines()


def test_a_second_run_changes_nothing(write, root, capsys):
    workbook = write(FULL)
    generate(workbook, root)
    before = files(root)
    assert generate(workbook, root) == [] and generate(workbook, root, check=True) == []
    assert files(root) == before
    assert "1 tables, 5 files, 0 differ" in capsys.readouterr().out


def test_check_shows_a_change_by_hand_and_writes_nothing(write, root, capsys):
    workbook = write(FULL)
    generate(workbook, root)
    config = f"{LND}/{TABLE}/{TABLE}.json"
    (root / config).write_text((root / config).read_text(encoding="utf-8").replace('"UTC"', '"Asia/Tokyo"'), encoding="utf-8")
    (root / DQ_JOB).unlink()
    before = files(root)
    assert generate(workbook, root, check=True) == [config, DQ_JOB]
    assert files(root) == before
    out = capsys.readouterr().out
    assert f"new: {DQ_JOB}" in out and f"changed: {config}" in out
    assert '-  "source_timezone": "Asia/Tokyo",\n+  "source_timezone": "UTC",' in out


def test_the_files_of_a_source_that_belong_to_the_project_are_kept(write, root):
    own = {f"{LND}/lnd_demo.sql": "-- my schema\n", f"{BRONZE}/bronze_demo.sql": "-- mine\n",
           f"{BRONZE}/bronze_demo__shop.py": "# my notebook\n"}
    for path, text in own.items():
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text(text, encoding="utf-8")
    made = generate(write(DELTA), root)
    assert own.items() <= files(root).items() and not set(own) & set(made)
    job = f"{SRC_JOBS}/demo__{TABLE}__src_lnd_bronze.job.yml"
    notebooks = {t["notebook_task"]["notebook_path"] for t in job_of(root, job)["tasks"] if "notebook_task" in t}
    assert notebooks == {f"../../../{BRONZE}/bronze_demo__shop.py"}


def test_files_no_row_makes_are_listed_and_kept(write, root, capsys):
    generate(write(FULL), root)
    old_job = f"{SRC_JOBS}/demo__{TABLE}__src_lnd_bronze_silver.job.yml"
    (root / f"{LND}/{TABLE}/{TABLE}.sql").write_text("-- table file", encoding="utf-8")  # not of the generator
    (root / f"{BRONZE}/{TABLE}/{TABLE}.pii.json").write_text("{}", encoding="utf-8")  # of the data owner
    capsys.readouterr()
    generate(write(DELTA), root)  # without Silver the job has another name
    listed = [line for line in capsys.readouterr().out.splitlines() if line.startswith("no row makes it")]
    assert len(listed) == 1 and listed[0].endswith(old_job)
    assert (root / old_job).is_file()


@pytest.mark.parametrize("row, settings, problem", [
    ({"cluster": "large"}, {}, "sheet tables, row 2, column cluster: orchestration/_job_clusters/large.yml does not exist"),
    ({"silver_model": "silver_sales.refund"}, {}, "sheet tables, row 2, column silver_model: "
     "catalog/03_silver/silver_sales/refund/refund.py does not exist"),
    ({}, {"loader": "other"}, "sheet settings, setting loader: dbx_framework/loads/other.py does not exist"),
])
def test_a_name_the_project_lacks_stops_before_writing(write, root, row, settings, problem):
    before = files(root)
    with pytest.raises(WorkbookError) as error:
        generate(write({**FULL, **row}, settings={**SETTINGS, **settings}), root)
    assert error.value.problems == [problem]
    assert files(root) == before


def test_the_connector_is_needed_in_every_environment(write, root):
    (root / "config/prd/connectors/snowflake_spark.json").unlink()
    with pytest.raises(WorkbookError) as error:
        generate(write(FULL), root)
    assert error.value.problems == [
        "sheet settings, setting connector: config/prd/connectors/snowflake_spark.json does not exist"]


@pytest.mark.parametrize("groups, expected", [
    (["shop", "shop__orders", "shop__refunds"], "shop__orders"),  # the longest group that fits
    (["finance", "sho"], "shop"),  # none fits: a new one for the source schema
])
def test_a_table_is_built_by_the_notebook_of_its_group(write, root, groups, expected):
    for group in groups:
        path = root / BRONZE / f"bronze_demo__{group}.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("", encoding="utf-8")
    made = generate(write(DELTA), root)
    notebook = f"{BRONZE}/bronze_demo__{expected}.py"
    assert [path for path in made if path.endswith(".py")] == ([] if expected in groups else [notebook])
    job = job_of(root, f"{SRC_JOBS}/demo__{TABLE}__src_lnd_bronze.job.yml")
    assert {t["notebook_task"]["notebook_path"] for t in job["tasks"] if "notebook_task" in t} == {f"../../../{notebook}"}


def test_long_lists_are_wrapped_and_the_config_stays_the_same():
    config = {"source_timezone": "UTC", "business_keys": [f"a_long_column_name_{n}" for n in range(12)],
              "version_key": ["a", "b"], **{k: v for k, v in VERSIONS.items() if k != "version_key"},
              "casts": {"a": "decimal(38,10)", "b": "bigint"}, "ignore_changes_in": []}
    text = config_text(config)
    assert json.loads(text) == config and list(json.loads(text)) == list(config)
    assert max(map(len, text.splitlines())) <= 120
    assert '\n\n  "business_keys": [\n    "a_long' in text and '  "version_key": ["a", "b"],\n' in text
    assert json.loads(config_text({})) == {}


def test_the_command_reports_by_its_exit_code(write, root, monkeypatch, capsys):
    monkeypatch.setattr(command, "generate", lambda path, check: generate(path, root, check))
    workbook = str(write(FULL))
    assert command.main([workbook, "--check"]) == 1
    assert command.main([workbook]) == 0
    assert command.main([workbook, "--check"]) == 0
    assert command.main([str(write({**FULL, "load_type": "cdc"}))]) == 1
    assert "column load_type (D2)" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        command.main([str(root / "missing.xlsx")])
