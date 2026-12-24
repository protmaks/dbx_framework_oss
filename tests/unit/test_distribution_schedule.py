"""The schedule table generated from the configs and jobs of the distributions."""
import json
from pathlib import Path
from unittest import mock

import pytest

from dbx_framework.distribution_schedule import COLUMNS, schedule_rows, sync_schedule


ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("env", ["dev", "uat", "prd"])
def test_a_distribution_follows_the_timezone_of_its_job(env):
    # A config without timezone would name its files in UTC, one hour off in summer.
    folders = sorted((ROOT / "catalog").glob("*/gold_*/distributions"))
    assert folders
    for folder in folders:
        rows = schedule_rows(folder, ROOT / "config" / env / "distributions", ROOT / "orchestration",
                             {"name": "display_name", "config": "timezone", "job": "timezone_id"})
        assert [row for row in rows if row[1] != row[2]] == []


def test_a_project_without_a_schedule_table_writes_nothing(tmp_path):
    (tmp_path / "config" / "dev").mkdir(parents=True)
    spark = mock.MagicMock()
    assert sync_schedule(spark, "main", tmp_path, "dev") is False
    spark.sql.assert_not_called()


@pytest.mark.parametrize("columns", [[], [["name) SELECT 1 --", "display_name"]]])
def test_wrong_columns_leave_the_schedule_table_as_it_is(tmp_path, columns):
    (tmp_path / "config" / "dev").mkdir(parents=True)
    (tmp_path / "config" / "dev" / "distribution_schedule.json").write_text(json.dumps(
        {"table": "gold.schedule", "configs": "distributions", "columns": columns}), encoding="utf-8")
    spark = mock.MagicMock()
    with pytest.raises(ValueError, match="columns must name the columns"):
        sync_schedule(spark, "main", tmp_path, "dev")
    spark.sql.assert_not_called()


JOB = "sales__daily_sales_partner__distribution_sftp"
ROW = {
    "product": "Sales", "display_name": "Sales Partner", "frequency": "Daily", "send_time": "21:45",
    "timezone_id": "Europe/London", "channel": "SFTP", "destination": "/partner/in",
    "source_table": "gold_sales.daily_sales", "file_name": "daily_sales.xlsx",
}


@pytest.fixture
def project(tmp_path):
    """A project with two distributions that say the same, in the schedule of one job."""
    def write(path, text):
        path = tmp_path / path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text if isinstance(text, str) else json.dumps(text), encoding="utf-8")

    for name in ("one", "two"):
        write(f"distributions/{name}.json", {
            "job_key": JOB, "attributes": {"region": "EU"},
            **{k: ROW[k] for k in ("product", "display_name", "frequency", "source_table", "file_name")}})
        write(f"config/dev/distributions/{name}.json", {
            "type": "sftp", "channel": ROW["channel"], "destination": ROW["destination"]})
    write(f"orchestration/{JOB}.job.yml",
          'schedule:\n  quartz_cron_expression: "0 45 21 ? * *"\n  timezone_id: Europe/London\n')
    write("config/dev/distribution_schedule.json", {
        "table": "gold_sales.schedule", "configs": "distributions",
        "columns": [["name", "display_name"], ["region", "attributes.region"], ["send_time", "send_time"]]})
    return tmp_path


def test_schedule_rows_preserve_duplicate_schedules(project):
    folders = project / "distributions", project / "config/dev/distributions", project / "orchestration"
    # Without columns in the settings: the keys every distribution has.
    assert [dict(zip(COLUMNS, row, strict=True)) for row in schedule_rows(*folders)] == [ROW, ROW]
    # A column of the table may be one attribute; a distribution without it is an error, not an empty value.
    assert schedule_rows(*folders, {"area": "attributes.region"}) == [("EU",), ("EU",)]
    with pytest.raises(ValueError, match=r"one.json are missing schedule keys: \['attributes.desk'\]"):
        schedule_rows(*folders, {"desk": "attributes.desk"})


def test_the_schedule_replaces_the_rows_of_the_configured_table_only(project):
    spark = mock.MagicMock()
    assert sync_schedule(spark, "main", project, "dev") is True
    assert [call.args[0] for call in spark.sql.call_args_list] == [
        "DELETE FROM main.gold_sales.schedule",
        "INSERT INTO main.gold_sales.schedule (name, region, send_time) "
        "SELECT name, region, send_time FROM _distribution_schedule_rows"]
    assert spark.createDataFrame.call_args.args == (
        [("Sales Partner", "EU", "21:45")] * 2, "name string, region string, send_time string")


def test_job_schedules_are_synced_to_the_workspace():
    bundle = __import__("yaml").safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
    assert "orchestration/**/*.yml" in bundle["sync"]["include"]
