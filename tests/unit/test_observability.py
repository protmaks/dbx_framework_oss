"""Tests for load steps, the load log record and the Landing merge summary."""
from types import SimpleNamespace

import pytest

from dbx_framework import observability as obs


class FakeSpark:
    def __init__(self):
        self.conf_values = {}
        self.conf = SimpleNamespace(set=self.conf_values.__setitem__)


@pytest.fixture
def written(monkeypatch):
    rows = []
    monkeypatch.setattr(obs, "write_load_log",
                        lambda spark, table, record, insert=True: rows.append((table, dict(record))))
    return rows


def test_step_keeps_details_and_numbers_under_its_name(capsys):
    metrics = {}
    with obs.step("read parquet", metrics, path="/x") as s:
        s["rows"] = 3
    assert metrics == {"read parquet": {"path": "/x", "rows": 3}}
    out = capsys.readouterr().out
    assert "START read parquet" in out and "DONE  read parquet" in out and '"rows": 3' in out


def test_step_reports_failure_and_reraises(capsys):
    metrics = {}
    with pytest.raises(ValueError):
        with obs.step("validate contract", metrics):
            raise ValueError("drift")
    assert metrics == {}
    assert "FAILED validate contract" in capsys.readouterr().out


def test_load_run_logs_success_and_tags_commits(written):
    spark = FakeSpark()
    with obs.load_run(spark, "c", "ds", "volume_to_table", "42", "c.s.t",
                      step=obs.SRC_LND, sources={"/landing": None}) as record:
        record.update(inserted_rows=5, target_version=7)
    assert [r["status"] for _, r in written] == ["RUNNING", "SUCCESS"]
    start = written[0][1]
    assert start.get("finished_at") is None and start.get("inserted_rows") is None
    table, row = written[-1]
    assert table == "c"
    assert row["status"] == "SUCCESS" and row["error"] is None
    assert (row["step"], row["sources"]) == ("src_lnd", {"/landing": None})
    assert (row["load_id"], row["loader"], row["target"], row["inserted_rows"]) == ("42", "volume_to_table", "c.s.t", 5)
    assert row["finished_at"] >= row["started_at"]
    assert spark.conf_values["spark.databricks.delta.commitInfo.userMetadata"] == "run_id=42"


def test_load_run_works_where_commit_metadata_is_not_allowed(written):
    spark = FakeSpark()

    def refuse(key, value):
        raise RuntimeError("CONFIG_NOT_AVAILABLE")

    spark.conf = SimpleNamespace(set=refuse)
    with obs.load_run(spark, "c", "ds", "loader", "1", "t", step=obs.LND_BRONZE):
        pass
    assert [r["status"] for _, r in written] == ["RUNNING", "SUCCESS"]


def test_load_run_logs_failure_and_reraises(written):
    with pytest.raises(RuntimeError):
        with obs.load_run(FakeSpark(), "c", "ds", "loader", "1", "t", step=obs.SRC_LND,
                          window_from="a", window_to="b"):
            raise RuntimeError("boom")
    assert [r["status"] for _, r in written] == ["RUNNING", "FAILED"]
    row = written[-1][1]
    assert row["status"] == "FAILED" and row["error"] == "RuntimeError: boom"
    assert (row["window_from"], row["window_to"]) == ("a", "b")


def test_load_run_requires_a_step(written):
    with pytest.raises(TypeError):
        with obs.load_run(FakeSpark(), "c", "ds", "loader", "1", "t"):
            pass


class LogSpark:
    """Records how write_load_log writes: appends and MERGE statements."""

    def __init__(self, exists=True):
        self.appended, self.queries, self.views = [], [], []
        self.catalog = SimpleNamespace(tableExists=lambda table: exists)

    def createDataFrame(self, rows, schema):
        writer = SimpleNamespace()
        writer.mode = lambda mode: writer
        writer.option = lambda key, value: writer
        writer.saveAsTable = lambda table: self.appended.append((table, rows[0]))
        return SimpleNamespace(write=writer, createOrReplaceTempView=self.views.append)

    def sql(self, query):
        self.queries.append(query)


def test_every_row_replaces_the_running_row_of_its_load():
    # RUNNING too: the __log_lnd_RUNNING task writes it before the loader, whose load_run then fills it in.
    for status in ("RUNNING", "SUCCESS"):
        spark = LogSpark()
        obs.write_load_log(spark, "c", {"dataset": "ds", "step": obs.SRC_LND, "load_id": "1", "status": status})
        assert spark.appended == [] and spark.views == ["_load_log_outcome"]
        query = " ".join(spark.queries[0].split())
        # The one load log of the catalog: no other table can be named.
        assert "MERGE INTO c.dbx_framework._load_log AS t" in query
        assert "t.load_id = s.load_id AND t.status = 'RUNNING'" in query
        assert "WHEN MATCHED THEN UPDATE SET *" in query and "WHEN NOT MATCHED THEN INSERT *" in query


def test_without_insert_only_a_running_row_is_replaced():
    spark = LogSpark()
    obs.write_load_log(spark, "c", {"dataset": "ds", "status": "SUCCESS"}, insert=False)
    query = " ".join(spark.queries[0].split())
    assert "WHEN MATCHED THEN UPDATE SET *" in query and "NOT MATCHED" not in query


def test_a_missing_log_table_is_created_by_the_first_row():
    spark = LogSpark(exists=False)
    obs.write_load_log(spark, "c", {"dataset": "ds", "status": "FAILED"})
    assert [t for t, _ in spark.appended] == ["c.dbx_framework._load_log"] and spark.queries == []
    spark = LogSpark(exists=False)
    obs.write_load_log(spark, "c", {"dataset": "ds", "status": "FAILED"}, insert=False)
    assert spark.appended == [] and spark.queries == []


def test_latest_loads_take_the_last_success_per_dataset(spark, tmp_path):
    from datetime import datetime

    def row(dataset, load_id, minute, status="SUCCESS"):
        values = {"dataset": dataset, "load_id": load_id, "status": status,
                  "finished_at": datetime(2026, 1, 1, 0, minute)}
        return tuple(values.get(f.split()[0]) for f in obs.LOG_SCHEMA.split(", "))

    rows = [row("a", "1", 0), row("a", "2", 5), row("a", "3", 9, status="FAILED"), row("b", "7", 1)]
    table = "spark_catalog.dbx_framework._load_log"
    spark.sql("CREATE DATABASE IF NOT EXISTS spark_catalog.dbx_framework")
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    (spark.createDataFrame(rows, obs.LOG_SCHEMA).write.format("parquet")
     .option("path", (tmp_path / "load_log").as_posix()).saveAsTable(table))
    try:
        assert obs.latest_loads(spark, "spark_catalog", ["a", "b", "c"]) == {"a": "2", "b": "7", "c": None}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_row_metrics_keep_only_row_counts():
    assert obs._row_metrics({"numOutputRows": "10", "numFiles": "2", "executionTimeMs": "5"}) == {"numOutputRows": 10}
    assert obs._row_metrics(None) == {}


def test_history_chunk_labels():
    pytest.importorskip("pyspark")
    from dbx_framework.loads.snowflake_to_table_history import chunk_label

    assert chunk_label("2026-01-01 00:00:00.000", "2026-01-08 00:00:00.000") == (
        "window (2026-01-01 00:00:00.000, 2026-01-08 00:00:00.000]"
    )



def test_notebook_dataset_is_schema_and_object_of_the_path():
    assert obs.notebook_dataset("/Workspace/b/files/catalog/03_silver/silver_x/s__t/s__t.py") == "silver_x.s__t"
    assert obs.notebook_dataset("catalog/03_silver/silver_sales/customer/customer") == "silver_sales.customer"
    for wrong in ("catalog/03_silver/silver_x/s__t/other.py", "catalog/silver_x/s__t/s__t.py"):
        with pytest.raises(ValueError, match="is not catalog/<layer>/<schema>"):
            obs.notebook_dataset(wrong)


def test_notebook_record_accepts_notebook_steps_only():
    notebook = "/w/catalog/03_silver/silver_x/s__t/s__t.py"
    record = obs.notebook_record(notebook, obs.LND_BRONZE, "main", "42")
    assert (record["dataset"], record["target"], record["load_id"]) == ("silver_x.s__t", "main.silver_x.s__t", "42")
    with pytest.raises(ValueError, match="is not a notebook step"):
        obs.notebook_record(notebook, "unknown_step", "main", "42")


def test_shared_notebook_record_takes_the_dataset_of_its_entity():
    shared = "/w/catalog/03_silver/silver_x/silver_x__s.py"
    record = obs.notebook_record(shared, obs.LND_BRONZE, "main", "42", "silver_x.s__t")
    assert (record["dataset"], record["target"]) == ("silver_x.s__t", "main.silver_x.s__t")
    with pytest.raises(ValueError, match="is not catalog/<layer>/<schema>"):
        obs.notebook_record(shared, obs.LND_BRONZE, "main", "42")
