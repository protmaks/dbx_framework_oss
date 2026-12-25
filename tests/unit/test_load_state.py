"""State transitions must stay independent from the append-only load log."""
from datetime import datetime
from types import SimpleNamespace

import pytest

from dbx_framework import load_state
from dbx_framework.observability import LOG_SCHEMA


class Row(dict):
    def __getitem__(self, key):
        return super().__getitem__(key)


class Spark:
    def __init__(self, row=None, exists=True):
        self.row = row
        self.queries = []
        self.catalog = SimpleNamespace(tableExists=lambda table: exists)

    def sql(self, query):
        self.queries.append(query)
        return self

    def first(self):
        return self.row


def test_read_boundary_uses_state_table_not_observability_log():
    spark = Spark(Row(watermark="2026-01-02 03:04:05.006"))
    assert load_state.read_boundary(spark, "c.dbx_framework._load_watermark", "c.lnd.x") == "2026-01-02 03:04:05.006"
    assert "_load_watermark" in spark.queries[0]
    assert "_load_log" not in spark.queries[0]


def test_confirm_window_only_moves_watermark_forward():
    spark = Spark()
    load_state.confirm_window(spark, "c.dbx_framework._load_watermark", "c.lnd.x", "2026-01-02 00:00:00.000", "42")
    sql = spark.queries[0]
    assert "MERGE INTO c.dbx_framework._load_watermark" in sql
    assert "state.watermark < success.watermark" in sql


def test_backfill_is_an_explicit_rewind():
    spark = Spark()
    load_state.backfill(spark, "c.dbx_framework._load_watermark", "c.lnd.x", "2020-01-01 00:00:00.000", "42")
    sql = spark.queries[0]
    assert "UPDATE SET watermark = request.watermark" in sql


def test_reset_clears_watermark_but_keeps_the_row():
    spark = Spark()
    load_state.reset(spark, "c.dbx_framework._load_watermark", "c.lnd.x", "42")
    sql = spark.queries[0]
    assert "UPDATE c.dbx_framework._load_watermark" in sql
    assert "SET watermark = NULL" in sql
    assert "DELETE" not in sql


# ---------- the watermark and its target table ----------

STATE = "c.dbx_framework._load_watermark"


def problem(monkeypatch, state, found_id="id-1", operations=()):
    """target_problem for a state row, the id the table has now and the operations after the confirmed version."""
    asked = []

    def commits_after(spark, table, version):
        asked.append((table, version))
        return [{"version": version + n, "operation": name} for n, name in enumerate(operations, 1)]

    monkeypatch.setattr(load_state, "table_id", lambda spark, table: found_id)
    monkeypatch.setattr(load_state, "commits_after", commits_after)
    found = load_state.target_problem(Spark(state), STATE, "c.lnd.x")
    assert asked in ([], [("c.lnd.x", 7)])
    return found


BOUND = Row(watermark="2026-01-02 00:00:00.000", target_id="id-1", target_version=7)


def test_the_watermark_is_confirmed_with_the_id_and_version_of_its_table():
    spark = Spark()
    load_state.confirm_window(spark, STATE, "c.lnd.x", "2026-01-02 00:00:00.000", "42", "id-1", 7)
    sql = spark.queries[0]
    assert "CAST('id-1' AS STRING) AS target_id" in sql and "CAST(7 AS BIGINT) AS target_version" in sql
    assert "target_id = success.target_id" in sql and "target_version = success.target_version" in sql


def test_a_load_of_the_whole_source_does_not_tie_the_watermark_to_the_table():
    spark = Spark()
    load_state.confirm_window(spark, STATE, "c.lnd.x", "2026-01-02 00:00:00.000", "42")
    assert "CAST(NULL AS STRING) AS target_id" in spark.queries[0]
    assert "CAST(NULL AS BIGINT) AS target_version" in spark.queries[0]


def test_reset_and_backfill_drop_the_tie_to_the_table():
    spark = Spark()
    load_state.reset(spark, STATE, "c.lnd.x", "42")
    load_state.backfill(spark, STATE, "c.lnd.x", "2020-01-01 00:00:00.000", "42")
    assert all("target_id = NULL, target_version = NULL" in sql for sql in spark.queries)


@pytest.mark.parametrize("target_id", ["id-1", None], ids=["tied", "confirmed before the column existed"])
def test_a_table_that_is_gone_is_a_problem(target_id):
    state = Row(watermark="2026-01-02 00:00:00.000", target_id=target_id, target_version=None)
    found = load_state.target_problem(Spark(state, exists=False), STATE, "c.lnd.x")
    assert "gone" in found and "2026-01-02 00:00:00.000" in found and "UNDROP TABLE c.lnd.x" in found


@pytest.mark.parametrize("state", [None, Row(watermark=None, target_id=None, target_version=None)],
                         ids=["no row", "reset"])
def test_a_table_that_was_never_loaded_is_no_problem(state):
    assert load_state.target_problem(Spark(state, exists=False), STATE, "c.lnd.x") is None


# ---------- a lost watermark ----------

LND = "recovered_lnd"


def loaded(load_id, day, status="SUCCESS", window=(None, None), version=None, **other):
    """A _load_log row of a load of LND that ran from 01:00 to 02:00 of a day of January 2026."""
    return {"target": LND, "step": "src_lnd", "load_id": load_id, "status": status, "window_from": window[0],
            "window_to": window[1], "target_version": version, "started_at": datetime(2026, 1, day, 1),
            "finished_at": None if status == "RUNNING" else datetime(2026, 1, day, 2), **other}


FIRST = loaded("1", 1, window=("1900-01-01 00:00:00.000", "2026-01-01 00:00:00.000"), version=3)
LAST = loaded("2", 2, window=("2025-12-31 23:30:00.000", "2026-01-02 00:00:00.000"), version=5)


@pytest.fixture
def recover(spark, tmp_path, monkeypatch):
    """recover(log rows, ...) is recover_boundary with that _load_log; commits: (version, operation) of the history."""
    log_table = "spark_catalog.dbx_framework._load_log"
    spark.sql("CREATE DATABASE IF NOT EXISTS spark_catalog.dbx_framework")
    spark.sql(f"DROP TABLE IF EXISTS {log_table}")
    spark.range(1).createOrReplaceTempView(LND)

    def run(rows, state=(), created_at=datetime(2026, 1, 1, 1, 30), commits=((5, "MERGE"), (6, "OPTIMIZE"))):
        fields = [f.split()[0] for f in LOG_SCHEMA.split(", ")]
        (spark.createDataFrame([tuple(row.get(f) for f in fields) for row in rows], LOG_SCHEMA)
         .write.format("parquet").option("path", (tmp_path / "load_log").as_posix()).saveAsTable(log_table))
        spark.createDataFrame(list(state), "dataset string, watermark string").createOrReplaceTempView("lost_state")
        monkeypatch.setattr(load_state, "table_created_at", lambda spark, table: created_at)
        monkeypatch.setattr(load_state, "commits_after", lambda spark, table, version: [
            {"version": v, "operation": operation} for v, operation in commits if v > version])
        return load_state.recover_boundary(spark, "spark_catalog", "lost_state", LND, "src_lnd")

    yield run
    spark.sql(f"DROP TABLE IF EXISTS {log_table}")
    spark.catalog.dropTempView(LND)


def test_a_lost_watermark_is_the_end_of_the_last_successful_load(recover):
    others = [loaded("8", 9, window=("x", "2026-01-09 00:00:00.000"), version=9, target="another_lnd"),
              loaded("9", 9, window=("x", "2026-01-09 00:00:00.000"), version=9, step="lnd_bronze")]
    boundary, why = recover([FIRST, LAST, *others])
    assert boundary == "2026-01-02 00:00:00.000" and "load 2" in why


def test_a_backfill_that_failed_after_it_moves_the_watermark_back(recover):
    failed = loaded("3", 3, "FAILED", window=("2025-06-01 00:00:00.000", "2026-01-03 00:00:00.000"))
    assert recover([FIRST, LAST, failed])[0] == "2025-06-01 00:00:00.000"


def test_a_failed_window_after_the_last_success_does_not_move_it_forward(recover):
    failed = loaded("3", 3, "FAILED", window=("2026-01-02 12:00:00.000", "2026-01-03 00:00:00.000"))
    assert recover([FIRST, LAST, failed])[0] == "2026-01-02 00:00:00.000"


def test_loads_without_a_window_are_passed_over(recover):
    """A killed load, and the row the job writes before the loader starts."""
    assert recover([FIRST, LAST, loaded("3", 3, "FAILED"), loaded("4", 4, "RUNNING")])[0] == "2026-01-02 00:00:00.000"


@pytest.mark.parametrize("arguments, reason", [
    ({"rows": []}, "no successful load"),
    ({"rows": [loaded("3", 3, "FAILED", window=("a", "b"))]}, "no successful load"),
    ({"state": [(LND, None)]}, "reset"),
    ({"created_at": datetime(2026, 1, 2, 3)}, "created after"),
    ({"created_at": None}, "created after"),
    ({"commits": [(5, "MERGE"), (6, "RESTORE")]}, "RESTORE"),
    ({"commits": [(6, "OPTIMIZE")]}, "no longer has version 5"),
    ({"commits": []}, "no longer has version 5"),
], ids=["empty log", "never succeeded", "reset on purpose", "created again", "creation time unknown", "restored",
        "history cleaned", "older version"])
def test_a_log_that_may_not_describe_the_table_is_not_used(recover, arguments, reason):
    boundary, why = recover(**{"rows": [FIRST, LAST], **arguments})
    assert boundary is None and reason in why


def test_without_the_table_or_the_log_there_is_nothing_to_recover():
    boundary, why = load_state.recover_boundary(Spark(exists=False), "c", STATE, "c.lnd.x", "src_lnd")
    assert boundary is None and "does not exist" in why


def test_a_table_created_again_is_a_problem(monkeypatch):
    assert "created again" in problem(monkeypatch, BOUND, found_id="id-2")


@pytest.mark.parametrize("operation", [
    "RESTORE", "TRUNCATE", "CLONE", "REPLACE TABLE", "CREATE OR REPLACE TABLE", "CREATE OR REPLACE TABLE AS SELECT"])
def test_a_table_with_replaced_content_is_a_problem(monkeypatch, operation):
    found = problem(monkeypatch, BOUND, operations=["MERGE", operation, "OPTIMIZE"])
    assert operation in found and "version 9" in found and "version 7" in found


def test_the_commits_of_loads_and_maintenance_are_no_problem(monkeypatch):
    operations = ["WRITE", "MERGE", "OPTIMIZE", "VACUUM START", "VACUUM END", "ADD COLUMNS", "REPLACE COLUMNS",
                  "SET TBLPROPERTIES", "CLUSTER BY", "CHANGE COLUMN"]
    assert problem(monkeypatch, BOUND, operations=operations) is None


@pytest.mark.parametrize("state", [
    None,
    Row(watermark=None, target_id=None, target_version=None),
    Row(watermark="2026-01-02 00:00:00.000", target_id=None, target_version=None),
], ids=["no row", "reset", "confirmed before the column existed"])
def test_a_watermark_without_a_table_id_is_not_checked(monkeypatch, state):
    assert problem(monkeypatch, state, found_id="id-2", operations=["RESTORE"]) is None
