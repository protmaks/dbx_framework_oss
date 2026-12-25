"""The Snowflake -> Landing history loader: the window and its chunks, the source query, the MERGE and new columns."""
from datetime import datetime
import json
import re
import time
from unittest import mock

import pytest

pytest.importorskip("pyspark")

from dbx_framework.config.configs import layer_table_name, load_load_config  # noqa: E402
from dbx_framework.loads import snowflake_to_table_history as loader  # noqa: E402


CONFIG = {
    "loader": "snowflake_to_table_history", "load_type": "delta", "source_table": "SHOP.ORDERS_HIST",
    "target_table": "lnd_demo.shop__orders_hist", "dataset": "lnd_demo.shop__orders_hist", "source_timezone": "UTC",
    "business_keys": ["order_id", "region"], "ignore_changes_in": ["batch_id"], "version_key": "row_id",
    "version_start": "valid_from", "version_end": "valid_to", "version_open_end": "9999-01-01 00:00:00.000",
    "initial_from": "1900-01-01 00:00:00.000", "lag_minutes": 0, "overlap_minutes": 0,
}


def test_the_lnd_table_is_named_by_the_source_schema_and_table(tmp_path):
    assert layer_table_name("SHOP.ORDERS_HIST") == "shop__orders_hist"
    path = tmp_path / "shop__orders_hist.json"
    path.write_text(json.dumps(CONFIG), encoding="utf-8")
    assert load_load_config(str(path), "lnd")["target_table"] == "lnd_demo.shop__orders_hist"
    path.write_text(json.dumps({**CONFIG, "target_table": "lnd_demo.orders_hist"}), encoding="utf-8")
    with pytest.raises(ValueError, match="shop__orders_hist"):
        load_load_config(str(path), "lnd")


def test_unsafe_inputs_are_rejected():
    with pytest.raises(ValueError):
        loader.check_identifier("T; DROP TABLE x")
    with pytest.raises(ValueError):
        loader.now_query("UTC'--", 30)


# ---------- the window ----------

def test_window_chunks_cover_the_window_without_gaps():
    chunks = loader.window_chunks("1900-01-01 00:00:00.000", "2024-02-20 10:00:00.000", 7, "2024-02-02 01:30:00.000")
    assert chunks == [
        ("1900-01-01 00:00:00.000", "2024-02-09 00:00:00.000"),  # first chunk keeps lower, starts at the first day
        ("2024-02-09 00:00:00.000", "2024-02-16 00:00:00.000"),
        ("2024-02-16 00:00:00.000", "2024-02-20 10:00:00.000"),  # last chunk ends at upper
    ]


def test_a_short_window_or_no_chunking_is_one_chunk():
    window = ("2026-10-05 09:30:00.000", "2026-10-05 10:00:00.000")
    assert loader.window_chunks(*window, 7, "2026-10-05 09:45:00.000") == [window]
    assert loader.window_chunks(*window, None) == [window]
    assert loader.window_chunks(*window, 7, None) == [window]  # no new versions: deletes may still be there


def test_shift_keeps_the_millisecond_format():
    assert loader.shift_ts("2026-10-05 10:00:00.123", minutes=-30) == "2026-10-05 09:30:00.123"
    assert loader.shift_ts("2026-10-05 10:00:00.123", milliseconds=1) == "2026-10-05 10:00:00.124"


def test_the_source_query_is_open_closed_and_keeps_one_row_per_version_key():
    query = loader.versions_query("T", CONFIG, "2026-10-05 10:00:00.000", "2026-10-05 11:00:00.000")
    for column in ("VALID_FROM", "VALID_TO"):
        assert f"{column} > " in query and f"{column} <= " in query
    assert query.endswith(
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY ROW_ID ORDER BY VALID_TO DESC NULLS LAST) = 1")
    composite = loader.versions_query("T", {**CONFIG, "version_key": ["order_id", "valid_from"]},
                                      "2026-10-05 10:00:00.000", "2026-10-05 11:00:00.000")
    assert "PARTITION BY ORDER_ID, VALID_FROM ORDER BY" in composite


def test_the_event_window_is_one_event_type_and_open_closed():
    window = loader.event_window("DELETE", "2026-01-01 00:00:00.001", "2026-01-31 00:00:00.001", "t")
    assert window.startswith("t._dbx_event_type = 'DELETE' ")
    assert "t._dbx_event_time > CAST('2026-01-01 00:00:00.001' AS TIMESTAMP)" in window
    assert "t._dbx_event_time <= CAST('2026-01-31 00:00:00.001' AS TIMESTAMP)" in window


# ---------- the MERGE ----------

def test_the_merge_compares_the_key_and_the_columns_null_safe():
    assert loader.same_key(["a", "b"]) == "t.`a` <=> s.`a` AND t.`b` <=> s.`b`"
    # A version is updated only when a column changed.
    assert loader.changed(["a", "b"]) == "NOT (t.`a` <=> s.`a` AND t.`b` <=> s.`b`)"


@pytest.fixture(params=["UTC", "Asia/Tokyo", "America/New_York"])
def machine_timezone(request):
    """The time zone of the machine; the Spark session stays in UTC, as the loader sets it."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("TZ", request.param)
        time.tzset()
        yield request.param
    time.tzset()


def test_merge_reads_lnd_from_the_first_start_in_any_time_zone_of_the_machine(spark, machine_timezone):
    """A later bound would hide versions Landing has, and the MERGE would insert them again."""
    rows = spark.createDataFrame([("a", datetime(2026, 1, 2)), ("b", datetime(2026, 1, 1, 10, 30, 0, 123456))],
                                 "v string, _dbx_event_time timestamp")
    merge = mock.MagicMock()
    loader.merge_part(merge, "lnd_x.s__t", rows, ["v"], "recent", False)
    [bound] = re.findall(r"t\._dbx_event_time >= (CAST\('.+?' AS TIMESTAMP\))", merge.sql.call_args.args[0])
    assert rows.where(f"_dbx_event_time = {bound}").count() == 1
    assert rows.where(f"_dbx_event_time < {bound}").count() == 0


def test_merge_takes_only_versions_lnd_lacks_or_holds_with_another_end(spark, machine_timezone):
    columns = "v string, part string, _dbx_event_time timestamp, en timestamp"
    spark.createDataFrame([
        ("same", None, datetime(2026, 1, 1), datetime(2026, 1, 5)),
        ("closed", "x", datetime(2026, 1, 2), datetime(9999, 1, 1)),
        ("before_range", "x", datetime(2025, 12, 1), datetime(2026, 1, 5)),
    ], columns).createOrReplaceTempView("lnd_changed_versions")
    rows = spark.createDataFrame([
        ("same", None, datetime(2026, 1, 1), datetime(2026, 1, 5)),  # NULL key part equal: skipped
        ("closed", "x", datetime(2026, 1, 2), datetime(2026, 1, 5)),  # the source closed it: merged
        ("missing", "x", datetime(2026, 1, 3), datetime(2026, 1, 5)),  # not in Landing: merged
        ("before_range", "x", None, datetime(2026, 1, 5)),  # no start, outside the range: merged
    ], columns)
    found = loader.changed_versions(spark, "lnd_changed_versions", rows, ["v", "part"], "en")
    assert sorted(r.v for r in found.collect()) == ["before_range", "closed", "missing"]


# ---------- the columns ----------

def test_schema_changes_split_added_missing_and_retyped():
    from pyspark.sql.types import LongType, StringType, StructField

    table = [StructField("a", StringType()), StructField("gone", StringType()), StructField("n", LongType())]
    batch = [StructField("A", StringType()), StructField("new", LongType()), StructField("n", StringType())]
    added, missing, retyped = loader.schema_changes(batch, table)
    assert [f.name for f in added] == ["new"]
    assert [f.name for f in missing] == ["gone"]
    assert retyped == ["n: bigint -> string"]


def test_evolve_lnd_adds_new_columns_and_fills_dropped_ones(spark, tmp_path):
    table = "evolve_lnd_test"
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.sql(f"CREATE TABLE {table} (id string, gone bigint) USING parquet LOCATION '{(tmp_path / 't').as_posix()}'")
    rows = spark.createDataFrame([("a", "x")], "id string, new string")
    try:
        out = loader.evolve_lnd(spark, table, rows)
        assert set(spark.table(table).columns) == {"id", "gone", "new"}
        assert out.collect()[0].asDict() == {"id": "a", "new": "x", "gone": None}
        with pytest.raises(ValueError, match="Type drift"):
            loader.evolve_lnd(spark, table, spark.createDataFrame([("a", "1")], "id string, gone string"))
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_lnd_rows_mirror_the_source_versions(spark):
    versions = spark.createDataFrame([
        ("O-1", None, "NEW", "B-1", "r1", "2026-09-26 01:00:00.123", "2026-09-27 01:00:00.000"),
        ("O-1", None, "NEW", "B-2", "r2", "2026-09-27 01:00:00.000", "9999-01-01 00:00:00.000"),
    ], "ORDER_ID string, REGION string, STATUS string, BATCH_ID string, ROW_ID string, VALID_FROM string, "
       "VALID_TO string")
    out = loader.lnd_rows(versions, CONFIG, "42")
    first, second = (row.asDict() for row in out.selectExpr("*", "string(_dbx_event_time) AS started")
                     .orderBy("row_id").collect())
    # The end comes from the source and is updated by the MERGE when the source closes the version.
    assert (first["valid_from"], first["valid_to"]) == ("2026-09-26 01:00:00.123", "2026-09-27 01:00:00.000")
    assert (first["started"], first["_dbx_event_type"], first["_dbx_load_id"]) == (
        "2026-09-26 01:00:00.123", "UPSERT", "42")
    # A change of a column in ignore_changes_in is a version of the source too.
    assert (first["batch_id"], second["batch_id"], second["status"]) == ("B-1", "B-2", "NEW")
    # The source columns and the technical ones, no more: Bronze computes the key hash, DQ runs in dbx_framework/dq.
    assert out.columns == ["order_id", "region", "status", "batch_id", "row_id", "valid_from", "valid_to",
                           "_dbx_event_type", "_dbx_event_time", "_dbx_load_id", "_dbx_loaded_at"]


# ---------- a run and the state of its Landing table ----------

@pytest.fixture
def run_load(tmp_path, monkeypatch):
    """run_load(problem, **arguments) runs the loader without Spark and Snowflake; .calls are its mocked steps."""
    path = tmp_path / "shop__orders_hist.json"
    calls = mock.MagicMock()
    calls.read.return_value.first.return_value = ["2026-01-03 00:00:00.000"]
    calls.connect_source.return_value = calls.read
    calls.read_boundary.return_value = "2026-01-02 00:00:00.000"
    calls.recover_boundary.return_value = (None, "nothing to recover")
    calls.table_id.return_value, calls.table_version.return_value = "id-1", 7
    for name in ("connect_source", "target_problem", "read_boundary", "recover_boundary", "backfill", "reset",
                 "load_chunk", "confirm_window", "load_run", "run_versioned_snapshot", "table_id", "table_version",
                 "table_rows"):
        monkeypatch.setattr(loader, name, getattr(calls, name))

    # The keys of CONFIG (delta) another load_type does not take.
    foreign = {"delta": (), "append": ("version_key", "version_end", "version_open_end"),
               "full_reload": ("initial_from", "lag_minutes", "overlap_minutes")}

    def run(problem, exists=True, load_type="delta", **arguments):
        config = {k: v for k, v in CONFIG.items() if k not in foreign[load_type]}
        path.write_text(json.dumps({**config, "load_type": load_type}), encoding="utf-8")
        calls.target_problem.return_value = problem
        spark = mock.MagicMock()
        spark.catalog.tableExists.return_value = exists
        loader.run(spark, {}, str(path), "c", "42", **arguments)

    run.calls = calls
    return run


def test_a_run_stops_before_it_reads_when_lnd_lost_its_content(run_load):
    with pytest.raises(ValueError, match="created again.*--backfill-from.*1900-01-01"):
        run_load("the table was created again")
    for step in ("read", "backfill", "load_chunk", "confirm_window"):
        getattr(run_load.calls, step).assert_not_called()


def test_a_backfill_loads_a_lnd_table_that_lost_its_content(run_load, capsys):
    run_load("the table was created again", backfill_from="2020-01-01 00:00:00.000")
    assert run_load.calls.backfill.call_args.args[3] == "2020-01-01 00:00:00.000"
    run_load.calls.load_chunk.assert_called_once()
    assert "WARNING c.lnd_demo.shop__orders_hist: the table was created again" in capsys.readouterr().out


@pytest.mark.parametrize("load_type", ["delta", "append"])
def test_a_missing_lnd_table_never_resets_the_watermark_of_a_window(run_load, load_type):
    with pytest.raises(ValueError, match="the table is gone.*--backfill-from"):
        run_load("the table is gone", exists=False, load_type=load_type)
    for step in ("reset", "read", "backfill", "load_chunk", "confirm_window"):
        getattr(run_load.calls, step).assert_not_called()


def test_the_first_load_starts_from_initial_from(run_load):
    run_load.calls.read_boundary.return_value = None
    run_load(None, exists=False)
    assert run_load.calls.load_chunk.call_args.args[5:7] == ("1900-01-01 00:00:00.000", "2026-01-03 00:00:00.000")
    run_load.calls.reset.assert_not_called()


def test_a_lost_watermark_is_recovered_and_the_window_starts_there(run_load, capsys):
    run_load.calls.read_boundary.return_value = None
    run_load.calls.recover_boundary.return_value = ("2026-01-01 12:00:00.000", "_load_log, last successful load 41")
    run_load(None)
    assert run_load.calls.recover_boundary.call_args.args[1:] == (
        "c", "c.dbx_framework._load_watermark", "c.lnd_demo.shop__orders_hist", "src_lnd")
    assert run_load.calls.load_chunk.call_args.args[5:7] == ("2026-01-01 12:00:00.000", "2026-01-03 00:00:00.000")
    assert "its watermark is lost, continuing from 2026-01-01 12:00:00.000" in capsys.readouterr().out


def test_the_log_is_not_read_while_the_watermark_is_there(run_load):
    run_load(None)
    run_load.calls.recover_boundary.assert_not_called()


def test_a_full_reload_loads_a_missing_lnd_table_again_with_a_warning(run_load, capsys):
    run_load("the table is gone", exists=False, load_type="full_reload")
    run_load.calls.reset.assert_called_once()
    run_load.calls.run_versioned_snapshot.assert_called_once()
    assert "WARNING c.lnd_demo.shop__orders_hist: the table is gone; watermark reset" in capsys.readouterr().out


def test_a_full_reload_of_an_existing_lnd_table_keeps_its_watermark(run_load):
    run_load(None, load_type="full_reload")
    run_load.calls.reset.assert_not_called()
    run_load.calls.run_versioned_snapshot.assert_called_once()


def test_a_run_ties_the_watermark_to_its_lnd_table(run_load):
    run_load(None)
    assert run_load.calls.confirm_window.call_args.args[1:] == (
        "c.dbx_framework._load_watermark", "c.lnd_demo.shop__orders_hist", "2026-01-03 00:00:00.000", "42", "id-1", 7)
