"""Landing load types and load modes: config keys, loader queries and rows, DQ plan and inputs."""
from datetime import datetime, timedelta, timezone
import json

import pytest

pytest.importorskip("pyspark")

from dbx_framework.config.configs import load_load_config  # noqa: E402
from dbx_framework.dq import inputs, source_queries as sq  # noqa: E402
from dbx_framework.dq.dqx import rules  # noqa: E402
from dbx_framework.loads import snowflake_to_table_history as loader  # noqa: E402
from tests.unit.test_bronze_dq import BOUNDARY  # noqa: E402


WINDOW = {"initial_from": "1900-01-01 00:00:00.000", "lag_minutes": 0, "overlap_minutes": 0}
COMMON = {
    "loader": "snowflake_to_table_history", "source_table": "S.T", "target_table": "lnd_x.s__t",
    "dataset": "lnd_x.s__t", "source_timezone": "UTC",
    "business_keys": ["id", "part"],
    "ignore_changes_in": [],
}
DELTA = {**COMMON, **WINDOW, "load_type": "delta", "version_key": "v", "version_start": "st", "version_end": "en",
         "version_open_end": "9999-01-01 00:00:00.000"}
APPEND = {**COMMON, **WINDOW, "load_type": "append", "version_start": "st"}
FULL_RELOAD = {**COMMON, "load_type": "full_reload"}
T = datetime(2026, 1, 5, tzinfo=timezone.utc)


def write(tmp_path, config):
    path = tmp_path / "s__t.json"
    path.write_text(json.dumps(config))
    return str(path)


@pytest.mark.parametrize("config", [DELTA, APPEND, FULL_RELOAD, {**APPEND, "chunk_days": 7},
                                    {**DELTA, "version_key": ["id", "st", "v"]}],
                         ids=["delta", "append", "full_reload", "append_chunks", "delta_composite_key"])
def test_each_load_type_needs_only_its_keys(tmp_path, config):
    assert load_load_config(write(tmp_path, config), "lnd")["load_type"] == config["load_type"]


@pytest.mark.parametrize("config, message", [
    ({**COMMON, **WINDOW}, "load_type"),
    ({**DELTA, "load_type": "cdc"}, "one of"),
    ({k: v for k, v in DELTA.items() if k != "version_end"}, "version_end"),
    ({k: v for k, v in APPEND.items() if k != "version_start"}, "version_start"),
    ({**APPEND, "version_key": "v"}, "version_key"),
    ({**DELTA, "version_key": []}, "version_key"),
    ({**FULL_RELOAD, "version_start": "st"}, "version_start"),
    ({**FULL_RELOAD, **WINDOW}, "initial_from"),
    ({**FULL_RELOAD, "chunk_days": 7}, "chunk_days"),
    ({**DELTA, "casts": {"id": "bigint"}}, "Bronze config"),
])
def test_config_rejects_missing_and_foreign_keys(tmp_path, config, message):
    with pytest.raises(ValueError, match=message):
        load_load_config(write(tmp_path, config), "lnd")


def test_full_reload_can_keep_source_version_columns(tmp_path):
    config = {**FULL_RELOAD, **{key: DELTA[key] for key in ("version_key", "version_start", "version_end",
                                                             "version_open_end")}}
    assert load_load_config(write(tmp_path, config), "lnd")["load_type"] == "full_reload"
    with pytest.raises(ValueError, match="missing keys"):
        load_load_config(write(tmp_path, {**FULL_RELOAD, "version_key": "v"}), "lnd")


def test_window_queries_read_the_version_columns_of_the_config():
    lower, upper = "2026-01-01 00:00:00.000", "2026-01-02 00:00:00.000"
    # delta: versions started in the window and versions the source closed in it, to update them in Landing.
    delta = loader.versions_query("S.T", DELTA, lower, upper)
    assert "(ST > TO_TIMESTAMP_NTZ('2026-01-01" in delta and ") OR (EN > TO_TIMESTAMP_NTZ('2026-01-01" in delta
    assert "EN" not in loader.versions_query("S.T", APPEND, lower, upper)
    assert "MIN(ST)" in loader.first_event_query("S.T", "st", lower)
    assert loader.versions_query("S.T", {**FULL_RELOAD, "version_key": "v", "version_start": "st",
                                         "version_end": "en", "version_open_end": "9999"}, lower, upper) == \
        "SELECT * FROM S.T"


def bronze_dq(lnd):
    """The Bronze DQ config of a Landing config (inputs.dq_config)."""
    return inputs.dq_config(lnd, {"target_table": "bronze_x.s__t", "business_keys": lnd["business_keys"],
                                  "casts": {}})


def test_versioned_full_reload_dq_counts_and_validates_source_versions():
    versioned = {**FULL_RELOAD, **{key: DELTA[key] for key in ("version_key", "version_start", "version_end",
                                                                "version_open_end")}}
    assert "COUNT(DISTINCT V)" in sq.stats_query(versioned, BOUNDARY, BOUNDARY)
    assert "DUPLICATE_VERSIONS" in sq.stats_query(versioned, BOUNDARY, BOUNDARY)
    inputs.validate(bronze_dq(versioned))
    # Bronze is built the same way from both versioned load types, so it is checked the same way.
    assert rules.checks(bronze_dq(versioned)) == rules.checks(bronze_dq(DELTA))
    assert {rule["name"] for rule in rules.checks(bronze_dq(versioned))["source"]} >= {
        "source_null_version_key", "source_null_version_start", "source_duplicate_versions",
        "source_inverted_interval", "source_zero_length_versions",
    }


@pytest.mark.parametrize("lnd", [APPEND, FULL_RELOAD], ids=["append", "full_reload"])
def test_bronze_dq_needs_source_versions(lnd):
    # Bronze SCD2 is built from versions (scd2.versions_sql): without them there is no Bronze to compare.
    with pytest.raises(ValueError, match="versioned Landing"):
        inputs.validate(bronze_dq(lnd))


LND_SCHEMA = "id string, part string, amount long, _dbx_event_type string, _dbx_event_time timestamp"


def test_snapshot_rows_share_one_event_time(spark):
    from pyspark.sql import functions as F

    snapshot = spark.createDataFrame([("a", None, 1), ("b", "p", 2)], "ID string, PART string, AMOUNT long")
    out = loader.lnd_rows(snapshot, FULL_RELOAD, "42", F.lit("2026-01-05 00:00:00.000"))
    rows = out.select("id", "_dbx_event_type", F.col("_dbx_event_time").cast("string").alias("at")).collect()
    assert {(r["id"], r["_dbx_event_type"], r["at"]) for r in rows} == \
        {("a", "UPSERT", "2026-01-05 00:00:00"), ("b", "UPSERT", "2026-01-05 00:00:00")}


def test_snapshot_deletes_the_keys_the_previous_snapshot_lost(spark, tmp_path):
    from pyspark.sql import functions as F

    table = "snapshot_deletes_test"
    previous, before = "2026-01-04 00:00:00.000", datetime(2026, 1, 3, tzinfo=timezone.utc)
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    spark.createDataFrame([
        ("c", "p", 3, "UPSERT", before),                              # gone before the previous snapshot
        ("a", None, 1, "UPSERT", datetime(2026, 1, 4, tzinfo=timezone.utc)),
        ("b", None, 2, "UPSERT", datetime(2026, 1, 4, tzinfo=timezone.utc)),
    ], LND_SCHEMA).write.format("parquet").option("path", (tmp_path / "t").as_posix()).saveAsTable(table)
    try:
        now = spark.createDataFrame([("a", None, 5)], "id string, part string, amount long").select(
            "*", F.lit("UPSERT").alias("_dbx_event_type"), F.lit(T).alias("_dbx_event_time"))
        deletes = loader.snapshot_deletes(spark, table, now, ["id", "part"], previous, "2026-01-05 00:00:00.000", "9")
        rows = [r.asDict() for r in deletes.collect()]
        assert [(r["id"], r["part"], r["amount"], r["_dbx_event_type"], r["_dbx_load_id"]) for r in rows] == \
            [("b", None, None, "DELETE", "9")]  # a: NULL part matched null-safely; c: not in the previous snapshot
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {table}")


def test_versioned_snapshot_counts_removed_versions_closed_ones_included(spark):
    # Landing is overwritten with the source as it is now; the versions it lost (an old closed one too) are only counted:
    # Bronze finds them by comparing with its history.
    config = {
        **FULL_RELOAD, "business_keys": ["id"], "version_key": ["id", "st"], "version_start": "st",
        "version_end": "en", "version_open_end": "2100-12-31 00:00:00.000",
    }
    schema = "id string, amount long, st timestamp, en timestamp, _dbx_event_type string"
    previous = spark.createDataFrame([
        ("a", 1, datetime(2026, 1, 1), datetime(2026, 1, 2), "UPSERT"),   # closed, removed in the source
        ("a", 2, datetime(2026, 1, 2), datetime(2100, 12, 31), "UPSERT"),
        ("b", 3, datetime(2026, 1, 1), datetime(2100, 12, 31), "UPSERT"),  # open, removed in the source
        ("c", None, datetime(2026, 1, 1), datetime(2100, 12, 31), "DELETE"),
    ], schema)
    now = spark.createDataFrame([("a", 2, datetime(2026, 1, 2), datetime(2100, 12, 31), "UPSERT")], schema)

    removed = loader.removed_versions(previous, now, config)

    assert sorted((r["id"], r["amount"]) for r in removed.collect()) == [("a", 1), ("b", 3)]
