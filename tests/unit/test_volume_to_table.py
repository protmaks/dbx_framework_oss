"""Tests for the Auto Loader flow Volume -> Landing and its landing layout."""
from datetime import datetime, timezone
from unittest import mock

import pytest


pytest.importorskip("pyspark")

from dbx_framework import observability  # noqa: E402
from dbx_framework.loads import snowflake_to_volume, volume_to_table  # noqa: E402
from dbx_framework.loads.snowflake_to_volume import landing_partition  # noqa: E402
from dbx_framework.loads.volume_to_table import autoloader_options, file_log_rows  # noqa: E402


def test_landing_partition_is_utc_date_hour_and_run():
    now = datetime(2026, 10, 8, 7, 45, tzinfo=timezone.utc)
    assert landing_partition("/Volumes/c/lnd_demo/snowflake/shop/orders/", "42", now) == (
        "/Volumes/c/lnd_demo/snowflake/shop/orders/ingestion_date=2026-10-08/hour=07/run_id=42"
    )


def test_a_snowflake_table_lands_as_parquet_and_a_retry_starts_clean(spark, all_plugins, tmp_path, monkeypatch):
    queries, logged = [], []

    def read(query):
        queries.append(query)
        return spark.createDataFrame([("O-1", 1), ("O-2", None)], "ORDER_ID string, AMOUNT long")

    connect = mock.Mock(return_value=read)
    monkeypatch.setattr(snowflake_to_volume, "connect_source", connect)
    monkeypatch.setattr(observability, "write_load_log", lambda spark, catalog, record: logged.append(dict(record)))
    connector = all_plugins / "config" / "dev" / "connectors" / "snowflake_spark.json"
    for _ in range(2):  # the second one is a retried task of the same run
        snowflake_to_volume.run(spark, connector, "SHOP.ORDERS", str(tmp_path / "landing"), "42", "c")

    connect.assert_called_with("snowflake", spark, connector)
    assert queries == ["SELECT * FROM SHOP.ORDERS"] * 2
    [folder] = (tmp_path / "landing").glob("ingestion_date=*/hour=*/run_id=42")
    assert sorted(map(tuple, spark.read.parquet(str(folder)).collect())) == [("O-1", 1), ("O-2", None)]
    last = logged[-1]
    assert (last["status"], last["inserted_rows"], last["target"]) == ("SUCCESS", 2, str(folder))
    assert (last["dataset"], last["sources"]) == ("SHOP.ORDERS", {"DEMODB.SHOP.ORDERS": None})


def test_an_unsafe_table_name_is_rejected_before_connecting(monkeypatch):
    connect = mock.Mock()
    monkeypatch.setattr(snowflake_to_volume, "connect_source", connect)
    with pytest.raises(ValueError, match="Unsafe identifier"):
        snowflake_to_volume.run(None, "c.json", "S.T; DROP TABLE X", "/landing", "42", "c")
    connect.assert_not_called()


def test_autoloader_options_keep_schema_with_checkpoint_and_allow_overrides():
    options = autoloader_options("parquet", "/Volumes/c/s/checkpoints/x_lnd", {"cloudFiles.maxFilesPerTrigger": "100"})
    assert options["cloudFiles.format"] == "parquet"
    assert options["cloudFiles.schemaLocation"] == "/Volumes/c/s/checkpoints/x_lnd"
    assert options["cloudFiles.schemaEvolutionMode"] == "failOnNewColumns"
    assert options["cloudFiles.partitionColumns"] == "ingestion_date,hour"
    assert options["pathGlobFilter"] == "*.parquet"
    assert options["cloudFiles.maxFilesPerTrigger"] == "100"


@pytest.mark.parametrize("cache", [True, False])
def test_a_batch_is_written_with_and_without_a_cache(monkeypatch, cache):
    monkeypatch.setattr(volume_to_table, "file_log_rows", lambda batch, *args: batch)
    batch = mock.MagicMock()
    batch.isEmpty.return_value = False
    if not cache:  # serverless
        batch.persist.side_effect = RuntimeError("[NOT_SUPPORTED_WITH_SERVERLESS] PERSIST TABLE")
    volume_to_table.append_batch(batch, 0, "lnd_demo.x", "c.lnd_demo.x", "c.f.log")
    save = batch.write.format.return_value.mode.return_value.option.return_value.option.return_value.saveAsTable
    assert [call.args[0] for call in save.call_args_list] == ["c.lnd_demo.x", "c.f.log"]
    assert batch.unpersist.called is cache


def test_file_log_has_one_row_per_file(spark):
    loaded_at = datetime(2026, 10, 8, 7, 50)
    batch = spark.createDataFrame(
        [
            ("P-1", "/v/a.parquet", 10, loaded_at, "2026-10-08", 7, "42", loaded_at),
            ("P-2", "/v/a.parquet", 10, loaded_at, "2026-10-08", 7, "42", loaded_at),
            ("P-3", "/v/b.parquet", 20, loaded_at, "2026-10-08", 7, "42", loaded_at),
        ],
        "store_id string, _source_file string, _source_file_size long, _source_file_modified_at timestamp, "
        "_ingestion_date string, _ingestion_hour int, _load_id string, _loaded_at timestamp",
    )

    rows = {r["file_path"]: r for r in file_log_rows(batch, "lnd_demo.x", "c.lnd_demo.x", 3).collect()}

    assert {path: r["row_count"] for path, r in rows.items()} == {"/v/a.parquet": 2, "/v/b.parquet": 1}
    assert {(r["dataset"], r["target"], r["load_id"], r["batch_id"]) for r in rows.values()} == {
        ("lnd_demo.x", "c.lnd_demo.x", "42", 3)
    }
