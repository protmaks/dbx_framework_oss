"""Tests for Bronze schema enforcement of file based flows."""
from contextlib import nullcontext
from datetime import date
from decimal import Decimal
import json
import os
import re
import subprocess
import sys
from unittest import mock

import pytest


pytest.importorskip("pyspark")

from pyspark import cloudpickle

from dbx_framework.loads import table_to_table as loader
from dbx_framework.loads.table_to_table import contract_schema, normalize_to_contract
from dbx_framework.loads.volume_to_table import LND_TECHNICAL

# Sample contract in dataset config form (not a production table contract).
CONTRACT = contract_schema([
    {"name": "store_id", "type": "string", "nullable": False},
    {"name": "as_of_date", "type": "date", "nullable": False},
    {"name": "currency", "type": "string"},
    {"name": "amount", "type": "decimal(20,6)", "nullable": True},
])


def test_contract_schema_builds_types_and_nullability():
    assert [(f.name, f.dataType.simpleString(), f.nullable) for f in CONTRACT.fields] == [
        ("store_id", "string", False),
        ("as_of_date", "date", False),
        ("currency", "string", True),
        ("amount", "decimal(20,6)", True),
    ]


def test_normalize_accepts_case_insensitive_columns_and_orders_contract(spark):
    source = spark.createDataFrame(
        [("P-1", "2026-01-31", "EUR", "12.345678")],
        ["STORE_ID", "AS_OF_DATE", "CURRENCY", "AMOUNT"],
    )

    result = normalize_to_contract(source, CONTRACT)

    assert result.columns == ["store_id", "as_of_date", "currency", "amount"]
    assert result.first().asDict() == {
        "store_id": "P-1",
        "as_of_date": date(2026, 1, 31),
        "currency": "EUR",
        "amount": Decimal("12.345678"),
    }


@pytest.mark.parametrize(
    ("columns", "message"),
    [
        (["store_id", "as_of_date", "currency"], "missing=['amount']"),
        (
            ["store_id", "as_of_date", "currency", "amount", "extra"],
            "unexpected=['extra']",
        ),
    ],
)
def test_normalize_rejects_schema_drift(spark, columns, message):
    source = spark.createDataFrame([tuple("x" for _ in columns)], columns)

    with pytest.raises(ValueError, match=re.escape(message)):
        normalize_to_contract(source, CONTRACT)


def test_normalize_rejects_required_null(spark):
    source = spark.createDataFrame(
        [(None, "2026-01-31", "EUR", "1.0")],
        "store_id string, as_of_date string, currency string, amount string",
    )

    with pytest.raises(ValueError, match="store_id contains NULL"):
        normalize_to_contract(source, CONTRACT)


def test_normalize_rejects_case_insensitive_duplicate_columns(spark):
    source = spark.createDataFrame(
        [("P-1", "p-1", "2026-01-31", "EUR", "1.0")],
        ["store_id", "STORE_ID", "as_of_date", "currency", "amount"],
    )

    with pytest.raises(ValueError, match="duplicate column names"):
        normalize_to_contract(source, CONTRACT)


def test_normalize_keeps_passthrough_columns_out_of_the_drift_check(spark):
    source = spark.createDataFrame(
        [("P-1", "2026-01-31", "EUR", "1.0", "/Volumes/c/s/v/f.parquet")],
        ["store_id", "as_of_date", "currency", "amount", "_source_file"],
    )

    result = normalize_to_contract(source, CONTRACT, passthrough=("_source_file",))

    assert result.columns == ["store_id", "as_of_date", "currency", "amount", "_source_file"]
    assert result.first()["_source_file"] == "/Volumes/c/s/v/f.parquet"


def test_bronze_rows_name_the_source_of_their_lnd_schema(spark, monkeypatch):
    written = []
    monkeypatch.setattr(type(spark.range(0)), "write", property(lambda df: written.append(df) or mock.MagicMock()))
    monkeypatch.setattr(loader, "load_run", lambda *args, **kwargs: nullcontext({"metrics": {}}))
    for name, value in (("latest_loads", {}), ("table_version", 1), ("commits_after", [])):
        monkeypatch.setattr(loader, name, mock.Mock(return_value=value))
    stream = mock.MagicMock()
    loader.run(stream, "cat.lnd_demo.shop__orders", "cat.bronze_demo.shop__orders",
               [{"name": "order_id", "type": "long"}], "/checkpoint", "run-1", "cat")
    [write_batch] = stream.readStream.table.return_value.writeStream.foreachBatch.call_args.args

    technical = {name: "x" for name in LND_TECHNICAL}
    ansi = spark.conf.get("spark.sql.ansi.enabled")
    try:
        write_batch(spark.createDataFrame([{"ORDER_ID": "1", **technical}]), 0)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", ansi)
    [row] = written[0].drop("_ingested_at").collect()
    assert row.asDict() == {"order_id": 1, "_source_file": "x", "_source_system": "demo", "_run_id": "run-1"}


def test_a_contract_with_an_unclassified_column_stops_before_reading(monkeypatch):
    monkeypatch.setattr(loader, "load_run", lambda *args, **kwargs: nullcontext({"metrics": {}}))
    for name, value in (("latest_loads", {}), ("table_version", 1), ("commits_after", [])):
        monkeypatch.setattr(loader, name, mock.Mock(return_value=value))
    contract = [{"name": "Order_ID", "type": "long"}, {"name": "note", "type": "string"}]
    governance, spark = mock.Mock(), mock.MagicMock()

    def run():
        loader.run(spark, "cat.lnd_demo.shop__orders", "cat.bronze_demo.shop__orders", contract, "/checkpoint", "run-1",
                   "cat", governance)

    governance.classified_columns.return_value = frozenset({"order_id"})
    with pytest.raises(ValueError, match=r"bronze_demo.shop__orders: .* classify columns of the contract first: \['note'\]"):
        run()
    governance.classified_columns.assert_called_once_with("bronze_demo.shop__orders")
    governance.classified_columns.return_value = frozenset({"order_id", "note"})
    # The first append would create the table with rows and without tags.
    spark.catalog.tableExists.side_effect = lambda name: ".lnd_" in name
    with pytest.raises(ValueError, match="cat.bronze_demo.shop__orders does not exist.*shop__orders.sql"):
        run()
    governance.tag_columns.assert_not_called()
    assert not spark.readStream.mock_calls
    spark.catalog.tableExists.side_effect = None
    governance.tag_columns.side_effect = lambda *args: spark.readStream.table.assert_not_called()  # tags come first
    run()
    governance.tag_columns.assert_called_once_with(spark, "cat", "bronze_demo.shop__orders", ["Order_ID", "note"])
    spark.readStream.table.assert_called_once_with("cat.lnd_demo.shop__orders")


def test_the_load_asks_the_plugin_of_its_environment(tmp_path, monkeypatch):
    path = tmp_path / "t.json"
    path.write_text(json.dumps({"loader": "table_to_table", "source_table": "lnd_demo.t", "target_table": "bronze_demo.t",
                                "contract": []}), encoding="utf-8")
    run = mock.Mock()
    monkeypatch.setattr(loader, "run", run)
    monkeypatch.setattr(loader, "SparkSession", mock.MagicMock())
    monkeypatch.setattr(loader, "governance_of", {"uat": "the plugin of uat"}.__getitem__)
    argv = ["--config", str(path), "--catalog", "c", "--run-id", "1"]
    loader.main([*argv, "--connector-env", "uat"])
    assert run.call_args.kwargs["governance"] == "the plugin of uat"
    with pytest.raises(SystemExit):  # without the environment it is not known whether the columns have to be classified
        loader.main(argv)


def test_the_batch_is_written_in_a_process_without_the_bundle(tmp_path, monkeypatch):
    """foreachBatch on serverless: the function comes pickled, dbx_framework cannot be imported there."""
    monkeypatch.setattr(loader, "latest_loads", mock.Mock())
    monkeypatch.setattr(loader, "load_run", mock.Mock(side_effect=InterruptedError))
    with pytest.raises(InterruptedError):  # what run() prepares before the stream starts
        loader.run(None, "c.lnd_demo.t", "c.bronze_demo.t", [], "/checkpoint", "run-1", "c")
    monkeypatch.undo()
    (tmp_path / "batch.pkl").write_bytes(cloudpickle.dumps((loader.append_batch, [{"name": "note", "type": "string"}])))
    script = """
import importlib.util, pickle
from unittest import mock
from pyspark.sql import SparkSession
assert importlib.util.find_spec("dbx_framework") is None
append_batch, contract = pickle.load(open("batch.pkl", "rb"))
spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
df = spark.createDataFrame([("x", "f")], "note string, _source_file string")
written = []
type(df).write = property(lambda df: written.append(df) or mock.MagicMock())
append_batch(df, 0, contract, "demo", "c.bronze_demo.t", "run-1")
print(written[0].drop("_ingested_at").first().asDict())
"""
    result = subprocess.run([sys.executable, "-c", script], cwd=tmp_path, capture_output=True, text=True,
                            env={k: v for k, v in os.environ.items() if k != "PYTHONPATH"})
    assert result.stdout.splitlines()[-1:] == [
        "{'note': 'x', '_source_file': 'f', '_source_system': 'demo', '_run_id': 'run-1'}"], result.stderr[-2000:]


@pytest.mark.parametrize("schema", ["bronze_demo", "demo", "lnd_"])
def test_a_table_outside_a_lnd_schema_stops_before_reading(schema):
    spark = mock.MagicMock()
    with pytest.raises(ValueError, match=f"cat.{schema}.orders is not in a Landing schema"):
        loader.run(spark, f"cat.{schema}.orders", "cat.bronze_demo.orders", [], "/checkpoint", "run-1", "cat")
    assert not spark.mock_calls
