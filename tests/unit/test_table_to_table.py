"""Tests for Bronze schema enforcement of file based flows."""
from contextlib import nullcontext
from datetime import date
from decimal import Decimal
import re
from unittest import mock

import pytest


pytest.importorskip("pyspark")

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


@pytest.mark.parametrize("schema", ["bronze_demo", "demo", "lnd_"])
def test_a_table_outside_a_lnd_schema_stops_before_reading(schema):
    spark = mock.MagicMock()
    with pytest.raises(ValueError, match=f"cat.{schema}.orders is not in a Landing schema"):
        loader.run(spark, f"cat.{schema}.orders", "cat.bronze_demo.orders", [], "/checkpoint", "run-1", "cat")
    assert not spark.mock_calls
