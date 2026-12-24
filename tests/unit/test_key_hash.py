"""Tests for the SCD2 business key hash (dbx_framework/pipelines/key_hash.py)."""
import pytest

pytest.importorskip("pyspark")

from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402

from dbx_framework.pipelines.key_hash import hash_expr  # noqa: E402


def hashes(spark, rows):
    schema = StructType([StructField("a", StringType(), True), StructField("b", StringType(), True)])
    return [r.h for r in spark.createDataFrame(rows, schema).select(hash_expr(["a", "b"]).alias("h")).collect()]


def test_separator_inside_values_does_not_collide(spark):
    first, second = hashes(spark, [("a|b", "c"), ("a", "b|c")])
    assert first != second


def test_null_empty_and_marker_strings_are_distinct(spark):
    values = hashes(spark, [(None, "x"), ("", "x"), ("~NULL~", "x"), ("null", "x"), ("\"\"", "x")])
    assert len(set(values)) == len(values)


def test_hash_is_deterministic_and_order_sensitive(spark):
    one, two, swapped = hashes(spark, [("a", "b"), ("a", "b"), ("b", "a")])
    assert one == two and one != swapped
