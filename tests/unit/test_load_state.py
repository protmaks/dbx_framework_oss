"""State transitions must stay independent from the append-only load log."""
from dbx_framework import load_state


class Row(dict):
    def __getitem__(self, key):
        return super().__getitem__(key)


class Spark:
    def __init__(self, row=None):
        self.row = row
        self.queries = []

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
