"""The Snowflake side of the DQ: the Bronze rows of the source rebuilt in Snowflake, aggregates and one sample
bucket, never the whole source table; the DQ scope."""
from datetime import date, datetime, timezone
from decimal import Decimal
import re

import pytest

pytest.importorskip("pyspark")

from dbx_framework.dq import source_queries as sq  # noqa: E402
from dbx_framework.dq import runner  # noqa: E402
from dbx_framework.dq.inputs import Scope, bronze_counts, expected_rows  # noqa: E402
from dbx_framework.pipelines.scd2 import tracked_columns, versions_sql  # noqa: E402
from tests.unit.test_bronze_dq import CONFIG  # noqa: E402


LOWER, UPPER = "2026-01-01 00:00:00.000", "2026-01-05 00:00:00.000"
COLUMNS = ["ID", "PART", "V", "ST", "EN", "CUR", "AMOUNT"]
SCOPE = Scope(UPPER, LOWER, UPPER, None, None, 3, 20)
WINDOW = {**CONFIG, "dq_window_column": "id", "dq_window_days": 30}


def test_islands_rebuild_the_bronze_rows_in_snowflake():
    query = sq.islands_sql(CONFIG, COLUMNS, UPPER)
    # Keys and tracked columns with their Bronze names; the version key (v) and ignore_changes_in (cur) are no
    # Bronze columns, so only amount decides a new row.
    assert '"ID" AS "id",\n    "PART" AS "part",\n    "AMOUNT" AS "amount"' in query
    assert 'HASH("AMOUNT") AS "__TRACKED"' in query and '"CUR"' not in query
    # No version yet, or no version at all (start >= end); an end after the boundary is still open. Start and end
    # are compared in microseconds, as Landing holds them.
    st, en = "DATE_TRUNC('microsecond', \"ST\")", "DATE_TRUNC('microsecond', \"EN\")"
    assert f"WHERE {st} < {en} AND {st} <= TO_TIMESTAMP_NTZ('2026-01-05 00:00:00.000'" in query
    assert f"IFF({en} < TO_TIMESTAMP_NTZ('9999-01-01 00:00:00.000'" in query
    assert f'{st} AS "__START_AT"' in query
    assert 'GROUP BY "id", "part", "__ROW_NO"' in query


def test_unknown_key_or_cast_column_is_rejected():
    with pytest.raises(ValueError, match="business_keys the source S.T lacks"):
        sq.islands_sql({**CONFIG, "business_keys": ["id", "nope"]}, COLUMNS, UPPER)
    with pytest.raises(ValueError, match="casts name columns"):
        sq.islands_sql({**CONFIG, "casts": {"nope": "bigint"}}, COLUMNS, UPPER)


def test_counts_are_aggregated_in_snowflake_per_day_and_event_type():
    query = sq.counts_query(CONFIG, COLUMNS, SCOPE)
    assert query.count("GROUP BY 1, 2, 3") == 2 and "report_day" not in query
    assert "SELECT 'system_day' AS AXIS, TO_DATE(\"__START_AT\") AS DAY, 'START' AS EVENT_TYPE, COUNT(*)" in query
    assert f"SELECT 'system_day', TO_DATE(\"__END_AT\"), 'CLOSE', COUNT(*), {sq.SAME_DAY_COUNT} FROM islands" in query
    assert f"COUNT(*) AS SOURCE_ROWS, {sq.SAME_DAY_COUNT} AS SOURCE_SAME_DAY_ROWS FROM islands" in query


def test_report_day_counts_only_with_a_window():
    scope = SCOPE._replace(report_from=date(2025, 12, 6), report_to=date(2026, 1, 5))
    query = sq.counts_query(WINDOW, COLUMNS, scope)
    assert query.count("'report_day'") == 2 and query.count(sq.SAME_DAY_COUNT) == 4
    assert "\"id\" BETWEEN TO_DATE('2025-12-06') AND TO_DATE('2026-01-05')" in query
    assert "AND \"__END_AT\" IS NOT NULL GROUP BY 1, 2, 3" in query


def test_stats_and_schema_read_no_rows():
    stats = sq.stats_query(CONFIG, LOWER, UPPER)
    assert "COUNT(V) - COUNT(DISTINCT V) AS DUPLICATE_VERSIONS" in stats and "COUNT_IF(ST > EN)" in stats
    assert "COUNT_IF(ST = EN)" in stats
    assert sq.schema_query(CONFIG).endswith("LIMIT 0")


def test_sample_query_reads_whole_keys_of_one_bucket():
    query = sq.sample_query(CONFIG, COLUMNS, SCOPE)
    # On the source rows, before the islands: a bucket holds every version of its keys.
    assert "AND (MOD(TO_NUMBER(RIGHT(MD5(TO_VARCHAR(\"ID\")), 8), 'XXXXXXXX'), 20) = 3)\n)" in query
    assert query.endswith("SELECT * FROM islands WHERE \"__START_AT\" > TO_TIMESTAMP_NTZ('2026-01-01 00:00:00.000', "
                          "'YYYY-MM-DD HH24:MI:SS.FF3') AND \"__START_AT\" <= TO_TIMESTAMP_NTZ('2026-01-05 "
                          "00:00:00.000', 'YYYY-MM-DD HH24:MI:SS.FF3')")
    assert "MD5(TO_VARCHAR(\"PART\"))" in sq.sample_query({**CONFIG, "dq_sample_column": "part"}, COLUMNS, SCOPE)


def test_diff_query_reads_key_start_and_end_of_the_differing_days_only():
    query = sq.diff_query(CONFIG, COLUMNS, SCOPE, [date(2026, 1, 2), date(2026, 1, 3)])
    assert 'SELECT "id", "part", "__START_AT", "__END_AT" FROM islands WHERE ' in query
    assert "(TO_DATE(\"__START_AT\") IN ('2026-01-02', '2026-01-03') AND \"__START_AT\" > " in query
    assert "(TO_DATE(\"__END_AT\") IN ('2026-01-02', '2026-01-03') AND \"__END_AT\" > " in query
    assert sq.diff_query(CONFIG, COLUMNS, SCOPE, []) is None


def test_scope_period_ends_at_the_boundary_and_walks_the_buckets():
    checked = datetime(2026, 10, 29, 9, tzinfo=timezone.utc)
    scope = runner.dq_scope(WINDOW, "2024-12-18 00:00:00.000", checked)
    assert (scope.lower, scope.upper) == ("2024-11-18 00:00:00.000", "2024-12-18 00:00:00.000")
    assert (scope.report_from, scope.report_to) == (date(2024, 11, 18), date(2024, 12, 18))
    # The day number: read_source reduces it modulo the buckets it sizes from the source counts.
    assert scope.bucket == checked.date().toordinal() and scope.buckets is None
    next_day = runner.dq_scope(WINDOW, "2024-12-18 00:00:00.000", datetime(2026, 10, 30, tzinfo=timezone.utc))
    assert next_day.bucket == scope.bucket + 1


def test_sample_buckets_hold_about_the_sample_rows():
    from dbx_framework.dq.inputs import sample_buckets

    assert sample_buckets(4_493_505, 1000) == 4494
    assert sample_buckets(999, 1000) == 1 and sample_buckets(0, 1000) == 1


def test_scope_takes_the_given_period_and_bucket():
    scope = runner.dq_scope(WINDOW, "2024-12-18 00:00:00.000", datetime(2026, 10, 29, tzinfo=timezone.utc),
                            "2024-12-01", "2024-12-02", "7")
    assert (scope.lower, scope.upper, scope.bucket) == ("2024-12-01 00:00:00.000", "2024-12-03 00:00:00.000", 7)


def test_scope_without_window_is_the_whole_history():
    scope = runner.dq_scope(CONFIG, UPPER, datetime(2026, 1, 5, tzinfo=timezone.utc))
    assert (scope.lower, scope.upper, scope.report_from) == ("1900-01-01 00:00:00.000", UPPER, None)


def test_composite_version_key_is_hashed():
    composite = {**CONFIG, "version_key": ["id", "st", "v"]}
    stats = sq.stats_query(composite, LOWER, UPPER)
    # A NULL part is a value: the key is missing only when every part is NULL.
    assert "COUNT_IF(ID IS NULL AND ST IS NULL AND V IS NULL) AS NULL_VERSION_KEYS" in stats
    assert "COUNT(HASH(ID, ST, V)) - COUNT(DISTINCT HASH(ID, ST, V)) AS DUPLICATE_VERSIONS" in stats


def as_spark_sql(query, view):
    """The Snowflake query in Spark SQL: identifiers, IFF and timestamp literals; the table is a temp view."""
    query = re.sub(r"TO_TIMESTAMP_NTZ\('([^']*)', '[^']*'\)", r"TIMESTAMP'\1'", query)
    return query.replace('"', "`").replace("IFF(", "IF(").replace("FROM S.T", f"FROM {view}")


def without_star_except(query, lnd_columns, config):
    """scd2.versions_sql for open-source Spark, which lacks SELECT * EXCEPT (Databricks SQL): each * EXCEPT (...)
    becomes the columns of its relation, in the order they occur in the query."""
    versions = [*tracked_columns(lnd_columns, config, config), "__START_AT", "__END_AT", "tracked_values"]
    numbered = [*[c for c in versions if c != "tracked_values"], "row_no"]
    merged = [*[c for c in numbered if c not in sq.SCD2], *sq.SCD2]
    relations = [lnd_columns, [*versions, "starts_row"], numbered, merged]

    def expand(match):
        excluded = {c.strip(" `") for c in match.group(1).split(",")}
        return ", ".join(f"`{c}`" for c in relations.pop(0) if c not in excluded)

    query = re.sub(r"\* EXCEPT \(([^)]*)\)", expand, query)
    assert not relations, "every * EXCEPT of versions_sql is expanded"
    return query


def test_islands_equal_the_rows_bronze_builds_from_lnd(spark):
    """The rows Snowflake rebuilds are the rows scd2.versions_sql builds from a Landing of the same versions."""
    d = lambda day, hour=0: datetime(2026, 1, day, hour)  # noqa: E731
    # The open end of SV_*: year 9999 is out of range for local times on Windows.
    open_end = datetime(2100, 12, 31)
    config = {**CONFIG, "version_open_end": "2100-12-31 00:00:00.000"}
    versions = [
        # a: amount 1 twice in a row (one Bronze row), cur changes only (ignored), then amount 2, closed later on.
        ("a", None, 1, d(1), d(2), True, 1),
        ("a", None, 2, d(2), d(3), False, 1),
        ("a", None, 3, d(3), d(4), True, 2),
        ("a", None, 4, d(4), open_end, True, 2),
        # b: a gap between equal versions makes two rows; a zero-length version is none.
        ("b", "p", 5, d(1), d(2), True, 7),
        ("b", "p", 6, d(3), d(3), True, 8),
        ("b", "p", 7, d(3), open_end, True, 7),
        # c: closed after the boundary: open in Bronze at the boundary. d: started after it.
        ("c", None, 8, d(2), d(9), True, 1),
        ("d", None, 9, d(9), open_end, True, 1),
    ]
    versions = [(*v[:-1], Decimal(v[-1])) for v in versions]
    source = spark.createDataFrame(versions, "ID string, PART string, V long, ST timestamp, EN timestamp, "
                                             "CUR boolean, AMOUNT decimal(38,0)")
    source.createOrReplaceTempView("dq_source")
    boundary = "2026-01-05 00:00:00.000"
    islands = spark.sql(as_spark_sql(sq.islands_sql(config, source.columns, boundary) + "\nSELECT * FROM islands",
                                     "dq_source"))

    # Landing at the boundary: the versions started by it, an end after it not yet seen.
    lnd = source.toDF(*[c.lower() for c in source.columns]).where("st <= TIMESTAMP'2026-01-05'").selectExpr(
        "*", "IF(en > TIMESTAMP'2026-01-05', TIMESTAMP'2100-12-31', en) AS en_at", "'UPSERT' AS _dbx_event_type",
        "st AS _dbx_event_time", "'1' AS _dbx_load_id", "st AS _dbx_loaded_at",
    ).drop("en").withColumnRenamed("en_at", "en")
    lnd.createOrReplaceTempView("dq_lnd")
    bronze = spark.sql(without_star_except(versions_sql("dq_lnd", lnd.columns, config, config), lnd.columns,
                                           config)).drop("__STATUS")

    rows = lambda df: sorted(tuple(r) for r in df.select(*bronze.columns).collect())  # noqa: E731
    assert rows(expected_rows(islands, config)) == rows(bronze)
    assert len(rows(bronze)) == 5  # a: 2 rows, b: 2 rows, c: 1 row
    # The Snowflake connector keeps the quotes of a lower case identifier in the column name.
    from_snowflake = islands.toDF(*[f'"{c}"' for c in islands.columns])
    assert rows(expected_rows(from_snowflake, config)) == rows(bronze)


def test_counts_query_counts_the_same_day_rows_as_bronze_counts(spark):
    d = lambda day, hour: datetime(2026, 1, day, hour, tzinfo=timezone.utc)  # noqa: E731
    open_end = datetime(2100, 12, 31, tzinfo=timezone.utc)
    source = spark.createDataFrame([
        ("a", None, 1, d(2, 9), d(2, 10), True, Decimal(1)),   # within day 2
        ("a", None, 2, d(2, 10), d(3, 9), True, Decimal(2)),   # closed on day 3
        ("b", "p", 3, d(2, 23), d(3, 1), True, Decimal(1)),    # two hours, but over midnight
        ("c", None, 4, d(3, 0), open_end, True, Decimal(1)),   # open
    ], "ID string, PART string, V long, ST timestamp, EN timestamp, CUR boolean, AMOUNT decimal(38,0)")
    source.createOrReplaceTempView("dq_counts_source")
    config = {**CONFIG, "version_open_end": "2100-12-31 00:00:00.000"}
    counts = spark.sql(as_spark_sql(sq.counts_query(config, source.columns, SCOPE), "dq_counts_source"))
    rows = spark.sql(as_spark_sql(sq.islands_sql(config, source.columns, UPPER) + "\nSELECT * FROM islands",
                                  "dq_counts_source"))

    found = sorted(tuple(r) for r in counts.collect())
    assert found == sorted(tuple(r) for r in bronze_counts(rows, config, SCOPE).collect())
    assert found == [("system_day", date(2026, 1, 2), "CLOSE", 1, 1), ("system_day", date(2026, 1, 2), "START", 3, 1),
                     ("system_day", date(2026, 1, 3), "CLOSE", 2, 0), ("system_day", date(2026, 1, 3), "START", 1, 0)]
