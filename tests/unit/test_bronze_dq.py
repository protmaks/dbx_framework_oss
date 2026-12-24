"""DQ of a Bronze SCD2 table, any engine: inputs, load boundary, runner (dbx_framework/dq/inputs.py, runner.py)."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
import re
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")

from dbx_framework.core.layout import object_file
from dbx_framework.dq import inputs
from dbx_framework.dq import runner
from dbx_framework.dq import source_queries
from dbx_framework.observability import LOG_SCHEMA
from tests.conftest import ROOT


T = datetime(2026, 1, 5, tzinfo=timezone.utc)
MS = timedelta(milliseconds=1)
OLD = datetime(2026, 1, 1, tzinfo=timezone.utc)
D2 = datetime(2026, 1, 2, 10, tzinfo=timezone.utc)
D3 = datetime(2026, 1, 3, 10, tzinfo=timezone.utc)
BOUNDARY = "2026-01-05 00:00:00.000"  # completed_through as the loader logs it (window_to), UTC
SOURCE_SCHEMA = "ID string, PART string, V long, ST timestamp, EN timestamp, CUR boolean, AMOUNT decimal(38,0)"
BRONZE_SCHEMA = (
    "id string, part string, __START_AT timestamp, __END_AT timestamp, __STATUS string, amount long"
)
LND = {
    "loader": "snowflake_to_table_history", "load_type": "delta", "source_table": "S.T",
    "target_table": "lnd_x.s__t", "dataset": "lnd_x.s__t", "source_timezone": "UTC",
    "business_keys": ["id", "part"], "version_key": "v", "version_start": "st", "version_end": "en",
    "version_open_end": "9999-01-01 00:00:00.000", "initial_from": "1900-01-01 00:00:00.000",
    "lag_minutes": 0, "overlap_minutes": 0, "ignore_changes_in": ["cur"],
}
BRONZE = {"source_table": "lnd_x.s__t", "target_table": "bronze_x.s__t", "business_keys": ["id", "part"],
          "casts": {"amount": "bigint"}, "ignore_changes_in": ["cur"]}
CONFIG = {**inputs.dq_config(LND, BRONZE), "dq_null_key_part_columns": ["id"]}
SCOPE = inputs.Scope(BOUNDARY, "2026-01-01 00:00:00.000", BOUNDARY, None, None, 3, 20)
BRONZE_DQ_CONFIGS = sorted((ROOT / "dq").glob("bronze_*/*/dqx.json"))


def naive(value):
    """A timestamp as collect() returns it: naive, in the local time zone of the Python process."""
    return value.astimezone().replace(tzinfo=None)


def row(key, start, end=None, status=None, part=None, amount=1):
    """A Bronze row; the status follows the end unless given."""
    return (key, part, start, end, status or ("ACTIVE" if end is None else "INACTIVE"), amount)


def bronze_df(spark, rows):
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def test_source_typed_uses_lnd_names_and_keeps_the_source_types(spark):
    df = spark.sql("SELECT 1BD AS SYSTEM_ROW_ID, TIMESTAMP_NTZ '2026-01-01 00:00:00' AS `Valid Start`")
    typed = inputs.source_typed(df)
    assert typed.dtypes == [("system_row_id", "decimal(1,0)"), ("valid_start", "timestamp_ntz")]


def test_dq_config_checks_the_bronze_table_with_the_source_of_lnd():
    assert (CONFIG["source_table"], CONFIG["target_table"], CONFIG["lnd_dataset"]) == ("S.T", "bronze_x.s__t",
                                                                                       "lnd_x.s__t")
    assert CONFIG["casts"] == {"amount": "bigint"} and CONFIG["version_start"] == "st"


def test_bronze_is_cut_at_the_boundary(spark):
    bronze = bronze_df(spark, [
        row("a", D2),                              # open: kept
        row("b", D2, D3),                          # closed before the boundary: kept
        row("c", D2, T + MS),                      # closed after it: still open at the boundary
        row("d", T + MS),                          # started after it: not there yet
        row("e", D2, D3, status="DELETED"),        # removed in the source: no row of the source
    ])
    rows = {r["id"]: r["__END_AT"] for r in inputs.bronze_through(bronze, BOUNDARY).collect()}
    assert rows == {"a": None, "b": naive(D3), "c": None}


def test_bronze_counts_per_system_day_count_starts_and_closes(spark):
    rows = inputs.bronze_through(bronze_df(spark, [
        row("a", D2, D2 + MS),       # started and closed on day 2
        row("b", D2),                # still open: no close
        row("c", OLD, D2),           # started at the period start (outside), closed on day 2
    ]), BOUNDARY)
    counts = {(r["axis"], r["day"], r["event_type"]): (r["target_rows"], r["target_same_day_rows"])
              for r in inputs.bronze_counts(rows, CONFIG, SCOPE).collect()}
    # Only a started and closed on day 2.
    assert counts == {("system_day", date(2026, 1, 2), "START"): (2, 1),
                      ("system_day", date(2026, 1, 2), "CLOSE"): (2, 1)}


def test_count_comparison_keeps_days_of_either_side(spark):
    source = spark.createDataFrame(
        [("system_day", date(2026, 1, 2), "START", Decimal(2), Decimal(1)),
         ("system_day", date(2026, 1, 3), "START", Decimal(5), Decimal(0))],
        "AXIS string, DAY date, EVENT_TYPE string, SOURCE_ROWS decimal(18,0), SOURCE_SAME_DAY_ROWS decimal(18,0)",
    )
    bronze = spark.createDataFrame(
        [("system_day", date(2026, 1, 2), "START", 2, 0), ("system_day", date(2026, 1, 4), "CLOSE", 1, 1)],
        "axis string, day date, event_type string, target_rows long, target_same_day_rows long",
    )
    rows = {(r["day"], r["event_type"]): tuple(r[c] for c in inputs.COUNT_COLUMNS)
            for r in inputs.count_comparison(source, bronze).collect()}
    assert rows == {(date(2026, 1, 2), "START"): (2, 2, 1, 0), (date(2026, 1, 3), "START"): (5, 0, 0, 0),
                    (date(2026, 1, 4), "CLOSE"): (0, 1, 0, 1)}


COUNTS = ("axis string, day date, event_type string, source_rows long, target_rows long, "
          "source_same_day_rows long, target_same_day_rows long")


def test_count_totals_show_what_was_compared(spark):
    counts = spark.createDataFrame([
        ("system_day", date(2026, 1, 2), "START", 2, 2, 0, 0),
        ("system_day", date(2026, 1, 3), "START", 5, 4, 1, 0),
        ("system_day", date(2026, 1, 3), "CLOSE", 1, 1, 0, 0),
    ], COUNTS)
    totals = inputs.input_totals("counts", counts)
    assert (totals["source_rows"], totals["target_rows"]) == (7, 6)
    assert totals["metrics"] == {
        "system_day CLOSE": {"source_rows": 1, "target_rows": 1, "source_same_day_rows": 0,
                             "target_same_day_rows": 0, "days": 1, "differing_days": 0},
        "system_day START": {"source_rows": 7, "target_rows": 6, "source_same_day_rows": 1,
                             "target_same_day_rows": 0, "days": 2, "differing_days": 1},
    }
    assert inputs.input_totals("bronze", counts) == {}


def test_days_that_only_warn_come_last_in_the_diff(spark):
    counts = spark.createDataFrame([
        ("system_day", date(2026, 1, 1), "START", 9, 9, 0, 0),  # equal
        ("system_day", date(2026, 1, 2), "START", 9, 1, 8, 0),  # only same-day rows differ: row_counts passes
        ("system_day", date(2026, 1, 3), "START", 3, 2, 0, 0),
        ("system_day", date(2026, 1, 4), "START", 2, 2, 1, 0),  # equal totals, another row on each side
    ], COUNTS)
    d2, d3, d4 = (date(2026, 1, day) for day in (2, 3, 4))
    assert inputs.differing_days(counts, 2) == [d3, d4]
    assert inputs.differing_days(counts, 5) == [d2, d3, d4]


def test_bronze_sample_bucket_equals_the_snowflake_formula(spark):
    import hashlib

    rows = inputs.bronze_through(bronze_df(spark, [row(str(k), D2) for k in range(1, 200)]), BOUNDARY)
    picked = sorted(int(r["id"]) for r in inputs.bronze_sample(rows, CONFIG, SCOPE).collect())
    # MOD(TO_NUMBER(RIGHT(MD5(TO_VARCHAR(id)), 8), 'XXXXXXXX'), 20) = 3 in Snowflake (source_queries.sample_filter).
    expected = [k for k in range(1, 200) if int(hashlib.md5(str(k).encode()).hexdigest()[-8:], 16) % 20 == 3]
    assert picked == expected and 0 < len(picked) < 40


def source_results(spark, sample=()):
    return {
        "schema": spark.createDataFrame([], SOURCE_SCHEMA),
        "counts": spark.createDataFrame([("system_day", date(2026, 1, 2), "START", 1, 0)],
                                        "AXIS string, DAY date, EVENT_TYPE string, SOURCE_ROWS long, "
                                        "SOURCE_SAME_DAY_ROWS long"),
        "stats": spark.createDataFrame([(0, 0, 0, 0, 0)], "NULL_VERSION_KEYS long, DUPLICATE_VERSIONS long, "
                                                          "INVERTED_INTERVALS long, NULL_VERSION_STARTS long, "
                                                          "ZERO_LENGTH_VERSIONS long"),
        "sample": spark.createDataFrame(list(sample), "id string, part string, __START_AT timestamp, "
                                                      "__END_AT timestamp, amount decimal(38,0)"),
    }


def test_inputs_are_built_from_small_snowflake_results(spark):
    bronze = bronze_df(spark, [row("a", D2), row("b", T + MS), row("c", D2, D3, status="DELETED")])
    found, refs = inputs.dq_inputs(bronze, source_results(spark), CONFIG, SCOPE)

    # diff is built by the runner after the counts, only with dq_diff_days.
    assert [name for name, _ in inputs.ordered(found)] == [n for n in inputs.INPUT_ORDER if n != "diff"]
    assert [tuple(r) for r in found["counts"].select("source_rows", "target_rows").collect()] == [(1, 1)]
    # The integrity rules read the whole table, DELETED rows included.
    assert found["bronze"].count() == 3 and "__NEXT_START_AT" in found["bronze"].columns
    assert found["source"].columns == ["null_version_keys", "duplicate_versions", "inverted_intervals",
                                       "null_version_starts", "zero_length_versions"]
    # The Bronze columns of the source: keys, SCD2 columns, tracked columns with the casts; not the version key
    # (v), the version start and end, or ignore_changes_in (cur).
    assert refs["source_schema"].dtypes == [
        ("id", "string"), ("part", "string"), ("__START_AT", "timestamp"), ("__END_AT", "timestamp"),
        ("__STATUS", "string"), ("amount", "bigint")]
    assert dict(refs["source_sample"].dtypes)["amount"] == "bigint"


def test_same_day_rows_are_sampled_apart(spark):
    bronze = bronze_df(spark, [row("a", D2, D2 + MS), row("b", D2, D3), row("c", D2)])
    sample = [("a", None, D2, D2 + MS, Decimal(1)), ("b", None, D2, D2 + MS, Decimal(1)),
              ("c", None, D2, None, Decimal(1))]
    found, refs = inputs.dq_inputs(bronze, source_results(spark, sample), CONFIG, SCOPE._replace(bucket=0, buckets=1))

    def ids(df):
        return sorted(r["id"] for r in df.collect())

    # b closed on another day in Bronze: missing in the source sample, so it still fails sample_rows.
    assert ids(found["sample"]) == ["b", "c"] and ids(refs["source_sample"]) == ["c"]
    assert ids(found["sample_same_day"]) == ["a"] and ids(refs["source_sample_same_day"]) == ["a", "b"]


def test_history_names_the_next_live_row_of_the_key(spark):
    bronze = bronze_df(spark, [
        row("a", OLD, D2), row("a", D2),                       # consecutive: no overlap
        row("b", OLD), row("b", D2),                           # two open rows: the first one overlaps
        row("c", OLD, D3, status="DELETED"), row("c", D2),     # a DELETED row is no neighbour
        row(None, OLD, D2), row(None, D3),                     # NULL key parts are one key
    ])
    history = {(r["id"], r["__START_AT"]): r["__NEXT_START_AT"]
               for r in inputs.bronze_history(bronze, CONFIG).collect()}
    old, d2, d3 = (naive(d) for d in (OLD, D2, D3))
    assert history == {("a", old): d2, ("a", d2): None, ("b", old): d2, ("b", d2): None,
                       ("c", old): None, ("c", d2): None, (None, old): d3, (None, d3): None}


@pytest.mark.parametrize("override, message", [
    ({"load_type": "append"}, "versioned Landing"),
    ({"load_type": "full_reload", "version_key": None}, "versioned Landing"),
    ({"dq_window_column": "id"}, "go together"),
    ({"dq_window_days": 30}, "go together"),
    ({"dq_window_column": "st", "dq_window_days": 30}, "business_keys"),
    ({"dq_sample_column": "amount"}, "business_keys"),
    ({"dq_sample_rows": 0}, "positive integer"),
    ({"dq_diff_days": 0}, "positive integer"),
    ({"dq_diff_days": True}, "positive integer"),
    ({"dq_freshness_days": 0}, "positive integer"),
])
def test_validate_rejects_bad_dq_config(override, message):
    config = {k: v for k, v in {**CONFIG, **override}.items() if v is not None}
    with pytest.raises(ValueError, match=message):
        inputs.validate(config)


def load_configs(dq_path):
    """(Landing config, Bronze config) of dq/<bronze schema>/<table>/dqx.json."""
    schema, table = dq_path.parent.parent.name, dq_path.parent.name
    bronze = object_file(f"{schema}.{table}", ROOT, ".json")
    lnd = object_file(f"{schema.replace('bronze_', 'lnd_', 1)}.{table}", ROOT, ".json")
    return lnd, bronze


def shipped_dq_config(dq_path):
    """The DQ config of a shipped table, as the DQ job reads it."""
    lnd, bronze = (json.loads(p.read_text(encoding="utf-8")) for p in load_configs(dq_path))
    return inputs.with_dq_config(inputs.dq_config(lnd, bronze), json.loads(dq_path.read_text(encoding="utf-8")))


@pytest.mark.parametrize("path", BRONZE_DQ_CONFIGS, ids=lambda p: p.parent.name)
def test_every_dqx_config_belongs_to_a_bronze_table_of_a_lnd_table(path):
    lnd, bronze = load_configs(path)
    assert bronze.is_file() and lnd.is_file(), path
    assert json.loads(bronze.read_text(encoding="utf-8"))["target_table"] == f"{path.parent.parent.name}.{path.parent.name}"
    inputs.validate(shipped_dq_config(path))


def test_dq_settings_are_not_in_the_load_configs():
    for path in BRONZE_DQ_CONFIGS:
        for config in load_configs(path):
            assert not [k for k in json.loads(config.read_text(encoding="utf-8")) if k.startswith("dq_")], config


def test_dqx_config_keys_become_dq_keys_and_unknown_keys_are_rejected():
    merged = inputs.with_dq_config({"business_keys": ["id"]}, {"window_column": "id", "window_days": 3})
    assert merged == {"business_keys": ["id"], "dq_window_column": "id", "dq_window_days": 3}
    with pytest.raises(ValueError, match="Unknown DQX config keys"):
        inputs.with_dq_config({}, {"window_colum": "id"})


def log_row(run, minute, **overrides):
    return {
        "dataset": "lnd_x.s__t", "load_id": run, "step": "src_lnd", "status": "SUCCESS", "target": "cat.lnd_x.s__t",
        "loader": "snowflake_to_table_history",
        "started_at": T + timedelta(minutes=minute),
        "finished_at": T + timedelta(minutes=minute + 1),
        "window_to": f"2026-01-0{run} 00:00:00.000", "target_version": 7,
        **overrides,
    }


def build_row(run, minute, lnd_load, **overrides):
    return log_row(run, minute, **{"dataset": "bronze_x.s__t", "step": "lnd_bronze", "window_to": None,
                                   "sources": json.dumps({"lnd_x.s__t": lnd_load}), **overrides})


def log_df(spark, rows):
    fields = [f.split()[0] for f in LOG_SCHEMA.split(", ")]
    return spark.createDataFrame([tuple(row.get(f) for f in fields) for row in rows], LOG_SCHEMA)


def test_boundary_is_the_window_of_the_lnd_load_the_latest_bronze_build_read(spark):
    rows = [
        log_row("1", 0), log_row("2", 10), log_row("3", 20),  # Landing loads
        build_row("1", 5, "1"),
        build_row("2", 15, "2"),
        build_row("3", 25, "3", status="FAILED"),          # a failed build does not count
        build_row("4", 26, "3", dataset="bronze_x.other"),  # another Bronze table
    ]
    assert runner.bronze_boundary(log_df(spark, rows), "bronze_x.s__t", "lnd_x.s__t") == "2026-01-02 00:00:00.000"


@pytest.mark.parametrize("rows, message", [
    ([log_row("1", 0)], "No successful Bronze build"),
    ([log_row("1", 0), build_row("1", 5, None)], "names no lnd_x.s__t load"),
    ([log_row("1", 0, status="FAILED"), build_row("1", 5, "1")], "No successful lnd_x.s__t load 1"),
])
def test_no_completed_build_fails_instead_of_guessing(spark, rows, message):
    with pytest.raises(ValueError, match=message):
        runner.bronze_boundary(log_df(spark, rows), "bronze_x.s__t", "lnd_x.s__t")


def test_freshness_fails_an_old_boundary():
    checked = datetime(2026, 1, 9, 13, tzinfo=timezone.utc)
    assert runner.freshness("2026-01-08 23:45:00.000", checked, 3)["status"] == "PASS"
    old = runner.freshness("2026-01-05 00:00:00.000", checked, 3)
    assert (old["check_name"], old["status"], old["criticality"]) == ("load_freshness", "FAIL", "error")


def test_window_ends_at_the_boundary_not_today():
    today = datetime(2026, 10, 29, 9, 0, tzinfo=timezone.utc)
    assert runner.window_end("2024-12-18 00:00:00.000", today) == date(2024, 12, 18)
    assert runner.window_end(None, today) == date(2026, 10, 29)


def test_resolve_window():
    assert runner.resolve_window({}, date(2026, 10, 5)) == (None, None)
    assert runner.resolve_window({"dq_window_days": 30}, date(2026, 10, 5)) == (date(2026, 9, 5), date(2026, 10, 5))


def write_configs(tmp_path):
    """(Landing config path, Bronze config path)."""
    lnd, bronze = tmp_path / "lnd.json", tmp_path / "bronze.json"
    lnd.write_text(json.dumps(LND))
    bronze.write_text(json.dumps(BRONZE))
    return str(lnd), str(bronze)


def dq_args(tmp_path, *extra):
    lnd, bronze = write_configs(tmp_path)
    return ["--config", lnd, "--bronze-config", bronze, "--catalog", "cat", "--run-id", "dq1",
            "--connector-config", "unused", *extra]


def test_diff_inputs_compare_every_row_of_the_differing_days(spark):
    rows = inputs.bronze_through(bronze_df(spark, [
        row("a", D2),                 # in both
        row("b", D2 + MS),            # Bronze only: the source re-stamped its start
        row("c", OLD, D2),            # closed on day 2
        row("d", D3),                 # another day: not compared
    ]), BOUNDARY)
    source = spark.createDataFrame(
        [("a", None, D2, None), ("b", None, D2 + 2 * MS, None), ("c", None, OLD, D2)],
        "id string, part string, __START_AT timestamp, __END_AT timestamp")
    bronze_rows, source_rows = inputs.diff_inputs(rows, source, CONFIG, SCOPE, [date(2026, 1, 2)])
    assert bronze_rows.columns == source_rows.columns == ["id", "part", "__START_AT", "__END_AT"]
    assert sorted((r["id"], r["__START_AT"]) for r in bronze_rows.collect()) == [
        ("a", naive(D2)), ("b", naive(D2 + MS)), ("c", naive(OLD))]
    assert source_rows.count() == 3


def test_diff_inputs_without_days_are_empty(spark):
    rows = inputs.bronze_through(bronze_df(spark, [row("a", D2)]), BOUNDARY)
    bronze_rows, source_rows = inputs.diff_inputs(rows, None, CONFIG, SCOPE, [])
    assert bronze_rows.count() == source_rows.count() == 0


def run_without_boundary(monkeypatch, tmp_path, run):
    """Run a DQ whose Bronze table has no completed build; returns (failed, session, connect_source mock)."""
    from dbx_framework.loads import cli

    args = cli.parse_args(dq_args(tmp_path), connector=True, dq=True)
    session = MagicMock()
    monkeypatch.setattr(runner, "bronze_boundary", MagicMock(side_effect=ValueError("No successful Bronze build")))
    read_source = MagicMock()
    monkeypatch.setattr(runner, "connect_source", read_source)
    _, failed = run(args, session)
    return failed, session, read_source


def test_runner_persists_missing_boundary_as_error(monkeypatch, tmp_path):
    check_input = MagicMock()
    failed, session, read_source = run_without_boundary(
        monkeypatch, tmp_path, lambda args, spark: runner.run(args, "TEST", lambda config: {}, check_input, spark))

    assert failed == {"bronze_load_boundary": "ERROR"}
    read_source.assert_not_called()
    check_input.assert_not_called()
    session.read.option.assert_not_called()  # no time travel
    rows, schema = session.createDataFrame.call_args.args
    assert schema == runner.RESULT_SCHEMA
    result = dict(zip([f.split()[0] for f in runner.RESULT_SCHEMA.split(", ")], rows[0]))
    assert (result["dq_type"], result["source_table"], result["target_table"]) == ("TEST", "S.T", "bronze_x.s__t")
    assert result["target_version"] is None  # no fabricated Bronze version
    assert (result["check_input"], result["check_name"], result["status"]) == (
        "load_log", "bronze_load_boundary", "ERROR")
    session.createDataFrame.return_value.write.mode.return_value.saveAsTable.assert_called_once_with(
        "cat.dbx_framework._dq_results"
    )


def test_the_source_is_read_with_the_dq_queries(spark):
    queries = []
    counts = spark.createDataFrame([("system_day", "START", 2500), ("system_day", "CLOSE", 9000)],
                                   "AXIS string, EVENT_TYPE string, SOURCE_ROWS long")

    def read(query):
        queries.append(query)
        return counts if "SOURCE_ROWS" in query else spark.createDataFrame([], SOURCE_SCHEMA)

    source, scope, columns = runner.read_source(read, CONFIG, SCOPE._replace(bucket=7, buckets=None))
    assert columns == ["ID", "PART", "V", "ST", "EN", "CUR", "AMOUNT"]
    # 2500 rows started in the period: 3 buckets of about 1000, the day number 7 falls into bucket 1.
    assert (scope.bucket, scope.buckets) == (1, 3)
    assert queries == [
        source_queries.schema_query(CONFIG), source_queries.counts_query(CONFIG, columns, scope),
        source_queries.stats_query(CONFIG, scope.lower, scope.upper), source_queries.sample_query(CONFIG, columns, scope),
    ]
    assert set(source) == {"schema", "counts", "stats", "sample"}


def test_the_row_diff_reads_the_source_only_for_differing_days(monkeypatch):
    config, read = {**CONFIG, "dq_diff_days": 2}, MagicMock()
    monkeypatch.setattr(runner, "diff_inputs", MagicMock(return_value=("bronze", "source")))
    monkeypatch.setattr(runner, "differing_days", MagicMock(return_value=[]))
    assert runner.read_diff(read, config, SCOPE, ["ID", "PART"], None, None) == ("bronze", "source", None)
    read.assert_not_called()
    monkeypatch.setattr(runner, "differing_days", MagicMock(return_value=[date(2026, 1, 2)]))
    columns = ["ID", "PART", "V", "ST", "EN", "CUR", "AMOUNT"]
    *_, source_diff = runner.read_diff(read, config, SCOPE, columns, None, None)
    read.assert_called_once_with(source_queries.diff_query(config, columns, SCOPE, [date(2026, 1, 2)]))
    assert source_diff is read.return_value.cache.return_value


def ddl_columns(table):
    ddl = (ROOT / "dbx_framework" / "ddl" / "ddl_dbx_framework.sql").read_text(encoding="utf-8")
    body = re.search(rf"CREATE TABLE IF NOT EXISTS dbx_framework\.{table} \((.*?)\) USING DELTA;", ddl, re.DOTALL)
    assert body, table
    return [line.split()[0] for line in body.group(1).strip().splitlines()]


@pytest.mark.parametrize("table, schema", [("_dq_results", runner.RESULT_SCHEMA), ("_dq_issues", runner.ISSUE_SCHEMA)])
def test_result_schemas_match_their_ddl(table, schema):
    assert [f.split()[0] for f in schema.split(", ")] == ddl_columns(table)


def test_schema_reference_ignores_nullability(spark):
    from pyspark.sql.types import LongType, StructField, StructType

    source = spark.createDataFrame([], StructType([StructField("v", LongType(), False)]))  # NOT NULL in Snowflake
    reference = inputs.nullable_schema(source)
    assert [(f.name, f.dataType, f.nullable) for f in reference.schema] == [("v", LongType(), True)]
