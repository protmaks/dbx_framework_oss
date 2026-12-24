"""The DQ rules run through the real DQX engine: skipped when databricks-labs-dqx is not installed."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")
dqx_engine = pytest.importorskip("databricks.labs.dqx.engine")

from dbx_framework.dq import inputs
from dbx_framework.dq.dqx.rules import checks
from dbx_framework.dq.dqx.run_dq import RESULT_COLUMNS, run_input
from tests.unit.test_bronze_dq import (
    BOUNDARY, BRONZE_DQ_CONFIGS, BRONZE_SCHEMA, CONFIG, SOURCE_SCHEMA, shipped_dq_config,
)


D1 = datetime(2026, 1, 1, 10, tzinfo=timezone.utc)
D2 = datetime(2026, 1, 2, 10, tzinfo=timezone.utc)
MS = timedelta(milliseconds=1)
SCOPE = inputs.Scope(BOUNDARY, "2025-12-31 00:00:00.000", BOUNDARY, None, None, 0, 1)  # one bucket: all rows
COUNTS_SCHEMA = "AXIS string, DAY date, EVENT_TYPE string, SOURCE_ROWS long, SOURCE_SAME_DAY_ROWS long"
STATS_SCHEMA = (
    "NULL_VERSION_KEYS long, DUPLICATE_VERSIONS long, INVERTED_INTERVALS long, NULL_VERSION_STARTS long, "
    "ZERO_LENGTH_VERSIONS long"
)
SAMPLE_SCHEMA = "id string, part string, __START_AT timestamp, __END_AT timestamp, amount decimal(38,0)"


def bronze_row(key, part, start, end=None, status=None, amount=1):
    return (key, part, start, end, status or ("ACTIVE" if end is None else "INACTIVE"), amount)


# Key a closed on day 2 and reopened with another amount; key b open since day 2.
CLEAN_BRONZE = [bronze_row("a", None, D1, D2), bronze_row("a", None, D2, amount=2), bronze_row("b", "p", D2)]
CLEAN_COUNTS = [("system_day", date(2026, 1, 1), "START", 1, 0), ("system_day", date(2026, 1, 2), "START", 2, 0),
                ("system_day", date(2026, 1, 2), "CLOSE", 1, 0)]
CLEAN_SAMPLE = [("a", None, D1, D2, Decimal(1)), ("a", None, D2, None, Decimal(2)), ("b", "p", D2, None, Decimal(1))]


@pytest.fixture(scope="module")
def engine(spark):
    from databricks.labs.dqx.config import ExtraParams

    try:
        return dqx_engine.DQEngine(
            MagicMock(), spark=spark, extra_params=ExtraParams(result_column_names=RESULT_COLUMNS)
        )
    except Exception as error:  # the engine may insist on a real workspace client
        pytest.skip(f"DQX engine cannot be built locally: {error}")


def statuses(spark, engine, bronze=CLEAN_BRONZE, counts=CLEAN_COUNTS, sample=CLEAN_SAMPLE, stats=(0, 0, 0, 0, 0),
             schema=SOURCE_SCHEMA):
    """{rule: (status, failed rows, details, sampled issue rows of its input)} of one DQ run in step order."""
    source = {
        "schema": spark.createDataFrame([], schema),
        "counts": spark.createDataFrame(counts, COUNTS_SCHEMA),
        "stats": spark.createDataFrame([stats], STATS_SCHEMA),
        "sample": spark.createDataFrame(sample, SAMPLE_SCHEMA),
    }
    found_inputs, refs = inputs.dq_inputs(spark.createDataFrame(bronze, BRONZE_SCHEMA), source, CONFIG, SCOPE)
    found = {}
    for name, rules in inputs.ordered(checks(CONFIG)):
        outcomes, issue_rows = run_input(engine, found_inputs[name], rules, refs)
        found.update({o["check_name"]: (o["status"], o["failed_rows"], o["details"], issue_rows) for o in outcomes})
    return found


@pytest.mark.parametrize("path", BRONZE_DQ_CONFIGS, ids=lambda p: p.parent.name)
def test_dqx_accepts_the_rules_of_every_shipped_config(path):
    for name, rules in checks(shipped_dq_config(path)).items():
        status = dqx_engine.DQEngine.validate_checks(rules)
        assert not status.has_errors, (name, status.errors)


def test_consistent_bronze_passes_every_rule(spark, engine):
    found = statuses(spark, engine)
    assert {name: s[:3] for name, s in found.items() if s[0] != "PASS"} == {}


def test_a_day_with_other_counts_fails_row_counts_and_names_the_day(spark, engine):
    counts = [*CLEAN_COUNTS[:2], ("system_day", date(2026, 1, 2), "CLOSE", 3, 0)]
    status, failed, _, issue_rows = statuses(spark, engine, counts=counts)["row_counts"]
    assert (status, failed) == ("FAIL", 1)
    assert json.loads(issue_rows[0]["row_data"])["event_type"] == "CLOSE"


def test_a_sampled_value_difference_fails_sample_rows(spark, engine):
    sample = [("a", None, D1, D2, Decimal(5)), *CLEAN_SAMPLE[1:]]  # another amount of the first row of a
    status, failed, _, _ = statuses(spark, engine, sample=sample)["sample_rows"]
    assert (status, failed) == ("FAIL", 1)


def test_a_row_started_and_closed_on_one_day_missing_in_bronze_only_warns(spark, engine):
    counts = [CLEAN_COUNTS[0], ("system_day", date(2026, 1, 2), "START", 3, 1),
              ("system_day", date(2026, 1, 2), "CLOSE", 2, 1)]
    sample = [*CLEAN_SAMPLE, ("c", None, D2, D2 + MS, Decimal(1))]
    found = statuses(spark, engine, counts=counts, sample=sample)
    assert {name: s[:2] for name, s in found.items() if s[0] != "PASS"} == {
        "row_counts_same_day": ("WARN", 2), "sample_rows_same_day": ("WARN", 1)}


def test_a_row_closed_on_one_day_in_the_source_but_open_in_bronze_fails(spark, engine):
    # b is still open in Bronze: a missed close, not a same-day row of both sides.
    counts = [CLEAN_COUNTS[0], ("system_day", date(2026, 1, 2), "START", 2, 1),
              ("system_day", date(2026, 1, 2), "CLOSE", 2, 1)]
    sample = [*CLEAN_SAMPLE[:2], ("b", "p", D2, D2 + MS, Decimal(1))]
    found = statuses(spark, engine, counts=counts, sample=sample)
    assert found["row_counts"][0] == "FAIL" and found["sample_rows"][0] == "FAIL"


def test_source_problem_counts_fail_their_rules(spark, engine):
    found = statuses(spark, engine, stats=(0, 2, 1, 0, 3))
    # Inverted versions are dropped by Bronze: reported only.
    assert found["source_duplicate_versions"][0] == "FAIL" and found["source_inverted_interval"][0] == "WARN"
    assert found["source_null_version_key"][0] == "PASS" and found["source_zero_length_versions"][0] == "WARN"


def test_bronze_integrity_rules(spark, engine):
    bronze = [
        *CLEAN_BRONZE,
        bronze_row(None, None, D1),                       # a NULL key part
        bronze_row("c", None, D1), bronze_row("c", None, D2),  # two open rows of one key: overlap
        bronze_row("d", None, D2, D1),                    # ends before it starts
        bronze_row("e", None, D1, D2, status="ACTIVE"),   # closed but ACTIVE
        bronze_row("f", None, D1, D2, status="DELETED"),  # removed in the source
    ]
    found = statuses(spark, engine, bronze=bronze)
    assert found["null_key_part_id"][:2] == ("FAIL", 1)
    assert found["overlapping_rows"][:2] == ("FAIL", 1)
    assert found["invalid_interval"][:2] == ("FAIL", 1)
    assert found["invalid_status"][:2] == ("FAIL", 1)
    assert found["deleted_versions"][:2] == ("WARN", 1)
    assert found["duplicate_rows"][0] == "PASS"


def test_a_repeated_key_and_start_fails_duplicate_rows(spark, engine):
    bronze = [*CLEAN_BRONZE, bronze_row("b", "p", D2, status="DELETED")]
    assert statuses(spark, engine, bronze=bronze)["duplicate_rows"][0] == "FAIL"


def test_new_source_column_not_in_bronze_fails_schema_drift(spark, engine):
    found = statuses(spark, engine, schema=f"{SOURCE_SCHEMA}, NEW_COL string")
    assert found["schema_drift"][0] in ("FAIL", "ERROR")
