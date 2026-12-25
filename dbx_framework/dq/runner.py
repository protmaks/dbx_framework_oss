"""Daily DQ of a Bronze SCD2 table: Bronze at its last build against the source, any rule engine.

Bronze is built from Landing (dbx_framework/pipelines/scd2.py), Landing from the source; DQ compares the two ends. The source
is never downloaded: Snowflake rebuilds the Bronze rows of the source and returns counts, a summary, its schema and
one sample bucket (dbx_framework/dq/source_queries.py); the period and the bucket come from dq_scope(), the checked
DataFrames from dbx_framework/dq/inputs.py. An engine (dbx_framework/dq/dqx) gives the rules per input and checks one
input; run() persists one _dq_results row per rule and up to ISSUE_SAMPLE failed rows per rule to _dq_issues with
the engine's dq_type.
"""
from datetime import date, datetime, timedelta, timezone
import json

from pyspark.sql import SparkSession, functions as F

from dbx_framework.config.configs import load_load_config, read_json
from dbx_framework.core.plugins import connect_source, environment_of, governance_of
from dbx_framework.dq.inputs import (
    FRESHNESS_DAYS, SAMPLE_ROWS, Scope, bronze_through, diff_inputs, differing_days, dq_config, dq_inputs, input_totals, ordered,
    sample_buckets, validate, with_dq_config,
)
# The result tables are shared with the SQL checks of Silver and Gold (dbx_framework/dq/sql); re-exported for the engines.
from dbx_framework.dq.results import (  # noqa: F401
    ERROR, FAILED, ISSUE_SAMPLE, ISSUE_SCHEMA, ISSUES_TABLE, RESULT_SCHEMA, RESULTS_TABLE, WARN, outcome,
)
from dbx_framework.dq.source_queries import (
    START, SYSTEM_DAY, counts_query, diff_query, sample_query, schema_query, stats_query,
)
from dbx_framework.observability import SRC_LND, LND_BRONZE, log, step, table_version
from dbx_framework.pipelines.scd2 import with_classified


# The loader of the Landing config the DQ job passes (--config): the source and its versions.
LOADER = "snowflake_to_table_history"
# The plugin the source is read with: the queries of source_queries are Snowflake SQL.
SOURCE = "snowflake"


def resolve_window(config, today):
    """Return (from, to) dates, or (None, None) when the dataset has no DQ window."""
    if "dq_window_days" not in config:
        return None, None
    return today - timedelta(days=config["dq_window_days"]), today


def window_end(completed_through, checked_at):
    """Last day of the DQ window: the boundary date, so a load behind today is checked on the business dates it
    has loaded, not on recent dates it has not reached."""
    return date.fromisoformat(completed_through[:10]) if completed_through else checked_at.date()


def dq_scope(config, completed_through, checked_at, period_from="", period_to="", sample_bucket=""):
    """What one run checks (inputs.Scope).

    The period: period_from/period_to (dates, both axes) or the last dq_window_days up to the boundary date; without
    either, the whole history. Its system-time part ends at the boundary. The sample bucket: the given one, or the
    day number of the run, so daily runs walk through every bucket; read_source sets the number of buckets.
    """
    first, last = resolve_window(config, window_end(completed_through, checked_at))
    first = date.fromisoformat(period_from) if period_from else first
    last = date.fromisoformat(period_to) if period_to else last
    lower = f"{first.isoformat()} 00:00:00.000" if first else config.get("initial_from", "1900-01-01 00:00:00.000")
    upper = completed_through
    if last is not None:
        upper = min(upper, f"{(last + timedelta(days=1)).isoformat()} 00:00:00.000")
    report_from, report_to = (first, last) if config.get("dq_window_column") and first and last else (None, None)
    bucket = int(sample_bucket) if sample_bucket != "" else checked_at.date().toordinal()
    return Scope(completed_through, lower, upper, report_from, report_to, bucket, None)


def _latest(logs, condition, *columns):
    return (logs.where((F.col("status") == "SUCCESS") & F.col("finished_at").isNotNull() & condition)
            .orderBy(F.col("finished_at").desc()).select(*columns).first())


def bronze_boundary(logs, bronze_dataset, lnd_dataset):
    """completed_through of the Bronze table: the source window_to of the Landing load its latest build read.

    The Bronze build logs the Landing load_id it read (sources of its lnd_bronze row, latest_loads); that src_lnd load
    logged the source window it completed. A failed or running build or Landing load cannot advance the boundary.
    """
    build = _latest(logs, (F.col("step") == LND_BRONZE) & (F.col("dataset") == bronze_dataset), "load_id", "sources")
    if build is None:
        raise ValueError(f"No successful Bronze build of {bronze_dataset}")
    lnd_load = json.loads(build["sources"] or "{}").get(lnd_dataset)
    if not lnd_load:
        raise ValueError(f"Bronze build {build['load_id']} of {bronze_dataset} names no {lnd_dataset} load")
    row = _latest(logs, (F.col("step") == SRC_LND) & (F.col("dataset") == lnd_dataset)
                  & (F.col("load_id") == lnd_load) & F.col("window_to").isNotNull(), "window_to")
    if row is None:
        raise ValueError(f"No successful {lnd_dataset} load {lnd_load} with a window (read by {bronze_dataset})")
    # Reject malformed timestamps rather than letting a NULL Spark cast make checks pass.
    datetime.fromisoformat(row["window_to"])
    return row["window_to"]


def freshness(completed_through, checked_at, days):
    """load_freshness outcome: FAIL when the boundary is more than `days` days old. A build that stopped advancing
    would otherwise pass every day on the same old rows."""
    rule = {"name": "load_freshness", "criticality": ERROR, "check": {"function": f"boundary age <= {days} days"}}
    at = datetime.fromisoformat(completed_through)
    at = at if at.tzinfo else at.replace(tzinfo=timezone.utc)  # the loader logs source time in UTC
    age = checked_at - at
    if age > timedelta(days=days):
        return outcome(rule, "FAIL", 1, f"boundary {completed_through} is {age} old, more than {days} days")
    return outcome(rule, "PASS", 0, f"boundary {completed_through} is {age} old")


def read_source(read, config, scope):
    """The Snowflake side of the DQ (source_queries), read with read(query), and the scope with its sample buckets.

    Small results only, cached as every rule reads them. The schema comes first: the other queries select its
    columns. The Bronze rows of the period (system_day START counts) are split into buckets of about
    dq_sample_rows rows, so the sample has that size whatever the period.
    """
    schema = read(schema_query(config))
    columns = schema.columns
    counts = read(counts_query(config, columns, scope)).cache()
    rows = (counts.where((F.col("AXIS") == SYSTEM_DAY) & (F.col("EVENT_TYPE") == START))
            .agg(F.sum("SOURCE_ROWS")).first()[0] or 0)
    buckets = sample_buckets(rows, config.get("dq_sample_rows", SAMPLE_ROWS))
    scope = scope._replace(bucket=scope.bucket % buckets, buckets=buckets)
    source = {
        "schema": schema,
        "counts": counts,
        "stats": read(stats_query(config, scope.lower, scope.upper)).cache(),
        "sample": read(sample_query(config, columns, scope)).cache(),
    }
    return source, scope, columns


def read_diff(read, config, scope, columns, counts, rows):
    """(Bronze rows, source rows, the cached Snowflake result or None) of the diff step: every row of up to
    dq_diff_days days where the counts differ. Without such days nothing is read from Snowflake."""
    days = differing_days(counts, config["dq_diff_days"])
    log(f"Row diff on {len(days)} differing days: {[day.isoformat() for day in days]}")
    query = diff_query(config, columns, scope, days)
    source_diff = read(query).cache() if query else None
    bronze_rows, source_rows = diff_inputs(rows, source_diff, config, scope, days)
    return bronze_rows, source_rows, source_diff


def run(args, dq_type, plan, check_input, spark=None):
    """Run and persist the DQ of one dataset, returning the outcomes and the failed rules.

    plan(config): the engine's rules per input, rejected before any data is read when invalid.
    check_input(df, rules, ref_dfs): (outcomes, failed rows (check_name, criticality, message, row_data)) of one
    input; an engine turns an exception into ERROR outcomes rather than failing the run.
    """
    spark = spark or SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # The Landing config names the source and its versions, the Bronze config the table, its keys and casts.
    config = dq_config(load_load_config(args.config, "lnd"), load_load_config(args.bronze_config, "bronze"))
    # The DQ settings of the table: dq/<bronze schema>/<table>/dqx.json (dq/README.md).
    if getattr(args, "dq_config", ""):
        config = with_dq_config(config, read_json(args.dq_config))
    validate(config)
    rules_by_input = plan(config)

    target_table = config["target_table"]
    bronze_name = f"{args.catalog}.{target_table}"
    checked_at = datetime.now(timezone.utc)

    version, completed_through, outcomes = None, None, []
    window_from = window_to = None

    def persist(step_outcomes, step_issues):
        """Append the rows of one step right away: a later step that hangs or fails keeps the earlier results."""
        rows = [
            (checked_at, args.run_id, dq_type, config["source_table"], target_table, version,
             completed_through, window_from, window_to, o["check_input"], o["check_name"], o["check_function"],
             o["criticality"], o["status"], o["failed_rows"], o.get("source_rows"), o.get("target_rows"),
             json.dumps(o["metrics"]) if o.get("metrics") else None, o["details"])
            for o in step_outcomes
        ]
        for row in rows:
            print(json.dumps(row, default=str), flush=True)
        spark.createDataFrame(rows, RESULT_SCHEMA).write.mode("append").saveAsTable(f"{args.catalog}.{RESULTS_TABLE}")
        if step_issues:
            spark.createDataFrame(step_issues, ISSUE_SCHEMA).write.mode("append").saveAsTable(
                f"{args.catalog}.{ISSUES_TABLE}")
        outcomes.extend(step_outcomes)

    try:
        boundary = bronze_boundary(spark.table(f"{args.catalog}.dbx_framework._load_log"), target_table,
                                   config["lnd_dataset"])
        # The version Bronze has now, after the boundary, for _dq_results. No time travel: a table unchanged for
        # longer than delta.deletedFileRetentionDuration cannot be read at a version, even its last one. A build
        # committing during the run only adds what the cut at the boundary takes back (inputs.bronze_through).
        version = table_version(spark, bronze_name)
        if version < 0:
            raise ValueError(f"{bronze_name} does not exist")
        completed_through = boundary
    except Exception as error:
        # Missing state must be persisted as ERROR, never reported as an empty successful check.
        rule = {"name": "bronze_load_boundary", "criticality": ERROR, "check": {"function": "load_log"}}
        persist([dict(outcome(rule, "ERROR", 0, f"{type(error).__name__}: {error}"), check_input="load_log")], [])

    if completed_through is not None:
        persist([dict(freshness(completed_through, checked_at, config.get("dq_freshness_days", FRESHNESS_DAYS)),
                      check_input="load_log")], [])
        scope = dq_scope(config, completed_through, checked_at, args.period_from, args.period_to, args.sample_bucket)
        window_from, window_to = date.fromisoformat(scope.lower[:10]), date.fromisoformat(scope.upper[:10])
        # The columns the build left out for the data owner are no difference from the source.
        config = with_classified(config, governance_of(environment_of(args.connector_config)))
        read = connect_source(SOURCE, spark, args.connector_config)
        source, scope, columns = read_source(read, config, scope)
        log(f"DQ {target_table}: Bronze version {version} through {completed_through}, scope {scope._asdict()}")
        bronze = spark.table(bronze_name)
        cached = list(source.values())
        try:
            inputs, ref_dfs = dq_inputs(bronze, source, config, scope)
            if "diff" in rules_by_input:
                # The diff step picks its days from the counts: computed once for both steps.
                inputs["counts"] = inputs["counts"].cache()
                cached.append(inputs["counts"])
            # One step per input, in INPUT_ORDER: its log lines in the task output, its rows in _dq_results.
            for name, rules in ordered(rules_by_input):
                if name == "diff":
                    try:
                        inputs["diff"], ref_dfs["source_diff"], source_diff = read_diff(
                            read, config, scope, columns, inputs["counts"],
                            bronze_through(bronze, scope.boundary))
                    except Exception as error:
                        details = f"{type(error).__name__}: {error}"
                        persist([dict(outcome(rule, "ERROR", 0, details), check_input=name) for rule in rules], [])
                        continue
                    if source_diff is not None:
                        cached.append(source_diff)
                with step(f"check {name}", rules=len(rules)) as s:
                    found, sample = check_input(inputs[name], rules, ref_dfs)
                    s.update({o["check_name"]: o["status"] for o in found})
                    # The numbers behind the outcome, so a PASS shows what was compared. An input that cannot be
                    # read has ERROR outcomes already: its rows are kept without totals.
                    try:
                        totals = input_totals(name, inputs[name])
                    except Exception as error:
                        log(f"No totals for {name}: {type(error).__name__}: {error}")
                        totals = {}
                    s.update({k: v for k, v in totals.items() if k != "metrics"})
                persist([dict(o, check_input=name, **totals) for o in found],
                        [(checked_at, args.run_id, dq_type, target_table, name, *row) for row in sample])
        finally:
            for df in cached:
                df.unpersist()

    failed = {o["check_name"]: o["status"] for o in outcomes if o["status"] in FAILED}
    return outcomes, failed
