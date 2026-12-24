"""The DataFrames a DQ run of a Bronze SCD2 table checks, whatever engine runs the rules.

The source is compared with Bronze: Snowflake rebuilds the rows Bronze holds for the source at the boundary
(dbx_framework/dq/source_queries.py, islands_sql) and returns only counts, a one-row summary, its schema and one
sample bucket. Bronze is cut at the same boundary (bronze_through): its DELETED rows (removed in the source) are no
rows of the source, a row started after the boundary is not checked yet, and an end after it is still open.
One input per step of the run:
  counts:  Bronze rows started and closed per day, Bronze vs source, by system time and by the business date of
           the window; rows started and closed on the same day are counted apart too
  diff:    with dq_diff_days: every row (business keys, start, end) on the days where the counts differ
  bronze:  the Bronze table itself: key parts, one row per key and start, valid intervals and statuses, no overlap,
           columns and types vs the source, DELETED rows reported
  sample:  the Bronze rows of one sample bucket vs the same rows built from the source, every column
  sample_same_day: the rows of that bucket started and closed on the same day, which sample leaves out
  source:  the source itself: one row of problem counts
Kept free of engine imports, so the inputs are unit tested with plain PySpark.
"""
from collections import namedtuple

from pyspark.sql import Window, functions as F

from dbx_framework.config.configs import DELTA, FULL_RELOAD, ConfigError
from dbx_framework.dq.source_queries import (
    CLOSE, REPORT_DAY, SCD2, START, SYSTEM_DAY, diff_columns, sample_column, spark_sample_bucket,
)
from dbx_framework.loads.lnd_history import lnd_column
from dbx_framework.pipelines.scd2 import bronze_columns


# Bronze rows compared per run by default: the period is split into buckets of about this size (sample_buckets).
SAMPLE_ROWS = 1000
# Days a boundary may be old before load_freshness fails: covers a weekend without loads.
FRESHNESS_DAYS = 3
# The order of the DQ steps: row counts and the rows behind them (diff, optional), the Bronze table, the sample and
# its same-day rows, the source itself.
INPUT_ORDER = ("counts", "diff", "bronze", "sample", "sample_same_day", "source")
DELETED = "DELETED"

# What one DQ run checks. boundary: completed_through; (lower, upper]: the system-time period of the counts and the
# sample; report_from/report_to: the dq_window_column dates (None without a window); bucket of buckets: the sample
# (runner.read_source sets buckets from the source counts and reduces bucket modulo it).
Scope = namedtuple("Scope", "boundary lower upper report_from report_to bucket buckets")


def dq_config(lnd, bronze):
    """The config a Bronze DQ reads: the Landing config (source, versions, ignore_changes_in: what scd2 tracks) with
    the Bronze table, its business keys and casts. lnd_table / lnd_dataset name the Landing table Bronze is built from."""
    return {**lnd, "lnd_table": lnd["target_table"], "lnd_dataset": lnd["dataset"],
            "target_table": bronze["target_table"], "business_keys": bronze["business_keys"],
            "casts": bronze.get("casts", {})}


def source_typed(source):
    """Source rows with Landing names, as the loader writes them; every column kept, version_end included."""
    return source.select(*[lnd_column(c) for c in source.columns])


def _ts(value):
    return F.lit(value).cast("timestamp")


def sample_buckets(rows, sample_rows):
    """Buckets of about `sample_rows` rows each for `rows` rows in the period; at least one."""
    return max(1, -(-int(rows) // int(sample_rows)))


def bronze_through(bronze, boundary):
    """The Bronze rows of the source at the boundary: not DELETED, started by it; an end after it is still open.

    Bronze is read as it is now, not at the version of the build (no time travel): a later build only adds rows
    started after the boundary or ends after it, which this cut takes back, and a row it marked DELETED is gone
    from the source too.
    """
    at, end = _ts(boundary), F.col("__END_AT")
    return (bronze.where((F.col("__STATUS") != DELETED) & (F.col("__START_AT") <= at))
            .withColumn("__END_AT", F.when(end <= at, end)))


def same_day():
    """Condition on Bronze rows: started and closed on one day (UTC). An open row is none: false, never NULL."""
    return F.to_date("__START_AT").eqNullSafe(F.to_date("__END_AT"))


def bronze_counts(rows, config, scope):
    """axis, day, event_type, target_rows, target_same_day_rows of the cut Bronze rows, counted as counts_query
    counts the source."""
    start, end = F.col("__START_AT"), F.col("__END_AT")

    def per_day(df, axis, day, event_type):
        return df.groupBy(F.lit(axis).alias("axis"), day.alias("day"), F.lit(event_type).alias("event_type")).agg(
            F.count(F.lit(1)).cast("long").alias("target_rows"),
            F.count(F.when(same_day(), 1)).cast("long").alias("target_same_day_rows"))

    def in_period(column):
        return (column > _ts(scope.lower)) & (column <= _ts(scope.upper))

    parts = [
        per_day(rows.where(in_period(start)), SYSTEM_DAY, F.to_date(start), START),
        per_day(rows.where(in_period(end)), SYSTEM_DAY, F.to_date(end), CLOSE),
    ]
    if scope.report_from is not None:
        day = F.col(config["dq_window_column"])
        dates = rows.where(day.between(F.lit(scope.report_from).cast("date"), F.lit(scope.report_to).cast("date")))
        parts += [per_day(dates, REPORT_DAY, day, START), per_day(dates.where(end.isNotNull()), REPORT_DAY, day, CLOSE)]
    out = parts[0]
    for part in parts[1:]:
        out = out.unionByName(part)
    return out


# source_rows, target_rows: every row; *_same_day_rows: those of them started and closed on one day.
COUNT_COLUMNS = ("source_rows", "target_rows", "source_same_day_rows", "target_same_day_rows")


def count_comparison(source_counts, target_counts):
    """axis, day, event_type and COUNT_COLUMNS: every day either side counted, a missing side as 0."""
    source = source_counts.toDF(*[c.lower() for c in source_counts.columns]).select(
        "axis", F.col("day").cast("date").alias("day"), "event_type",
        *[F.col(c).cast("long").alias(c) for c in COUNT_COLUMNS if c.startswith("source_")],
    )
    return (
        source.join(target_counts, ["axis", "day", "event_type"], "full_outer")
        .select("axis", "day", "event_type", *[F.coalesce(c, F.lit(0)).alias(c) for c in COUNT_COLUMNS])
    )


def _count_differences():
    """(rows, same-day rows): how far Bronze and source are apart on a day, what row_counts and
    row_counts_same_day compare. The first leaves the same-day rows out."""
    same = F.col("source_same_day_rows") - F.col("target_same_day_rows")
    return F.abs(F.col("source_rows") - F.col("target_rows") - same), F.abs(same)


def count_totals(counts):
    """source_rows, target_rows and metrics of the counts input, for _dq_results of every outcome, PASS included.

    The totals are the rows started in the period (system_day START), same-day rows included. metrics: per axis and
    event type the totals, the same-day rows of them, the days counted and the days where Bronze and source differ.
    """
    regular, same = _count_differences()
    rows = counts.groupBy("axis", "event_type").agg(
        *[F.sum(c).alias(c) for c in COUNT_COLUMNS],
        F.count(F.lit(1)).alias("days"),
        F.sum(((regular > 0) | (same > 0)).cast("long")).alias("differing_days"),
    ).collect()
    metrics = {f"{r['axis']} {r['event_type']}": {k: int(r[k]) for k in (*COUNT_COLUMNS, "days", "differing_days")}
               for r in sorted(rows, key=lambda r: (r["axis"], r["event_type"]))}
    main = metrics.get(f"{SYSTEM_DAY} {START}") or {}
    return {"source_rows": main.get("source_rows", 0), "target_rows": main.get("target_rows", 0),
            "metrics": metrics}


def input_totals(name, df):
    """What _dq_results shows of an input besides the rule outcome: the counts totals, nothing for other inputs."""
    return count_totals(df) if name == "counts" else {}


def differing_days(counts, limit):
    """Up to `limit` days where Bronze and source differ on the system_day axis, the largest differences first.

    Days that differ only in same-day rows (a warning) come after the days that fail row_counts.
    """
    regular, same = _count_differences()
    rows = (
        counts.where((F.col("axis") == SYSTEM_DAY) & ((regular > 0) | (same > 0)))
        .groupBy("day").agg(F.sum(regular).alias("regular"), F.sum(same).alias("same"))
        .orderBy(F.col("regular").desc(), F.col("same").desc(), "day").limit(int(limit)).collect()
    )
    return sorted(r["day"] for r in rows)


def unquoted(df):
    """The Snowflake result with its column names as the query wrote them.

    islands_sql names its columns as quoted lower case identifiers ("block_id"); the Spark connector keeps the
    quotes in such a name (without keep_column_case), so the Bronze names would not resolve.
    """
    def name(column):
        quoted = len(column) > 1 and column.startswith('"') and column.endswith('"')
        return column[1:-1].replace('""', '"') if quoted else column

    return df.toDF(*[name(c) for c in df.columns])


def expected_rows(source_rows, config):
    """Bronze rows built in Snowflake (islands_sql, Bronze names) with the casts of the Bronze config."""
    source_rows, casts = unquoted(source_rows), config["casts"]
    return source_rows.select(*[F.col(f"`{c}`").cast(casts[c]).alias(c) if c in casts else F.col(f"`{c}`")
                                for c in source_rows.columns])


def diff_inputs(rows, source_diff, config, scope, days):
    """(Bronze rows, source rows) of `days`: started or closed on them in the period; business keys, start, end.

    The rows behind the days where row_counts differs: compared by business keys and start, so a row on one side
    only or with another end is reported.
    """
    columns = diff_columns(config)
    if not days:
        none = rows.select(*columns).limit(0)
        return none, none

    def on_days(column):
        return F.to_date(column).isin(list(days)) & (column > _ts(scope.lower)) & (column <= _ts(scope.upper))

    bronze = rows.where(on_days(F.col("__START_AT")) | on_days(F.col("__END_AT"))).select(*columns)
    return bronze, expected_rows(source_diff, config).select(*columns)


def bronze_sample(rows, config, scope):
    """The cut Bronze rows of the sample bucket started in the period: the rows sample_query builds in Snowflake."""
    bucket, start = F.expr(spark_sample_bucket(sample_column(config), scope.buckets)), F.col("__START_AT")
    return rows.where((start > _ts(scope.lower)) & (start <= _ts(scope.upper)) & (bucket == scope.bucket))


def bronze_history(bronze, config):
    """Every Bronze row with __NEXT_START_AT: the start of the next row of its business key that is not DELETED
    (NULL for the last one and for DELETED rows), so an overlap or a second open row is seen on one row."""
    live = F.col("__STATUS") != DELETED
    by_key = Window.partitionBy(*config["business_keys"], live).orderBy("__START_AT")
    return bronze.withColumn("__NEXT_START_AT", F.when(live, F.lead("__START_AT").over(by_key)))


def bronze_window(bronze, config, scope):
    """Bronze in the DQ window of dq_window_column (all of it without a window): whole business keys."""
    if scope.report_from is None:
        return bronze
    day = F.col(config["dq_window_column"])
    return bronze.where(day.between(F.lit(scope.report_from).cast("date"), F.lit(scope.report_to).cast("date")))


def nullable_schema(df):
    """An empty DataFrame with the columns and types of df, every column nullable.

    The schema check compares names and types: Snowflake NOT NULL columns land in nullable Delta columns, and
    a strict schema comparison would report every one of them.
    """
    from pyspark.sql.types import StructField, StructType

    schema = StructType([StructField(f.name, f.dataType, True, f.metadata) for f in df.schema.fields])
    return df.sparkSession.createDataFrame([], schema)


def expected_schema(source_schema, config):
    """The columns and types Bronze must have for the source: scd2.bronze_columns of the source columns, the
    version start and end as __START_AT / __END_AT, the casts applied."""
    typed, casts = source_typed(source_schema), config["casts"]

    def column(name):
        if name in SCD2:
            return F.col(config["version_start" if name == "__START_AT" else "version_end"]).alias(name)
        if name == "__STATUS":
            return F.lit(None).cast("string").alias(name)
        return F.col(name).cast(casts[name]).alias(name) if name in casts else F.col(name)

    return nullable_schema(typed.select(*[column(c) for c in bronze_columns(typed.columns, config, config)]))


def dq_inputs(bronze, source, config, scope):
    """Return (inputs, ref_dfs): the DataFrames checked per input and the reference DataFrames rules name.

    bronze: the Bronze table, cut here at the boundary.
    source: the Snowflake results of source_queries: "schema" (no rows), "counts", "stats" (one row), "sample".
    """
    rows = bronze_through(bronze, scope.boundary)
    stats = source["stats"]
    # Split by the day of start and end: a row that is same-day on one side only is missing in both comparisons,
    # so a wrong end of a longer row still fails sample_rows.
    sample, source_sample = bronze_sample(rows, config, scope), expected_rows(source["sample"], config)
    inputs = {
        "counts": count_comparison(source["counts"], bronze_counts(rows, config, scope)),
        "bronze": bronze_history(bronze_window(bronze, config, scope), config),
        "sample": sample.where(~same_day()),
        "sample_same_day": sample.where(same_day()),
        "source": stats.toDF(*[c.lower() for c in stats.columns]),
    }
    ref_dfs = {
        "source_schema": expected_schema(source["schema"], config),
        "source_sample": source_sample.where(~same_day()),
        "source_sample_same_day": source_sample.where(same_day()),
    }
    return inputs, ref_dfs


def ordered(rules_by_input):
    """The inputs in the order a DQ run checks them (INPUT_ORDER), whatever order they were written in."""
    return [(name, rules_by_input[name]) for name in INPUT_ORDER if name in rules_by_input]


# Keys of a DQX config dq/<bronze schema>/<table>/dqx.json; the DQ code reads them as dq_<key>.
DQ_CONFIG_KEYS = (
    "null_key_part_columns", "window_column", "window_days", "sample_rows", "sample_column", "diff_days",
    "freshness_days", "checks",
)


def with_dq_config(config, dq):
    """The DQ config with the DQX config of the table: its keys become dq_<key>.

    The load configs keep what the loaders need (keys, versions, ignore_changes_in, casts), which DQ also reads;
    the DQ settings live apart in dq/ (see dq/README.md). An unknown key is rejected, as a typo would switch a rule
    off.
    """
    unknown = sorted(set(dq) - set(DQ_CONFIG_KEYS))
    if unknown:
        raise ValueError(f"Unknown DQX config keys {unknown}; allowed: {list(DQ_CONFIG_KEYS)}")
    return {**config, **{f"dq_{key}": value for key, value in dq.items()}}


def _positive(config, key):
    value = config[key]
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise ConfigError(f"{key} must be a positive integer", [key])


def validate(config):
    """Fail fast on a DQ config error of the inputs, before any data is read."""
    # Bronze SCD2 is built from source versions (scd2.versions_sql): a delta or a versioned full_reload Landing.
    versioned = config["load_type"] == DELTA or (config["load_type"] == FULL_RELOAD and "version_key" in config)
    if not versioned:
        raise ConfigError("Bronze DQ needs a versioned Landing: load_type delta, or full_reload with version_key",
                          ["load_type"])
    window = config.get("dq_window_column")
    if bool(window) != ("dq_window_days" in config):
        raise ConfigError("dq_window_column and dq_window_days go together", ["dq_window_column", "dq_window_days"])
    # The window selects whole keys, so every row of a key is checked or none.
    if window and window not in config["business_keys"]:
        raise ConfigError(f"dq_window_column {window!r} must belong to business_keys", ["dq_window_column"])
    # The sample selects whole keys too: their islands are complete on both sides.
    if sample_column(config) not in config["business_keys"]:
        raise ConfigError(f"dq_sample_column {sample_column(config)!r} must belong to business_keys",
                          ["dq_sample_column"])
    for key in ("dq_sample_rows", "dq_diff_days", "dq_freshness_days"):
        if key in config:
            _positive(config, key)
