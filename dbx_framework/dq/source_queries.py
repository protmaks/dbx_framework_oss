"""Snowflake queries of the Bronze DQ: everything is aggregated or sampled inside Snowflake, so DQ never downloads the
source table.

The source is compared with Bronze, not with Landing: islands_sql rebuilds in Snowflake the rows Bronze holds for the
source at the boundary, the way dbx_framework/pipelines/scd2.py builds them from Landing:
  - start and end are cut to microseconds, as Landing holds them (Spark timestamps), before any comparison;
  - a version with start >= end is no version (Landing keeps it, Bronze drops it);
  - a version started after the boundary is not there yet; one closed after it is still open (end NULL);
  - consecutive versions of a business key with equal tracked columns and no gap are one row (an island), from the
    start of its first version to the end of its last one.
Its columns carry the Bronze names (snake_case of the source column, as Landing), before the casts of the Bronze config
(applied in Spark, inputs.expected_rows).

  counts:  Bronze rows per day: started (START, by __START_AT) and closed (CLOSE, by __END_AT) on system time
           (system_day) and, with a DQ window, per business date of dq_window_column (report_day); how many of them
           started and closed on the same system day is counted apart (SOURCE_SAME_DAY_ROWS)
  stats:   source problems as counts: NULL version key or start, duplicated version keys, inverted intervals,
           zero-length versions (a composite version key is NULL when every part is)
  schema:  the source columns and types, without rows (LIMIT 0)
  sample:  the Bronze rows of the keys of one sample bucket started in the period: MD5 of dq_sample_column
           modulo the number of buckets, computed the same way in Snowflake (sample_filter) and Spark
           (spark_sample_bucket). A bucket holds whole keys, so their islands are complete
  diff:    with dq_diff_days: business keys, start and end of every row started or closed on the days where
           row_counts differs (diff_query)

A period is (lower, upper] on system time, as the loader's windows; upper is never after the boundary.
"""
from dbx_framework.config.configs import version_key_columns
from dbx_framework.connections.snowflake_sql import check_identifier, column_ref, ts_literal
from dbx_framework.loads.lnd_history import snake_case
from dbx_framework.pipelines.scd2 import tracked_columns

SYSTEM_DAY = "system_day"
REPORT_DAY = "report_day"
START, CLOSE = "START", "CLOSE"
SCD2 = ("__START_AT", "__END_AT")
# Rows of islands started and closed on one day: an open row (no end) is none. Must stay equal to inputs.same_day.
SAME_DAY_COUNT = 'COUNT_IF(TO_DATE("__START_AT") = TO_DATE("__END_AT"))'


def quoted(name):
    """A Snowflake identifier as it is written: the result column keeps this exact (lower case) name."""
    return '"' + name.replace('"', '""') + '"'


def source_names(columns):
    """{Bronze name: Snowflake column} of the source columns (the names of schema_query)."""
    return {snake_case(c): c for c in columns}


def source_ref(config_column, names):
    """The Snowflake column of a config column (a Bronze name)."""
    return quoted(names[config_column]) if config_column in names else column_ref(config_column)


def kept_columns(config, columns):
    """(business keys, tracked columns): the source columns Bronze keeps, as scd2 selects them from Landing."""
    keys = config["business_keys"]
    kept = tracked_columns(list(source_names(columns)), config, config)
    missing = [k for k in keys if k not in kept]
    if missing:
        raise ValueError(f"business_keys the source {config['source_table']} lacks: {missing}")
    return keys, [c for c in kept if c not in keys]


def version_ref(config, names=None):
    """The version key as one value: its column, or HASH of a composite key (HASH treats NULL parts as equal)."""
    refs = [source_ref(c, names or {}) for c in version_key_columns(config)]
    return refs[0] if len(refs) == 1 else f"HASH({', '.join(refs)})"


def sample_column(config):
    """The column the sample buckets hash: dq_sample_column, else the first business key. Its text must be equal
    in Snowflake and Spark, so it is a string or an integer, never a timestamp or a decimal with a scale."""
    return config.get("dq_sample_column") or config["business_keys"][0]


def in_microseconds(column):
    """A Snowflake timestamp as Landing holds it: Spark timestamps keep microseconds, the connector drops the rest.

    Without it a version ending a few nanoseconds off the start of the next one is a gap in Snowflake but none in
    Landing, so Snowflake keeps two rows where Bronze merges them; a version shorter than a microsecond is zero-length
    in Landing and Bronze drops it.
    """
    return f"DATE_TRUNC('microsecond', {column})"


def islands_sql(config, columns, boundary, keys_filter=""):
    """WITH ... islands: the rows Bronze holds for the source at the boundary (see the module doc).

    columns: the source columns (schema_query). keys_filter: a condition on the source rows that keeps or drops
    whole business keys (a sample bucket), so their islands stay complete.
    """
    table, names = check_identifier(config["source_table"]), source_names(columns)
    keys, values = kept_columns(config, columns)
    start, end = (in_microseconds(source_ref(config[c], names)) for c in ("version_start", "version_end"))
    at, open_end = ts_literal(boundary), ts_literal(config["version_open_end"])
    by_key = ", ".join(quoted(k) for k in keys)
    window = f'PARTITION BY {by_key} ORDER BY "__START_AT"'
    selected = ",\n    ".join(f"{source_ref(c, names)} AS {quoted(c)}" for c in [*keys, *values])
    # HASH treats NULL as a value, as the Bronze to_json comparison of the tracked columns.
    tracked = f"HASH({', '.join(source_ref(c, names) for c in values)})" if values else "0"
    filters = f" AND ({keys_filter})" if keys_filter else ""
    value_columns = "".join(f",\n    ANY_VALUE({quoted(c)}) AS {quoted(c)}" for c in values)
    return f"""WITH versions AS (
  SELECT
    {selected},
    {start} AS "__START_AT",
    IFF({end} < {open_end} AND {end} <= {at}, {end}, NULL) AS "__END_AT",
    {tracked} AS "__TRACKED"
  FROM {table}
  WHERE {start} < {end} AND {start} <= {at}{filters}
),
flagged AS (
  SELECT
    *,
    NOT COALESCE(LAG("__TRACKED") OVER ({window}) = "__TRACKED"
                 AND LAG("__END_AT") OVER ({window}) = "__START_AT", FALSE) AS "__STARTS_ROW"
  FROM versions
),
numbered AS (
  SELECT
    *,
    SUM(IFF("__STARTS_ROW", 1, 0)) OVER ({window} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS "__ROW_NO"
  FROM flagged
),
islands AS (
  SELECT
    {by_key},
    MIN("__START_AT") AS "__START_AT",
    MAX_BY("__END_AT", "__START_AT") AS "__END_AT"{value_columns}
  FROM numbered
  GROUP BY {by_key}, "__ROW_NO"
)"""


def _in_period(column, lower, upper):
    return f'{quoted(column)} > {ts_literal(lower)} AND {quoted(column)} <= {ts_literal(upper)}'


def counts_query(config, columns, scope):
    """AXIS, DAY, EVENT_TYPE, SOURCE_ROWS, SOURCE_SAME_DAY_ROWS: the Bronze rows the source makes, per day.

    system_day: rows started in (lower, upper] (START) and closed in it (CLOSE), by the day.
    report_day: with a DQ window, the same per dq_window_column for the rows started or closed through the boundary.
    SOURCE_SAME_DAY_ROWS: those of SOURCE_ROWS that started and closed on one day.
    """
    lower, upper = scope.lower, scope.upper
    parts = [
        f"SELECT '{SYSTEM_DAY}' AS AXIS, TO_DATE(\"__START_AT\") AS DAY, '{START}' AS EVENT_TYPE, "
        f"COUNT(*) AS SOURCE_ROWS, {SAME_DAY_COUNT} AS SOURCE_SAME_DAY_ROWS FROM islands "
        f"WHERE {_in_period('__START_AT', lower, upper)} GROUP BY 1, 2, 3",
        f"SELECT '{SYSTEM_DAY}', TO_DATE(\"__END_AT\"), '{CLOSE}', COUNT(*), {SAME_DAY_COUNT} FROM islands "
        f"WHERE {_in_period('__END_AT', lower, upper)} GROUP BY 1, 2, 3",
    ]
    if scope.report_from is not None:
        day = quoted(config["dq_window_column"])
        dates = f"{day} BETWEEN TO_DATE('{scope.report_from}') AND TO_DATE('{scope.report_to}')"
        parts.append(f"SELECT '{REPORT_DAY}', {day}, '{START}', COUNT(*), {SAME_DAY_COUNT} FROM islands "
                     f"WHERE {dates} GROUP BY 1, 2, 3")
        parts.append(f"SELECT '{REPORT_DAY}', {day}, '{CLOSE}', COUNT(*), {SAME_DAY_COUNT} FROM islands "
                     f"WHERE {dates} AND \"__END_AT\" IS NOT NULL GROUP BY 1, 2, 3")
    return islands_sql(config, columns, scope.boundary) + "\n" + "\nUNION ALL ".join(parts)


def stats_query(config, lower, upper):
    """One row of source problem counts of the versions started in (lower, upper] (NULL starts over the table)."""
    table = check_identifier(config["source_table"])
    start, end = column_ref(config["version_start"]), column_ref(config["version_end"])
    version = version_ref(config)
    null_key = " AND ".join(f"{column_ref(c)} IS NULL" for c in version_key_columns(config))
    return (
        f"SELECT COUNT_IF({null_key}) AS NULL_VERSION_KEYS, "
        f"COUNT({version}) - COUNT(DISTINCT {version}) AS DUPLICATE_VERSIONS, "
        f"COUNT_IF({start} > {end}) AS INVERTED_INTERVALS, "
        f"(SELECT COUNT_IF({start} IS NULL) FROM {table}) AS NULL_VERSION_STARTS, "
        f"COUNT_IF({start} = {end}) AS ZERO_LENGTH_VERSIONS "
        f"FROM {table} WHERE {start} > {ts_literal(lower)} AND {start} <= {ts_literal(upper)}"
    )


def schema_query(config):
    return f"SELECT * FROM {check_identifier(config['source_table'])} LIMIT 0"


def sample_filter(column, bucket, buckets):
    """Snowflake: the column falls into this bucket. Must stay equal to spark_sample_bucket."""
    return f"MOD(TO_NUMBER(RIGHT(MD5(TO_VARCHAR({column})), 8), 'XXXXXXXX'), {int(buckets)}) = {int(bucket)}"


def sample_query(config, columns, scope):
    """The Bronze rows the source makes for the keys of the sample bucket, started in (lower, upper]."""
    bucket = sample_filter(source_ref(sample_column(config), source_names(columns)), scope.bucket, scope.buckets)
    return (islands_sql(config, columns, scope.boundary, bucket)
            + f"\nSELECT * FROM islands WHERE {_in_period('__START_AT', scope.lower, scope.upper)}")


def diff_columns(config):
    """The columns the row diff compares: the row key (business keys and start) and the end."""
    return [*config["business_keys"], *SCD2]


def diff_query(config, columns, scope, days):
    """Business keys, start and end of the Bronze rows the source makes, started or closed in (lower, upper] on
    `days` (dates): the rows behind the days where row_counts differs. None without days."""
    if not days:
        return None
    on_days = ", ".join(f"'{day.isoformat()}'" for day in days)

    def on(column):
        return f"TO_DATE({quoted(column)}) IN ({on_days}) AND {_in_period(column, scope.lower, scope.upper)}"

    return (islands_sql(config, columns, scope.boundary)
            + f"\nSELECT {', '.join(quoted(c) for c in diff_columns(config))} FROM islands "
              f"WHERE ({on('__START_AT')}) OR ({on('__END_AT')})")


def spark_sample_bucket(column, buckets):
    """Spark SQL: the sample bucket of the column, the same value as sample_filter computes in Snowflake."""
    return f"CAST(conv(substring(md5(CAST(`{column}` AS STRING)), -8, 8), 16, 10) AS BIGINT) % {int(buckets)}"
