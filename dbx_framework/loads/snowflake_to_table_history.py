"""Snowflake table -> Landing Delta history table: the layer equal to the source (source types, source versions), checked by DQ.

The config key load_type (dbx_framework/config/configs.py) says how the source shows its changes:
  delta:        a system-versioned source (history tables). Landing mirrors the source versions, one row per
                version_key (one column or a list) with every source column, version_end and the current flag included
                (_dbx_event_type = UPSERT, _dbx_event_time = version_start). A window reads the versions that started
                or ended in it; a MERGE on version_key inserts the new ones and updates the ones the source changed
                (a version closed by its successor or by a delete), so Landing shows the same intervals as the source.
                A window without a version in Landing yet gets the versions started in it by a plain INSERT.
                No delete events: a deleted key is a closed version without a successor, as in the source.
  append:       events that never change. Every row once as UPSERT, _dbx_event_time = version_start; no DELETE.
  full_reload:  the whole source is read each run and Landing is replaced atomically. For a versioned source (version_key
                and version columns configured), Landing is the source versions as they are now, nothing more: Bronze
                finds removed versions by comparing it with its own history. For a current-state source, missing
                business keys become DELETE events at the snapshot time.
Rows are renamed to snake_case and keep the source types (dbx_framework/loads/lnd_history.py). Incremental Landing rows
are never deleted; full_reload replaces the complete snapshot in one commit. append inserts only the events Landing
lacks (MERGE, or a plain INSERT into an empty window), so a replay never creates duplicates. A new source column is
added to Landing, a dropped one stays and gets NULL, a changed type fails: recreate the Landing table (evolve_lnd).
All queries run inside Snowflake through the Spark Snowflake connector, so the window boundaries are
computed there and passed as strings, never as Spark timestamps.
Job task: python_file dbx_framework/loads/snowflake_to_table_history.py, arguments in dbx_framework/loads/cli.py.
"""
from datetime import datetime, timedelta
from pathlib import Path
import re
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[2]))

from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402

from dbx_framework.config.configs import DELTA, FULL_RELOAD, load_load_config, version_key_columns  # noqa: E402
from dbx_framework.connections.snowflake_sql import (  # noqa: E402
    TS_FORMAT, check_identifier, column_ref, sql_string, ts_literal,
)
from dbx_framework.core.plugins import connect_source  # noqa: E402
from dbx_framework.loads import cli  # noqa: E402
from dbx_framework.loads.lnd_history import TECHNICAL_COLUMNS, to_lnd  # noqa: E402
from dbx_framework.load_state import (  # noqa: E402
    STATE_TABLE, backfill, confirm_window, read_boundary, recover_boundary, reset, target_problem,
)
from dbx_framework.observability import (  # noqa: E402
    SRC_LND, last_commit, load_run, log, step, table_id, table_rows, table_version,
)


LOADER = "snowflake_to_table_history"


PY_TS_FORMAT = "%Y-%m-%d %H:%M:%S.%f"
LND_FIRST_COLUMNS = ("_dbx_event_type", "_dbx_event_time", "_dbx_load_id", "_dbx_loaded_at")
_TIMEZONE = re.compile(r"^[A-Za-z0-9_/+\-]+$")
# delta: versions started this many days before the window are merged apart (merge_versions).
TAIL_DAYS = 7


def format_ts(value):
    """Format a datetime with millisecond precision, the format used for window bounds."""
    return value.strftime("%Y-%m-%d %H:%M:%S.") + f"{value.microsecond // 1000:03d}"


def shift_ts(ts, **delta):
    return format_ts(datetime.strptime(ts, PY_TS_FORMAT) + timedelta(**delta))


def now_query(timezone_name, lag_minutes):
    """Upper window bound T: current source-timezone time minus the safety lag."""
    if not _TIMEZONE.match(timezone_name):
        raise ValueError(f"Unsafe timezone: {timezone_name!r}")
    return (
        "SELECT TO_VARCHAR(DATEADD(minute, -{lag}, "
        "CONVERT_TIMEZONE({tz}, CURRENT_TIMESTAMP())::TIMESTAMP_NTZ), '{fmt}') AS T"
    ).format(lag=int(lag_minutes), tz=sql_string(timezone_name), fmt=TS_FORMAT)


def in_window(column, lower, upper):
    """Snowflake: column in (lower, upper]."""
    ref = column_ref(column)
    return f"{ref} > {ts_literal(lower)} AND {ref} <= {ts_literal(upper)}"


def versions_query(table, config, lower, upper):
    """Source rows of the window (lower, upper]: started in it; for delta also ended in it, the versions the source
    closed (an open version ends at version_open_end, after any window).

    delta: one row per version_key (NULL parts equal), the latest end kept: a duplicate would fail the MERGE.
    Snowflake deduplicates, so the single node does not shuffle the wide rows.
    """
    if config["load_type"] == FULL_RELOAD and "version_key" in config:
        return snapshot_query(table)
    started = in_window(config["version_start"], lower, upper)
    if config["load_type"] != DELTA:
        return f"SELECT * FROM {table} WHERE {started}"
    keys = ", ".join(column_ref(c) for c in version_key_columns(config))
    return (
        f"SELECT * FROM {table} WHERE ({started}) OR ({in_window(config['version_end'], lower, upper)}) "
        f"QUALIFY ROW_NUMBER() OVER (PARTITION BY {keys} "
        f"ORDER BY {column_ref(config['version_end'])} DESC NULLS LAST) = 1"
    )


def first_event_query(table, start, lower):
    """Earliest version start after lower: the first chunk starts there instead of at initial_from."""
    start = column_ref(start)
    return f"SELECT TO_VARCHAR(MIN({start}), '{TS_FORMAT}') AS T FROM {table} WHERE {start} > {ts_literal(lower)}"


def snapshot_query(table):
    """The whole source table: the snapshot of a full_reload."""
    return f"SELECT * FROM {table}"


def window_chunks(lower, upper, days, first_event=None):
    """Split the window (lower, upper] into consecutive windows of `days` days on the system-time axis.

    Versions started and (delta) ended in a chunk both lie in it, so after each chunk the watermark can move to its
    end. The first chunk keeps lower and ends `days` after the day of first_event, so a first load from initial_from
    does not walk empty years. Without a new version (only closes, if any) the window is one chunk.
    """
    if not days or not first_event:
        return [(lower, upper)]
    first = datetime.strptime(first_event, PY_TS_FORMAT)
    start = max(datetime.strptime(lower, PY_TS_FORMAT), datetime(first.year, first.month, first.day))
    end = datetime.strptime(upper, PY_TS_FORMAT)
    bounds, bound = [lower], start + timedelta(days=days)
    while bound < end:
        bounds.append(format_ts(bound))
        bound += timedelta(days=days)
    bounds.append(upper)
    return list(zip(bounds, bounds[1:]))


def schema_ddl(fields):
    return ", ".join(f"`{f.name}` {f.dataType.simpleString()}" for f in fields)


def lnd_column_order(fields):
    """Technical columns first: Delta keeps stats only for the first 32 columns, and clustering by _dbx_event_time
    needs them. Inserts go by name, so the order of the batch does not matter."""
    first = [f for name in LND_FIRST_COLUMNS for f in fields if f.name == name]
    return first + [f for f in fields if f.name not in LND_FIRST_COLUMNS]


def ensure_lnd_table(spark, table, schema):
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ({schema_ddl(lnd_column_order(schema.fields))}) "
        f"USING DELTA CLUSTER BY (_dbx_event_time)"
    )


def schema_changes(batch_fields, table_fields):
    """(added, missing, retyped) of a batch against Landing, names compared in lower case.

    added: batch fields Landing lacks; missing: Landing fields the batch lacks; retyped: 'name: old -> new' strings.
    """
    table = {f.name.lower(): f for f in table_fields}
    batch = {f.name.lower(): f for f in batch_fields}
    added = [f for name, f in batch.items() if name not in table]
    missing = [f for name, f in table.items() if name not in batch]
    retyped = [
        f"{name}: {table[name].dataType.simpleString()} -> {f.dataType.simpleString()}"
        for name, f in batch.items() if name in table and f.dataType != table[name].dataType
    ]
    return added, missing, retyped


def evolve_lnd(spark, table, rows):
    """Align a batch with Landing without rewriting rows: INSERT * would silently drop a new source column.

    A new source column is added to Landing (rows loaded before keep NULL), a column gone from the source stays in
    Landing and gets NULL, a changed type fails: Landing keeps the source types, so the table is recreated.
    """
    added, missing, retyped = schema_changes(rows.schema.fields, spark.table(table).schema.fields)
    if retyped:
        raise ValueError(f"Type drift for {table}: {retyped}; the source changed a type: recreate the Landing table "
                         f"(delta and append: drop it and run once with --backfill-from set to initial_from)")
    if added:
        log(f"  schema: add columns {[f.name for f in added]}")
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({schema_ddl(added)})")
    if missing:
        log(f"  schema: columns missing in source, loaded as NULL {[f.name for f in missing]}")
    return rows.select("*", *[F.lit(None).cast(f.dataType).alias(f.name) for f in missing])


def delete_rows(keys_df, fields, keys, event_time):
    """Delete events with the columns of fields: the business key from keys_df, every other column NULL."""
    keys = {k.lower() for k in keys}
    return keys_df.select(
        *[
            (F.col(f"`{f.name}`") if f.name.lower() in keys else F.lit(None)).cast(f.dataType).alias(f.name)
            for f in fields
        ],
        F.lit("DELETE").alias("_dbx_event_type"), event_time.cast("timestamp").alias("_dbx_event_time"),
    )


def stamped(rows, load_id):
    return rows.withColumn("_dbx_load_id", F.lit(load_id)).withColumn("_dbx_loaded_at", F.current_timestamp())


def lnd_rows(versions, config, load_id, event_time=None):
    """Source rows of one load as Landing UPSERT rows; event_time: their _dbx_event_time, default version_start."""
    upserts = versions.select(
        *[F.col(f"`{f.name}`") for f in versions.schema.fields],
        F.lit("UPSERT").alias("_dbx_event_type"),
        (F.col(config["version_start"]) if event_time is None else event_time).cast("timestamp")
        .alias("_dbx_event_time"),
    )
    return to_lnd(stamped(upserts, load_id), config)


def event_window(event_type, lower, upper, alias=""):
    """Landing rows of one event type in (lower, upper]; the range prunes the scan, Landing is clustered by it."""
    prefix = f"{alias}." if alias else ""
    return (
        f"{prefix}_dbx_event_type = '{event_type}' "
        f"AND {prefix}_dbx_event_time > CAST({sql_string(lower)} AS TIMESTAMP) "
        f"AND {prefix}_dbx_event_time <= CAST({sql_string(upper)} AS TIMESTAMP)"
    )


def insert_new(spark, lnd_table, source, event_type, on, lower, upper):
    """Insert the events of source that Landing does not have yet, so a rerun never duplicates.

    When Landing has no event of this type in the window (first load, the first run after a gap), there is nothing
    to match: a plain INSERT skips the MERGE join. max_concurrent_runs: 1 keeps the window from filling meanwhile.
    """
    if spark.sql(f"SELECT 1 FROM {lnd_table} WHERE {event_window(event_type, lower, upper)} LIMIT 1").first() is None:
        log(f"  {event_type}: window empty in Landing, plain INSERT")
        return insert_all(spark, lnd_table, source)
    return spark.sql(
        f"MERGE INTO {lnd_table} t USING {source} s ON {on} AND {event_window(event_type, lower, upper, 't')} "
        f"WHEN NOT MATCHED THEN INSERT *"
    ).first()


def insert_all(spark, lnd_table, source):
    """Insert every row of the view source in one commit."""
    result = spark.sql(f"INSERT INTO {lnd_table} BY NAME SELECT * FROM {source}").first()
    inserted = (result.asDict() if result is not None else {}).get("num_inserted_rows")
    if inserted is None:
        # Counting the source again would rebuild the whole batch: read the row count of the commit instead.
        inserted = last_commit(spark, lnd_table).get("numOutputRows", 0)
    return {"num_inserted_rows": inserted}


def merge_events(spark, lnd_table, rows, config, lower, upper):
    """append: insert the events Landing lacks; an event is its business key and time (NULL parts equal)."""
    keys = config["business_keys"]
    rows.dropDuplicates([*keys, "_dbx_event_time"]).createOrReplaceTempView("lnd_versions_src")
    return insert_new(spark, lnd_table, "lnd_versions_src", "UPSERT",
                      f"t._dbx_event_time = s._dbx_event_time AND {same_key(keys)}", lower, upper)


def changed(columns, left="t", right="s"):
    """Some column differs, NULLs compared as equal."""
    return "NOT (" + " AND ".join(f"{left}.`{c}` <=> {right}.`{c}`" for c in columns) + ")"


def merge_versions(spark, lnd_table, rows, config, lower, upper):
    """delta: mirror the source versions of the window (lower, upper] in Landing by version_key.

    rows hold one row per version_key (versions_query). A new version is inserted; a known one is updated when the
    source closed it: only the versions Landing lacks or holds with another end are merged (changed_versions), and the
    MERGE updates them only when a source column changed, so a replayed window rewrites nothing. When Landing has no
    version started in the window (first load, backfill), the versions started in it are new: a plain INSERT skips
    the MERGE join, and only the versions started before (closed in the window) are merged. A failure between the
    commits keeps the watermark: the rerun merges them all.
    The versions started more than TAIL_DAYS before the window (long-lived ones closed in it) are merged apart
    (merge_part), so one of them does not stretch the scan of Landing over months.
    """
    keys = version_key_columns(config)
    inserted = 0
    started = event_window("UPSERT", lower, upper)
    if spark.sql(f"SELECT 1 FROM {lnd_table} WHERE {started} LIMIT 1").first() is None:
        log("  window empty in Landing, versions started in it by plain INSERT")
        rows.where(started).createOrReplaceTempView("lnd_versions_new")
        inserted = insert_all(spark, lnd_table, "lnd_versions_new")["num_inserted_rows"]
        # coalesce: a version without a start is merged, not lost.
        rows = rows.where(f"NOT coalesce({started}, false)")
    # Persisted: the counts and both MERGEs would each repeat the join with Landing.
    pending = changed_versions(spark, lnd_table, rows, keys, config["version_end"]).persist(StorageLevel.DISK_ONLY)
    try:
        # A version without a start is not in the tail: it is merged with the recent ones.
        tail = F.col("_dbx_event_time") < F.lit(shift_ts(lower, days=-TAIL_DAYS)).cast("timestamp")
        updated = 0
        for label, part, match_start in (("recent", pending.where(~F.coalesce(tail, F.lit(False))), False),
                                         ("tail", pending.where(tail), True)):
            found = merge_part(spark, lnd_table, part, keys, label, match_start)
            inserted += found.get("num_inserted_rows", 0)
            updated += found.get("num_updated_rows", 0)
        return {"num_inserted_rows": inserted, "num_updated_rows": updated}
    finally:
        pending.unpersist()


def changed_versions(spark, lnd_table, rows, keys, end):
    """The rows whose version Landing lacks or holds with another end (NULLs equal).

    A system-versioned source changes a version only by closing it, so a version with the same end in Landing is
    skipped. Its MERGE would read every column of Landing over the range of the starts and change nothing: a backfill
    reads the versions closed in a chunk already closed in the chunks before. This join reads the key and the end.
    """
    first = rows.agg(first_start()).first()[0]
    if first is None:
        # No rows, or none with a start: no range to prune Landing by, merge_part handles them as before.
        return rows
    # A version without a start finds no Landing row in the range: it is merged, not skipped.
    columns = [*keys, end]
    lnd = (
        spark.table(lnd_table).where(F.col("_dbx_event_time") >= F.lit(first).cast("timestamp"))
        .select(*[F.col(f"`{c}`") for c in columns]).alias("b")
    )
    same = [F.col(f"s.`{c}`").eqNullSafe(F.col(f"b.`{c}`")) for c in columns]
    return rows.alias("s").join(lnd, same, "left_anti")


def first_start():
    """The earliest version start as text of the session time zone, which reads it back as the same moment.

    A timestamp collected to Python is in the time zone of the machine: east of the session zone the bound would be
    hours too late and hide the first versions of Landing.
    """
    return F.min("_dbx_event_time").cast("string")


def merge_part(spark, lnd_table, rows, keys, label, match_start):
    """MERGE rows into Landing on version_key: insert the new versions, update the ones a source column changed.

    A version keeps its start, so its Landing row has _dbx_event_time (version_start) at or after the earliest start
    of rows: the range prunes the scan of Landing, clustered by it. A version without a start turns the range off.
    match_start also matches _dbx_event_time: the tail versions are broadcast (hint) and their starts prune the files.
    """
    count = rows.count()
    if not count:
        log(f"  MERGE {label}: no version Landing lacks or holds with another end")
        return {}
    # The tail exceeds the broadcast threshold (wide rows): without the hint a sort-merge join shuffles months of Landing.
    (F.broadcast(rows) if match_start else rows).createOrReplaceTempView("lnd_versions_src")
    source_columns = [c for c in rows.columns if c not in TECHNICAL_COLUMNS]
    first, no_start = rows.agg(first_start(), F.count_if(F.col("_dbx_event_time").isNull())).first()
    since = ""
    if first is not None and not no_start:
        log(f"  MERGE {label} ({count} rows) reads Landing from {first}")
        since = f" AND t._dbx_event_time >= CAST({sql_string(first)} AS TIMESTAMP)"
    else:
        log(f"  MERGE {label} ({count} rows) reads all of Landing: a version without a start")
    if match_start:
        since += " AND t._dbx_event_time = s._dbx_event_time"
    result = spark.sql(
        f"MERGE INTO {lnd_table} t USING lnd_versions_src s ON {same_key(keys)}{since} "
        f"WHEN MATCHED AND {changed(source_columns)} THEN UPDATE SET * "
        f"WHEN NOT MATCHED THEN INSERT *"
    ).first()
    return result.asDict() if result is not None else {}


def same_key(keys, left="t", right="s"):
    """Null-safe equality of the business key: key parts may be NULL."""
    return " AND ".join(f"{left}.`{k}` <=> {right}.`{k}`" for k in keys)


def load_chunk(spark, read, config, lnd_table, load_id, lower, upper, counts):
    """Load the window (lower, upper], adding its row counts to counts after the commit; the versions the source
    changed (updated in Landing) go to the step metrics. read(query) runs a query in the source."""
    table = check_identifier(config["source_table"])
    # On disk, not in memory: the MERGE materializes its source again, and a single node holds both copies.
    versions = read(versions_query(table, config, lower, upper)).persist(StorageLevel.DISK_ONLY)
    try:
        rows = lnd_rows(versions, config, load_id)
        ensure_lnd_table(spark, lnd_table, rows.schema)
        rows = evolve_lnd(spark, lnd_table, rows)
        # Nested steps time each part of a chunk: the count runs (and caches) the Snowflake query.
        counts["inserted_rows"] = counts["delete_rows"] = 0
        with step("  read versions") as s:
            counts["upsert_rows"] = s["rows"] = versions.count()
        if counts["upsert_rows"]:
            with step("  merge versions") as s:
                if config["load_type"] == DELTA:
                    result = merge_versions(spark, lnd_table, rows, config, lower, upper)
                    s["updated"] = result["num_updated_rows"]
                else:
                    result = merge_events(spark, lnd_table, rows, config, lower, upper)
                s["inserted"] = result["num_inserted_rows"]
            counts["inserted_rows"] += s["inserted"]
    finally:
        versions.unpersist()


def chunk_label(lower, upper):
    """Step name of one chunk: its window."""
    return f"window ({lower}, {upper}]"


def snapshot_deletes(spark, lnd_table, rows, keys, previous, at, load_id):
    """DELETE events at `at` for the keys of the previous snapshot (its UPSERT rows at `previous`) missing in rows.

    Keys compared null-safely; a key deleted before is not in the previous snapshot, so it is never deleted twice.
    """
    before = (
        spark.table(lnd_table).where(event_window("UPSERT", shift_ts(previous, milliseconds=-1), previous))
        .select(*[F.col(f"`{k}`") for k in keys]).dropDuplicates().alias("b")
    )
    now = rows.select(*[F.col(f"`{k}`") for k in keys]).alias("n")
    gone = before.join(now, [F.col(f"b.`{k}`").eqNullSafe(F.col(f"n.`{k}`")) for k in keys], "left_anti")
    fields = [f for f in rows.schema.fields if f.name not in TECHNICAL_COLUMNS]
    return stamped(delete_rows(gone, fields, keys, F.lit(at)), load_id)


def load_snapshot(spark, read, config, lnd_table, load_id, previous, at, counts):
    """full_reload: the whole source table as UPSERT at `at`, the keys it lost since the previous snapshot as
    DELETE, inserted in one commit, so a failed run leaves no partial snapshot.

    An empty source while the previous snapshot had rows fails instead of deleting every key: an empty result is
    far more likely a source failure than a real emptied table.
    """
    snapshot = read(snapshot_query(check_identifier(config["source_table"]))).cache()
    deletes = None
    try:
        rows = lnd_rows(snapshot, config, load_id, F.lit(at))
        counts["inserted_rows"] = counts["delete_rows"] = 0
        with step("  read snapshot") as s:
            counts["upsert_rows"] = s["rows"] = snapshot.count()
        if previous is not None:
            deletes = snapshot_deletes(spark, lnd_table, rows, config["business_keys"], previous, at,
                                       load_id).cache()
            with step("  find deletes") as s:
                counts["delete_rows"] = s["rows"] = deletes.count()
            if not counts["upsert_rows"] and counts["delete_rows"]:
                raise ValueError(f"{config['source_table']} returned no rows, the previous snapshot "
                                 f"{previous} had {counts['delete_rows']} keys: not deleting them all")
            rows = rows.unionByName(deletes)
        ensure_lnd_table(spark, lnd_table, rows.schema)
        evolve_lnd(spark, lnd_table, rows).createOrReplaceTempView("lnd_snapshot_src")
        with step("  insert snapshot") as s:
            s["inserted"] = insert_all(spark, lnd_table, "lnd_snapshot_src")["num_inserted_rows"]
        counts["inserted_rows"] = s["inserted"]
    finally:
        snapshot.unpersist()
        if deletes is not None:
            deletes.unpersist()


def _join_keys(left, right, keys, how):
    left = left.alias("l")
    right = right.select(*[F.col(f"`{key}`") for key in keys]).dropDuplicates().alias("r")
    on = [F.col(f"l.`{key}`").eqNullSafe(F.col(f"r.`{key}`")) for key in keys]
    return left.join(right, on, how).select("l.*")


def removed_versions(previous, source_rows, config):
    """The versions of the previous Landing snapshot the source no longer has (compared on version_key, null-safely).

    Only counted for _load_log: Landing is the source as it is now, Bronze finds the removed versions by comparing it
    with its own history (dbx_framework/pipelines/scd2.py).
    """
    version_keys = [c.lower() for c in version_key_columns(config)]
    upserts = previous.where(F.col("_dbx_event_type") == "UPSERT")
    return _join_keys(upserts, source_rows, version_keys, "left_anti")


def load_versioned_snapshot(spark, read, config, lnd_table, load_id, at, counts):
    """Overwrite Landing with the source versions in one Delta commit: Landing holds no row the source lost.

    An empty source while Landing has open UPSERT versions fails rather than treating a likely source failure as a
    mass deletion.
    """
    snapshot = read(snapshot_query(check_identifier(config["source_table"]))).persist(
        StorageLevel.DISK_ONLY
    )
    try:
        source_rows = lnd_rows(snapshot, config, load_id).withColumn(
            "_dbx_event_time", F.lit(at).cast("timestamp")
        )
        ensure_lnd_table(spark, lnd_table, source_rows.schema)
        source_rows = evolve_lnd(spark, lnd_table, source_rows)
        previous = spark.table(lnd_table) if spark.catalog.tableExists(lnd_table) else None
        previous_count = (
            previous.where(
                (F.col("_dbx_event_type") == "UPSERT")
                & (F.col(config["version_end"].lower()) == F.lit(config["version_open_end"]).cast("timestamp"))
            ).count()
            if previous is not None else 0
        )
        counts["upsert_rows"] = snapshot.count()
        if not counts["upsert_rows"] and previous_count:
            raise ValueError(
                f"{config['source_table']} returned no rows while Landing had {previous_count} UPSERT rows: "
                "not deleting them all"
            )
        # Counted before the overwrite: afterwards the previous snapshot is gone.
        counts["delete_rows"] = (removed_versions(previous, source_rows, config).count()
                                 if previous is not None else 0)
        source_rows.createOrReplaceTempView("lnd_versioned_snapshot_src")
        with step("  truncate and load Landing") as s:
            s["rows"] = counts["upsert_rows"]
            spark.sql(f"INSERT OVERWRITE TABLE {lnd_table} BY NAME SELECT * FROM lnd_versioned_snapshot_src")
            counts["inserted_rows"] = s["rows"]
    finally:
        snapshot.unpersist()


def run_versioned_snapshot(spark, read, config, catalog, lnd_table, state_table, run_id):
    """Full versioned-source reread with an atomic Landing replacement and a monotonic snapshot watermark."""
    dataset = config["dataset"]
    previous = read_boundary(spark, state_table, lnd_table)
    at = read(now_query(config["source_timezone"], 0)).first()[0]
    if previous is not None:
        at = max(at, shift_ts(previous, milliseconds=1))
    counters = {"upsert_rows": 0, "delete_rows": 0, "inserted_rows": 0}

    with load_run(spark, catalog, dataset, LOADER, run_id, lnd_table, step=SRC_LND,
                  sources={config["source_table"]: None}, window_from=previous, window_to=at, **counters) as record:
        log(f"Full versioned snapshot at {at}, previous snapshot={previous}")
        try:
            with step(f"load snapshot at {at}", record["metrics"]) as s:
                try:
                    load_versioned_snapshot(spark, read, config, lnd_table, run_id, at, s)
                finally:
                    for key in counters:
                        record[key] += s.get(key, 0)
            confirm_window(spark, state_table, lnd_table, at, run_id)
        finally:
            record["target_version"] = table_version(spark, lnd_table)
            record["total_rows"] = table_rows(spark, lnd_table, record["target_version"])


def run_full_reload(spark, read, config, catalog, lnd_table, state_table, run_id):
    """One snapshot per run. Its event time is the source time now, after the previous snapshot; the watermark keeps
    it, so the next run finds the previous snapshot there."""
    dataset = config["dataset"]
    previous = read_boundary(spark, state_table, lnd_table)
    at = read(now_query(config["source_timezone"], 0)).first()[0]
    if previous is not None:
        at = max(at, shift_ts(previous, milliseconds=1))
    counters = {"upsert_rows": 0, "delete_rows": 0, "inserted_rows": 0}

    with load_run(spark, catalog, dataset, LOADER, run_id, lnd_table, step=SRC_LND,
                  sources={config["source_table"]: None}, window_from=previous, window_to=at, **counters) as record:
        log(f"Snapshot at {at}, previous snapshot={previous}")
        try:
            with step(f"load snapshot at {at}", record["metrics"]) as s:
                try:
                    load_snapshot(spark, read, config, lnd_table, run_id, previous, at, s)
                finally:
                    for key in counters:
                        record[key] += s.get(key, 0)
            confirm_window(spark, state_table, lnd_table, at, run_id)
        finally:
            record["target_version"] = table_version(spark, lnd_table)
            record["total_rows"] = table_rows(spark, lnd_table, record["target_version"])


def run(spark, connector_config, load_config, catalog, run_id, lag_minutes=None, overlap_minutes=None,
        backfill_from=None):
    """load_config: catalog/<layer>/<lnd_schema>/<lnd_table>/<lnd_table>.json.

    With the config chunk_days the incremental window is split into chunks of that many days, and the watermark
    is confirmed after each one: a failed run resumes from the last loaded chunk.
    A Landing table that is gone, created again or restored since the watermark was confirmed fails the load
    (target_problem), until a run with backfill_from says from where to load it again.
    full_reload has no incremental window: backfill_from is rejected, and a table that is gone is loaded again.
    """
    config = load_load_config(load_config, "lnd")
    read = connect_source("snowflake", spark, connector_config)
    lnd_table = f"{catalog}.{config['target_table']}"
    state_table = f"{catalog}.{config.get('state_table', STATE_TABLE)}"
    dataset = config["dataset"]

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    if config["load_type"] == FULL_RELOAD:
        if backfill_from:
            raise ValueError("full_reload loads the whole table: backfill_from does not apply")
        # Every run reads the whole source, so a table that is gone needs no decision: only its last snapshot time,
        # kept in the watermark, is forgotten.
        problem = None if spark.catalog.tableExists(lnd_table) else target_problem(spark, state_table, lnd_table)
        if problem:
            log(f"WARNING {lnd_table}: {problem}; watermark reset, loading the whole source")
            reset(spark, state_table, lnd_table, run_id)
        if "version_key" in config:
            return run_versioned_snapshot(spark, read, config, catalog, lnd_table, state_table, run_id)
        return run_full_reload(spark, read, config, catalog, lnd_table, state_table, run_id)

    lag = config["lag_minutes"] if lag_minutes is None else lag_minutes
    overlap = config["overlap_minutes"] if overlap_minutes is None else overlap_minutes
    chunk_days = config.get("chunk_days")
    if backfill_from:
        # Validate before mutating state; format_ts also normalizes to milliseconds.
        backfill_from = format_ts(datetime.strptime(backfill_from, PY_TS_FORMAT))
    problem = target_problem(spark, state_table, lnd_table)
    if problem and not backfill_from:
        raise ValueError(
            f"{lnd_table}: {problem}. Loading on from the watermark would skip the rows the table lost. Run the load "
            f"once with --backfill-from set to the start of the lost period ({config['initial_from']} for everything)")
    if problem:
        log(f"WARNING {lnd_table}: {problem}; loading again from {backfill_from}")
    upper = read(now_query(config["source_timezone"], lag)).first()[0]
    if backfill_from:
        # Persist the rewind before reading it. A failed run remains replayable.
        backfill(spark, state_table, lnd_table, backfill_from, run_id)
    previous = read_boundary(spark, state_table, lnd_table)
    if previous is None:
        # The first confirmed window writes the lost row again.
        previous, why = recover_boundary(spark, catalog, state_table, lnd_table, SRC_LND)
        if previous is None:
            log(f"No watermark, loading from the start: {why}")
        else:
            log(f"WARNING {lnd_table}: its watermark is lost, continuing from {previous} ({why})")
    if previous is None:
        lower = config["initial_from"]
    else:
        lower = shift_ts(previous, minutes=-overlap)
        upper = max(upper, previous)  # the watermark never moves back
    counters = {"upsert_rows": 0, "delete_rows": 0, "inserted_rows": 0}

    with load_run(spark, catalog, dataset, LOADER, run_id, lnd_table, step=SRC_LND,
                  sources={config["source_table"]: None}, window_from=lower, window_to=upper, **counters) as record:
        log(f"Window ({lower}, {upper}], previous watermark={previous}")
        chunks = [(lower, upper)]
        if chunk_days:
            with step("plan chunks", record["metrics"], days=chunk_days) as s:
                table = check_identifier(config["source_table"])
                first = read(first_event_query(table, config["version_start"], lower)).first()[0]
                chunks = window_chunks(lower, upper, chunk_days, first)
                s.update(first_event=first, chunks=len(chunks))
        # Every chunk commits to Landing on its own, so a failed run logs what it inserted before the failure.
        try:
            for chunk_lower, chunk_upper in chunks:
                print(flush=True)  # a blank line sets each chunk apart in the log
                with step(f"load {chunk_label(chunk_lower, chunk_upper)}", record["metrics"]) as s:
                    try:
                        load_chunk(spark, read, config, lnd_table, run_id, chunk_lower, chunk_upper, s)
                    finally:
                        for key in counters:
                            record[key] += s.get(key, 0)
                # Landing now holds every version started or closed up to chunk_upper, so the watermark moves
                # there: a failed later chunk resumes from here, not from the start of the window.
                confirm_window(spark, state_table, lnd_table, chunk_upper, run_id,
                               table_id(spark, lnd_table), table_version(spark, lnd_table))
        finally:
            record["target_version"] = table_version(spark, lnd_table)
            record["total_rows"] = table_rows(spark, lnd_table, record["target_version"])


def parse_args(argv=None):
    return cli.parse_args(argv, connector=True, backfill=True)


def main(argv=None):
    args = parse_args(argv)
    cli.read_load_config(args, LOADER)
    run(
        SparkSession.builder.getOrCreate(),
        connector_config=args.connector_config,
        load_config=args.config,
        catalog=args.catalog,
        run_id=args.run_id,
        backfill_from=args.backfill_from,
    )


if __name__ == "__main__":
    main()
