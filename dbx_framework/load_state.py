"""Durable progress state for batch loaders.

Unlike ``_load_log``, this table is operational state: its retention must cover
the lifetime of a flow. The log remains an append-only observability record and
may be cleaned independently: it is read only when a row of this table is lost
(recover_boundary), and without it the load starts from initial_from.
"""
from dbx_framework.observability import commits_after, table_created_at, table_id


STATE_TABLE = "dbx_framework._load_watermark"
# Rows are keyed by the full name of the target table (catalog.schema.table), passed as ``dataset``.

# Parts of the Delta operation names (DESCRIBE HISTORY) that replace the content of a table; a loader with a window
# never runs them. REPLACE TABLE also covers CREATE OR REPLACE TABLE [AS SELECT], but not REPLACE COLUMNS.
REPLACING_OPERATIONS = ("RESTORE", "TRUNCATE", "REPLACE TABLE", "CLONE")


def _sql_string(value):
    return "'" + value.replace("'", "''") + "'"


def read_boundary(spark, state_table, dataset):
    """Return the last successfully confirmed upper bound for ``dataset``."""
    row = spark.sql(
        f"SELECT watermark FROM {state_table} WHERE dataset = {_sql_string(dataset)}"
    ).first()
    return row["watermark"] if row else None


def target_problem(spark, state_table, dataset):
    """Why the watermark of ``dataset`` no longer describes its target table; None when it does.

    A table that is gone, created again or taken back to an older version lacks rows the watermark says it holds: the
    next window would skip them without an error. A table without a watermark was never loaded, so nothing is lost.
    A watermark without target_id is checked only for a table that is gone: it was confirmed before the column
    existed or rewound by a backfill. Commits older than the Delta log retention are not seen.
    """
    state = spark.sql(
        f"SELECT watermark, target_id, target_version FROM {state_table} WHERE dataset = {_sql_string(dataset)}"
    ).first()
    if state is None or state["watermark"] is None:
        return None
    if not spark.catalog.tableExists(dataset):
        return (f"the table is gone, but it was loaded up to {state['watermark']}. If it was dropped by mistake, "
                f"UNDROP TABLE {dataset} brings it back and the next load continues from there")
    if state["target_id"] is None:
        return None
    found = table_id(spark, dataset)
    if found != state["target_id"]:
        return f"the table was created again: its id is {found}, the watermark belongs to {state['target_id']}"
    replaced = _replacing_commit(commits_after(spark, dataset, state["target_version"]))
    if replaced:
        return (f"{replaced['operation']} at version {replaced['version']} replaced its content, the watermark was "
                f"confirmed at version {state['target_version']}")
    return None


def _replacing_commit(commits):
    """The first of the commits that replaced the content of the table, None when there is none."""
    return next((c for c in commits if any(operation in c["operation"] for operation in REPLACING_OPERATIONS)), None)


def recover_boundary(spark, catalog, state_table, dataset, step):
    """(watermark, why) of a dataset whose row in the state table is lost, taken from _load_log; (None, why) when only
    a load from initial_from is safe.

    The boundary is the end of the last successful window. A load that failed after it may have been a backfill, so
    the boundary moves back to the start of its window; a killed load has no window in the log and is passed over: the
    rows up to the last success are in the table all the same. The log describes the table only when it is still the
    one of that load: created before the load ended, with its version in the Delta history and not replaced since.
    A row without a watermark is no loss: it was reset on purpose, and the log would bring the old boundary back.
    """
    if spark.sql(f"SELECT 1 FROM {state_table} WHERE dataset = {_sql_string(dataset)}").first() is not None:
        return None, "the watermark was reset"
    log_table = f"{catalog}.dbx_framework._load_log"
    if not spark.catalog.tableExists(dataset):
        return None, "the table does not exist yet"
    if not spark.catalog.tableExists(log_table):
        return None, "there is no _load_log"
    done = spark.sql(
        f"""WITH loads AS (
  SELECT * FROM {log_table} WHERE target = {_sql_string(dataset)} AND step = {_sql_string(step)}
),
done AS (
  SELECT * FROM loads
  WHERE status = 'SUCCESS' AND window_to IS NOT NULL AND target_version IS NOT NULL
  ORDER BY finished_at DESC LIMIT 1
)
SELECT load_id, window_to, target_version, finished_at,
       (SELECT min(window_from) FROM loads WHERE started_at > (SELECT max(started_at) FROM done)) AS later_from
FROM done"""
    ).first()
    if done is None:
        return None, "_load_log has no successful load of the table"
    created_at = table_created_at(spark, dataset)
    if created_at is None or created_at > done["finished_at"]:
        return None, f"the table was created after its last successful load {done['load_id']}"
    # From the version of that load on: without it in the history a replacement could have gone unseen.
    commits = commits_after(spark, dataset, done["target_version"] - 1)
    if not commits or commits[0]["version"] != done["target_version"]:
        return None, f"the Delta history no longer has version {done['target_version']} of load {done['load_id']}"
    replaced = _replacing_commit(commits[1:])
    if replaced:
        return None, f"{replaced['operation']} replaced the content of the table after load {done['load_id']}"
    # The windows are texts of one format, so they compare as times.
    boundary = min(b for b in (done["window_to"], done["later_from"]) if b is not None)
    return boundary, f"_load_log, last successful load {done['load_id']}"


def confirm_window(spark, state_table, dataset, window_to, load_id, target_id=None, target_version=None):
    """Confirm a successful window, never moving a watermark backwards.

    target_id, target_version: the Delta id and version of the target table that holds the window, checked by
    target_problem before the next one. None for a load that reads the whole source every time.
    """
    id_sql = "NULL" if target_id is None else _sql_string(target_id)
    version_sql = "NULL" if target_version is None else int(target_version)
    spark.sql(
        f"""MERGE INTO {state_table} AS state
USING (SELECT {_sql_string(dataset)} AS dataset, {_sql_string(window_to)} AS watermark,
              {_sql_string(load_id)} AS load_id, CAST({id_sql} AS STRING) AS target_id,
              CAST({version_sql} AS BIGINT) AS target_version) AS success
ON state.dataset = success.dataset
WHEN MATCHED AND (state.watermark IS NULL OR state.watermark < success.watermark) THEN
  UPDATE SET watermark = success.watermark, updated_at = current_timestamp(),
             load_id = success.load_id, target_id = success.target_id,
             target_version = success.target_version
WHEN NOT MATCHED THEN
  INSERT (dataset, watermark, updated_at, load_id, target_id, target_version)
  VALUES (success.dataset, success.watermark, current_timestamp(), success.load_id, success.target_id,
          success.target_version)"""
    )


def reset(spark, state_table, dataset, load_id):
    """Forget the watermark of a full_reload whose target table is gone: the run reads the whole source anyway.

    A loader with a window never does this on its own (target_problem): a replay is requested with backfill.

    The row stays (watermark NULL, load_id of the reset), so the reset is visible in the state table.
    """
    spark.sql(
        f"""UPDATE {state_table}
SET watermark = NULL, updated_at = current_timestamp(), load_id = {_sql_string(load_id)},
    target_id = NULL, target_version = NULL
WHERE dataset = {_sql_string(dataset)} AND watermark IS NOT NULL"""
    )


def backfill(spark, state_table, dataset, from_boundary, load_id):
    """Rewind one dataset to request a replay from ``from_boundary``.

    This is deliberately explicit: a failed replay leaves the flow safely
    rewound, and a later normal run repeats the range instead of skipping it.
    The tie to the target table is dropped: the first window of the replay ties
    the watermark to the table as it is then.
    """
    spark.sql(
        f"""MERGE INTO {state_table} AS state
USING (SELECT {_sql_string(dataset)} AS dataset, {_sql_string(from_boundary)} AS watermark,
              {_sql_string(load_id)} AS load_id) AS request
ON state.dataset = request.dataset
WHEN MATCHED THEN
  UPDATE SET watermark = request.watermark, updated_at = current_timestamp(),
             load_id = request.load_id, target_id = NULL, target_version = NULL
WHEN NOT MATCHED THEN
  INSERT (dataset, watermark, updated_at, load_id)
  VALUES (request.dataset, request.watermark, current_timestamp(), request.load_id)"""
    )
