"""Bronze SCD2 table: the versions of the new Landing compared with the history Bronze already holds.

Landing is the source as it is now: a version the source removed (a hard delete, no flag) is simply not there any more.
Bronze keeps every version it has seen, so each run it rebuilds the versions from Landing and applies one MERGE on
business_keys + __START_AT:
  - a version Bronze lacks is inserted;
  - a version whose end, status or a tracked column changed is updated (a deleted version that came back included);
  - a version Bronze has and Landing no longer produces was removed in the source: it is marked DELETED (and closed at
    the Landing snapshot time if it was open) and stays in Bronze with its values, so history keeps it.

__STATUS: ACTIVE for the open version, INACTIVE for a date-closed one, DELETED for a version removed in the source.

Consecutive Landing versions of a key with equal tracked values and no gap merge into one Bronze row. If a part of such
a row is removed in the source, the row Landing now produces has another start or end: the old one is marked DELETED
(another start) or updated (another end).

The SQL is built here without spark, so unit tests can check it; build_scd2 runs it.
"""
from dbx_framework.observability import log
from dbx_framework.pipelines.scd2_columns import LND_ONLY, ignored_columns

# Columns of the merged versions that are not Bronze columns.
HELPERS = ("row_no",)


def with_classified(bronze, governance):
    """The Bronze config with the key classified: the lower case names of the columns that may go to Bronze.

    governance: the plugin of the environment (governance_of in dbx_framework/core/plugins.py); None, when it is
    switched off, leaves the config as it is and every column goes to Bronze. The build and its DQ both use it, so they
    expect the same columns.
    """
    if governance is None:
        return bronze
    return {**bronze, "classified": governance.classified_columns(bronze["target_table"])}


def _source_columns(lnd_columns, lnd, bronze):
    """The Landing columns that are data: not the _dbx_* columns, the version columns, ignore_changes_in."""
    unknown = sorted(set(bronze["casts"]) - set(lnd_columns))
    if unknown:
        raise ValueError(f"casts name columns {bronze['source_table']} lacks: {unknown}")
    not_tracked = {*LND_ONLY, *ignored_columns(lnd)}
    return [c for c in lnd_columns if c not in not_tracked]


def waiting_columns(lnd_columns, lnd, bronze):
    """The Landing columns left out of Bronze until the owner of the data classifies them, in Landing order."""
    if "classified" not in bronze:
        return []
    return [c for c in _source_columns(lnd_columns, lnd, bronze) if c.lower() not in bronze["classified"]]


def tracked_columns(lnd_columns, lnd, bronze):
    """The Landing columns Bronze keeps, in Landing order."""
    waiting = waiting_columns(lnd_columns, lnd, bronze)
    return [c for c in _source_columns(lnd_columns, lnd, bronze) if c not in waiting]


def bronze_columns(lnd_columns, lnd, bronze):
    """The columns of the Bronze table, in its order."""
    keys = bronze["business_keys"]
    rest = [c for c in tracked_columns(lnd_columns, lnd, bronze) if c not in keys]
    return [*keys, "__START_AT", "__END_AT", "__STATUS", *rest]


def versions_sql(lnd_table, lnd_columns, lnd, bronze):
    """SELECT of the Bronze rows the Landing table produces now: its versions, merged where nothing tracked changed."""
    keys = ", ".join(bronze["business_keys"])
    casts = bronze["casts"]
    not_tracked_sql = ", ".join(f"`{c}`" for c in [
        *LND_ONLY, *sorted(ignored_columns(lnd)), *waiting_columns(lnd_columns, lnd, bronze)])
    version_start, version_end, open_end = lnd["version_start"], lnd["version_end"], lnd["version_open_end"]
    typed_columns = ",\n    ".join(f"CAST({c} AS {casts[c]}) AS {c}" if c in casts else c
                                   for c in tracked_columns(lnd_columns, lnd, bronze))
    return f"""WITH
versions AS (
  SELECT
    {typed_columns},
    {version_start} AS __START_AT,
    IF({version_end} < TIMESTAMP '{open_end}', {version_end}, NULL) AS __END_AT,  -- open version: NULL
    to_json(struct(* EXCEPT ({keys}, {not_tracked_sql}))) AS tracked_values
  FROM {lnd_table}
  -- A full_reload Landing of a current-state source has DELETE events: they are no versions.
  WHERE {version_start} < {version_end}
    AND _dbx_event_type = 'UPSERT'
),

flagged AS (
  SELECT
    *,
    NOT coalesce(LAG(tracked_values) OVER by_key = tracked_values AND LAG(__END_AT) OVER by_key = __START_AT, false) AS starts_row
  FROM versions
  WINDOW by_key AS (PARTITION BY {keys} ORDER BY __START_AT)
),

numbered AS (
  SELECT
    * EXCEPT (tracked_values, starts_row),
    count_if(starts_row) OVER (PARTITION BY {keys} ORDER BY __START_AT) AS row_no
  FROM flagged
),

merged AS (
  SELECT
    * EXCEPT (__START_AT, __END_AT),
    min(__START_AT) AS __START_AT,
    max_by(__END_AT, __START_AT) AS __END_AT
  FROM numbered
  GROUP BY ALL
)

SELECT
  {keys},
  __START_AT,
  __END_AT,
  CASE WHEN __END_AT IS NULL THEN 'ACTIVE' ELSE 'INACTIVE' END AS __STATUS,
  * EXCEPT ({keys}, __START_AT, __END_AT, {", ".join(HELPERS)})
FROM merged"""


def create_sql(bronze_table, select):
    """The first build: every version of Landing."""
    return f"CREATE TABLE {bronze_table} AS\n{select}"


def merge_sql(bronze_table, select, columns, existing, bronze, deleted_at):
    """MERGE the versions Landing produces now (select, with columns) into the Bronze history (existing: its columns).

    deleted_at: the time of the Landing snapshot, the end of an open version the source removed.
    """
    match = [*bronze["business_keys"], "__START_AT"]
    on = " AND ".join(f"t.`{c}` <=> s.`{c}`" for c in match)
    compared = [c for c in columns if c not in match]
    new_columns = [c for c in columns if c not in existing]
    # A new Landing column fills every row: the rows of Bronze lack it, so every matched row is rewritten once.
    changed = ("" if new_columns else
               " AND NOT (" + " AND ".join(f"t.`{c}` <=> s.`{c}`" for c in compared) + ")")
    return f"""MERGE{' WITH SCHEMA EVOLUTION' if new_columns else ''} INTO {bronze_table} AS t
USING (
{select}
) AS s
ON {on}
WHEN MATCHED{changed} THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE AND t.__STATUS <> 'DELETED' THEN UPDATE SET
  __STATUS = 'DELETED',
  __END_AT = coalesce(t.__END_AT, TIMESTAMP '{deleted_at}')"""


def _check_waiting(waiting, existing, bronze):
    """Stop when Bronze cannot be built without the waiting columns."""
    keys = [c for c in waiting if c in bronze["business_keys"]]
    if keys:
        raise ValueError(f"{bronze['target_table']}: its business keys are not classified yet: {keys}")
    # Left out, they would keep old values in the rows Bronze has and be empty in the new ones.
    loaded = {c.lower() for c in existing}
    stale = [c for c in waiting if c.lower() in loaded]
    if stale:
        raise ValueError(f"{bronze['target_table']} already holds columns that are not classified yet: {stale}. "
                         f"The data owner has to classify them before the next build")


def build_scd2(spark, lnd_table, bronze_table, lnd, bronze, governance):
    """Bring <bronze_table> up to the versions of <lnd_table>; returns the SQL run and the columns left out of Bronze.

    governance: the plugin of the environment, None when it is switched off (with_classified). With it a column its
    data owner has not classified yet, such as a new one of the source, stays in Landing. Once it is classified, the next
    build adds it to Bronze and fills it for every version Landing has.
    """
    bronze = with_classified(bronze, governance)
    lnd_df = spark.table(lnd_table)
    existing = spark.table(bronze_table).columns if spark.catalog.tableExists(bronze_table) else None
    waiting = waiting_columns(lnd_df.columns, lnd, bronze)
    if waiting:
        _check_waiting(waiting, existing or [], bronze)
        log(f"WARNING {bronze_table}: not loaded, the data owner has to classify them first: {', '.join(waiting)}")
    columns = bronze_columns(lnd_df.columns, lnd, bronze)
    select = versions_sql(lnd_table, lnd_df.columns, lnd, bronze)
    if existing is None:
        sql = create_sql(bronze_table, select)
    else:
        # The snapshot time of Landing: every row of a full_reload carries it, a delta Landing removes nothing.
        deleted_at = lnd_df.selectExpr("CAST(max(_dbx_event_time) AS STRING)").first()[0]
        if deleted_at is None:
            # An empty Landing would mark every version of Bronze removed: far more likely a failed load.
            raise ValueError(f"{lnd_table} is empty: not marking every version of {bronze_table} removed")
        sql = merge_sql(bronze_table, select, columns, existing, bronze, deleted_at)
    if governance:
        # Everything new is made empty and tagged first, so personal data is masked from its first row. A build that dies
        # in between leaves an empty table or column, which the next one fills with its MERGE.
        if existing is None:
            spark.sql(f"CREATE TABLE {bronze_table} AS\nSELECT * FROM (\n{select}\n) LIMIT 0")
            sql = f"INSERT INTO {bronze_table}\n{select}"
        else:
            added = [f"`{c}` {bronze['casts'].get(c) or lnd_df.schema[c].dataType.simpleString()}"
                     for c in tracked_columns(lnd_df.columns, lnd, bronze) if c not in existing]
            if added:
                spark.sql(f"ALTER TABLE {bronze_table} ADD COLUMNS ({', '.join(added)})")
        governance.tag_columns(spark, bronze_table.split(".", 1)[0], bronze["target_table"], columns)
    spark.sql(sql)
    return sql, waiting
