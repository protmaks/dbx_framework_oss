"""Make a load run readable from the Job run page and from SQL.

step():     named steps in the task output, with duration and the numbers each step reports
load_run(): the dbx_framework._load_log row (RUNNING at the start, replaced by SUCCESS or FAILED) and the task values;
            every Delta commit of the session carries run_id=<job run id> in DESCRIBE HISTORY userMetadata
            (not on serverless, which does not allow that config)
notebook_record(): the row of a notebook of catalog/, written by the job tasks around it (dbx_framework/notebook_log.py)
latest_loads(): load_id of the last successful load of each input dataset, kept in the row as "sources"
last_commit(), commits_after(): row counts of a write, read from the Delta history of the target
table_rows(): rows of the target at a version, kept in the row as "total_rows"
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import time

from dbx_framework.core import layout


# One row per file ingested by Auto Loader, written by dbx_framework/loads/volume_to_table.py.
FILE_LOG_TABLE = "dbx_framework._load_file_log"
LOG_SCHEMA = (
    "dataset string, step string, load_id string, window_from string, window_to string, total_rows long, "
    "upsert_rows long, delete_rows long, inserted_rows long, status string, error string, "
    "started_at timestamp, finished_at timestamp, "
    "loader string, target string, sources string, target_version long, metrics string"
)
# Values of _load_log.step: the layer hop of one load. A dataset is written by one step only.
# Landing: the layer equal to the source (lnd_<source>), the one DQ checks against the source.
# source -> Landing: database tables (snowflake_to_table_history), file flows, and API sources loaded by a notebook.
SRC_LND = "src_lnd"
# Landing -> Bronze: the SCD2 tables bronze_<source> built from a Landing load (notebook bronze_<source>__<group>.py), and
# Landing table -> Bronze of file flows (table_to_table).
LND_BRONZE = "lnd_bronze"
BUSINESS_SILVER = "business_silver" # business models of silver_<domain> (dbx_framework/models.py): a view or a table
BUSINESS_GOLD = "business_gold"     # Gold tables of silver_<domain> models (snapshots, reports)
# Steps of the notebooks under catalog/; their rows come from the tasks around them (dbx_framework/notebook_log.py).
# src_lnd: an API source with no framework loader.
NOTEBOOK_STEPS = (SRC_LND, LND_BRONZE, BUSINESS_SILVER, BUSINESS_GOLD)
# Keys a notebook may return with dbutils.notebook.exit(json.dumps({...})) for its _load_log row.
NOTEBOOK_RESULT_KEYS = (
    "sources", "metrics", "target_version", "total_rows", "inserted_rows", "upsert_rows", "delete_rows",
)
# Only row counts from Delta operationMetrics: byte, file and timing metrics are noise in a run log.
ROW_METRIC_SUFFIX = "Rows"


def log(message):
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {message}", flush=True)


def _fmt(values):
    return " " + json.dumps(values, default=str) if values else ""


@contextmanager
def step(name, metrics=None, **details):
    """Print the start, the end and the duration of one load step.

    The step adds its numbers to the yielded dict; with metrics (the load_run record "metrics")
    they are also kept in the load log under the step name.
    """
    log(f"START {name}{_fmt(details)}")
    started = time.monotonic()
    info = {}
    try:
        yield info
    except Exception as exc:
        log(f"FAILED {name} after {time.monotonic() - started:.1f}s: {type(exc).__name__}: {exc}")
        raise
    log(f"DONE  {name} ({time.monotonic() - started:.1f}s){_fmt(info)}")
    if metrics is not None:
        metrics[name] = {**details, **info}


def _row_metrics(operation_metrics):
    return {k: int(v) for k, v in (operation_metrics or {}).items() if k.endswith(ROW_METRIC_SUFFIX)}


def table_version(spark, table):
    """Current Delta version of the table, -1 when it does not exist yet."""
    if not spark.catalog.tableExists(table):
        return -1
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]


def table_id(spark, table):
    """Delta id of the table: another one after DROP and CREATE, the same after UNDROP."""
    return spark.sql(f"DESCRIBE DETAIL {table}").first()["id"]


def table_created_at(spark, table):
    """When the Delta table was created; None when Delta does not say."""
    return spark.sql(f"DESCRIBE DETAIL {table}").first()["createdAt"]


def table_rows(spark, table, version):
    """Row count of the table at a Delta version; None for version -1 (no table yet)."""
    if version is None or version < 0:
        return None
    return spark.sql(f"SELECT count(*) FROM {table}").first()[0]


def last_commit(spark, table):
    """Version, operation and row counts of the latest commit of a Delta table."""
    row = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    return {"version": row["version"], "operation": row["operation"], **_row_metrics(row["operationMetrics"])}


def commits_after(spark, table, version):
    """Commits newer than version, oldest first, as last_commit() dicts plus the operation predicate."""
    rows = spark.sql(f"DESCRIBE HISTORY {table}").where(f"version > {int(version)}").orderBy("version").collect()
    return [
        {
            "version": r["version"], "operation": r["operation"],
            "predicate": (r["operationParameters"] or {}).get("predicate", ""),
            **_row_metrics(r["operationMetrics"]),
        }
        for r in rows
    ]


def publish_task_values(values):
    """Job run page and downstream tasks ({{tasks.<task>.values.<key>}}); no-op outside a Databricks job."""
    try:
        from databricks.sdk.runtime import dbutils
        for key, value in values.items():
            dbutils.jobs.taskValues.set(key=key, value=json.loads(json.dumps(value, default=str)))
    except Exception:  # local runs and tests have no dbutils
        pass


def write_load_log(spark, catalog, record, insert=True):
    """Write the row of a load to {catalog}.dbx_framework._load_log: it replaces the RUNNING row of the same load
    (dataset, step, load_id), or is inserted without one.

    So one row per load remains, and a RUNNING row means the load is running or was killed. A RUNNING row replaces
    one too: the __log_lnd_RUNNING task writes it before the loader starts, load_run then fills it in.
    insert=False: only a RUNNING row is replaced, nothing is inserted (the outcome task of a loader that writes its
    own outcome: it covers a loader that died before writing one).
    """
    log_table = f"{catalog}.dbx_framework._load_log"
    fields = [f.split()[0] for f in LOG_SCHEMA.split(", ")]
    row = {
        **record,
        "sources": json.dumps(record.get("sources") or {}, default=str),
        "metrics": json.dumps(record.get("metrics") or {}, default=str),
    }
    df = spark.createDataFrame([tuple(row.get(f) for f in fields)], LOG_SCHEMA)
    if not spark.catalog.tableExists(log_table):
        # Normally created by ddl_dbx_framework.sql; mergeSchema keeps a first write possible without it.
        if insert:
            df.write.mode("append").option("mergeSchema", "true").saveAsTable(log_table)
        return
    df.createOrReplaceTempView("_load_log_outcome")
    # Built outside the f-string: a nested string with the same quotes needs Python 3.12, DBR 15.4 runs 3.11.
    insert_clause = "WHEN NOT MATCHED THEN INSERT *" if insert else ""
    # Only the RUNNING row: the outcome of an earlier attempt of a retried task with the same load_id stays.
    spark.sql(f"""
        MERGE INTO {log_table} AS t
        USING _load_log_outcome AS s
        ON t.dataset = s.dataset AND t.step = s.step AND t.load_id = s.load_id AND t.status = 'RUNNING'
        WHEN MATCHED THEN UPDATE SET *
        {insert_clause}
    """)


def latest_loads(spark, catalog, datasets):
    """{dataset: load_id of its latest successful load in {catalog}.dbx_framework._load_log, None when there is none}.

    A row keeps this as "sources", so a load links to the loads it read even when they ran in another job.
    """
    log_table = f"{catalog}.dbx_framework._load_log"
    found = {}
    if datasets and spark.catalog.tableExists(log_table):
        from pyspark.sql import functions as F  # tests of the other helpers run without pyspark
        rows = (
            spark.table(log_table)
            .where((F.col("status") == "SUCCESS") & F.col("dataset").isin(list(datasets)))
            .groupBy("dataset").agg(F.expr("max_by(load_id, finished_at)").alias("load_id"))
            .collect()
        )
        found = {r["dataset"]: r["load_id"] for r in rows}
    return {d: found.get(d) for d in datasets}


@contextmanager
def load_run(spark, catalog, dataset, loader, run_id, target, *, step, sources=None, **entry):
    """Wrap one load and always record its outcome in {catalog}.dbx_framework._load_log.

    step is one of the step constants above. sources maps each input dataset to the load_id it was read
    at (see latest_loads), or a source system object to None.
    The load fills the yielded record: total_rows, inserted_rows, upsert_rows, delete_rows, window_from/to,
    target_version and per-step "metrics" (pass record["metrics"] to step()).
    """
    try:
        spark.conf.set("spark.databricks.delta.commitInfo.userMetadata", f"run_id={run_id}")
    except Exception as exc:  # serverless (Spark Connect) does not allow this config: commits stay untagged
        log(f"Delta commits not tagged with run_id: {type(exc).__name__}")
    record = {
        "dataset": dataset, "step": step, "loader": loader, "load_id": run_id, "target": target,
        "sources": sources or {}, "started_at": datetime.now(timezone.utc), "metrics": {}, "status": "SUCCESS",
        "error": None, **entry,
    }
    log(f"LOAD  {step} {loader}: {dataset} -> {target}, run_id={run_id}")
    # A RUNNING row first, so a load in progress (or killed with its cluster) is visible in _load_log. The outcome
    # replaces it (write_load_log), so a RUNNING row is left only by a load that never finished.
    write_load_log(spark, catalog, {**record, "status": "RUNNING"})
    try:
        yield record
    except Exception as exc:
        record.update(status="FAILED", error=f"{type(exc).__name__}: {exc}"[:4000])
        raise
    finally:
        record["finished_at"] = datetime.now(timezone.utc)
        write_load_log(spark, catalog, record)
        summary = {
            k: record.get(k)
            for k in ("status", "step", "target", "target_version", "total_rows", "inserted_rows", "upsert_rows",
                      "delete_rows", "window_from", "window_to")
            if record.get(k) is not None
        }
        publish_task_values(summary)
        log(f"LOAD  {record['status']} in {(record['finished_at'] - record['started_at']).total_seconds():.1f}s"
            f"{_fmt(summary)}")


def notebook_dataset(notebook):
    """The path of a notebook, with or without .py -> <schema>.<object>, the dataset and table it writes."""
    dataset = layout.object_of(notebook)
    if dataset is None:
        raise ValueError(f"{notebook} is not catalog/<layer>/<schema>/<object>/<object>.py")
    return dataset


def notebook_result(value):
    """The dict a notebook returned with dbutils.notebook.exit(json.dumps(...)); {} when it returned nothing."""
    result = json.loads(value) if value else {}
    unknown = set(result) - set(NOTEBOOK_RESULT_KEYS)
    if unknown:
        raise ValueError(f"Notebook returned {sorted(unknown)}; allowed: {', '.join(NOTEBOOK_RESULT_KEYS)}")
    return result


def notebook_record(notebook, step, catalog, run_id, dataset=None):
    """The _load_log row of a notebook of catalog/ before its outcome; it writes the table its path names, or
    dataset for a notebook shared by a group of entities (catalog/<layer>/<schema>/<schema>__<group>.py)."""
    if step not in NOTEBOOK_STEPS:
        raise ValueError(f"step {step!r} is not a notebook step: {', '.join(NOTEBOOK_STEPS)}")
    dataset = dataset or notebook_dataset(notebook)
    return {
        "dataset": dataset, "step": step, "loader": "notebook", "load_id": run_id, "target": f"{catalog}.{dataset}",
        "sources": {}, "metrics": {}, "error": None,
    }
