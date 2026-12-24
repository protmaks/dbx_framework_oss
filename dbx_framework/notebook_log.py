"""_load_log rows of a notebook of catalog/, written by framework tasks around its job task.

The notebook task runs the notebook itself (the Job graph and the lineage show it between the tables) and never
writes _load_log. The job wraps it, whatever the notebook does, and the graph branches after it. Each task is
named after the status it writes: __log_<name>_<status>, <name> = bronze in a src job, <table> in a Gold job.
  __log_<name>_RUNNING: --status RUNNING, before the notebook.
  __log_<name>_SUCCESS: --status SUCCESS, run_if ALL_SUCCESS: with what the notebook returned through
                      dbutils.notebook.exit(json.dumps({...})) (sources, metrics, total_rows; NOTEBOOK_RESULT_KEYS).
  __log_<name>_FAILED:  --status FAILED, run_if AT_LEAST_ONE_FAILED: with the error of the notebook; then it fails
                      itself, so the job run is Failed (its status follows the leaf tasks).
The outcome row replaces the RUNNING row (write_load_log).
The two outcome tasks pass --task-run-id {{tasks.<task>.run_id}} and read the run output of the notebook task.
A notebook shared by a group of entities (Bronze SCD2: catalog/<layer>/<schema>/<schema>__<group>.py) names no table
in its path: its three tasks pass --dataset <schema>.<entity>.
Tasks that read the table of the notebook depend on __log_<name>_SUCCESS. tests/unit/test_notebook_log.py checks
the wiring of every job.

The Landing loader task of a src job (spark_python_task dbx_framework/loads/snowflake_to_table_history.py) is wrapped the
same way by __log_lnd_RUNNING, __log_lnd_SUCCESS and __log_lnd_FAILED, with --loader <loader> and --dataset <Landing
table> instead of --notebook. The loader writes its own row (load_run: window, row counts, metrics), so:
  RUNNING:          written before the task starts; load_run fills the same row in when the loader starts.
  SUCCESS, FAILED:  only replace a row still RUNNING, never insert one: the loader wrote its outcome already, unless
                    it failed before load_run (config, connection) or its cluster died.
"""
import argparse
from datetime import datetime, timezone
from pathlib import Path
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[1]))

from dbx_framework.observability import (  # noqa: E402
    log, notebook_record, notebook_result, publish_task_values, write_load_log,
)


RUNNING = "RUNNING"
SUCCESS = "SUCCESS"
FAILED = "FAILED"
# Result states of a task that never started (upstream failed): it has no RUNNING row, so it gets no outcome row.
NOT_STARTED = {"EXCLUDED", "UPSTREAM_FAILED", "UPSTREAM_CANCELED", "UPSTREAM_EVICTED"}


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--status", required=True, choices=(RUNNING, SUCCESS, FAILED), help="_load_log status")
    parser.add_argument("--notebook", default="", help="catalog/<layer>/<schema>/<object>/<object>.py")
    parser.add_argument("--loader", default="", help="instead of --notebook: a loader task that writes its own row")
    parser.add_argument("--dataset", default="", help="<schema>.<object>: a shared notebook "
                                                      "(catalog/<layer>/<schema>/*.py) or the table of --loader")
    parser.add_argument("--step", required=True)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--task-run-id", default="", help="SUCCESS, FAILED: {{tasks.<notebook task>.run_id}}")
    args = parser.parse_args(argv)
    if bool(args.notebook) == bool(args.loader):
        parser.error("give one of --notebook and --loader")
    if args.loader and not args.dataset:
        parser.error("--loader needs --dataset, the table the loader writes")
    return args


def _time(epoch_ms):
    return datetime.fromtimestamp(epoch_ms / 1000, timezone.utc) if epoch_ms else None


def outcome(record, status, state, returned, error, start_ms, end_ms):
    """The SUCCESS or FAILED row of the notebook task run; None when the notebook never started."""
    if state in NOT_STARTED:
        return None
    row = {**record, "status": status, "error": None, "started_at": _time(start_ms),
           "finished_at": _time(end_ms) or datetime.now(timezone.utc)}
    if status == SUCCESS:
        try:
            row.update(notebook_result(returned))
        except ValueError as exc:  # a wrong return value fails the run, as a wrong load would
            row.update(status=FAILED, error=str(exc))
    else:
        row["error"] = (error or f"task {state}")[:4000]
    return row


def main(argv=None):
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    record = notebook_record(args.notebook, args.step, args.catalog, args.run_id, args.dataset or None)
    if args.loader:
        record["loader"] = args.loader
    status = args.status
    if status == RUNNING:
        write_load_log(spark, args.catalog, {**record, "status": status, "started_at": datetime.now(timezone.utc)})
        log(f"LOAD  {status} {args.step}: {record['dataset']}, run_id={args.run_id}")
        return

    from dbx_framework.connections.workspace_client import workspace_client

    output = workspace_client().jobs.get_run_output(int(args.task_run_id))
    state = output.metadata.state.result_state
    state = state.value if state else None
    returned = output.notebook_output.result if output.notebook_output and not args.loader else None
    row = outcome(record, status, state, returned, output.error, output.metadata.start_time,
                  output.metadata.end_time)
    if row is None:
        raise RuntimeError(f"Task of {record['dataset']} did not start ({state}): no _load_log row")
    # A loader wrote its outcome itself: only a row it left RUNNING (it died before load_run ended) is replaced.
    write_load_log(spark, args.catalog, row, insert=not args.loader)
    publish_task_values({"status": row["status"], "step": row["step"], "target": row["target"]})
    log(f"LOAD  {row['status']} {args.step}: {row['dataset']}, run_id={args.run_id}")
    if row["status"] != SUCCESS:
        raise RuntimeError(f"Task of {row['dataset']} {state}: {row['error']}")


if __name__ == "__main__":
    main()
