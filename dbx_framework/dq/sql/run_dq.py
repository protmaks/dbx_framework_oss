"""SQL checks of Silver and Gold: every dq/<schema>/<object>/<check>.sql is one rule (dq/README.md).

A check file says in its header what it checks and what passes; the query below returns the numbers or rows:

  -- check: one row per order_id                    what is checked (the message in the results)
  -- expect: duplicates = 0                         PASS when this is true on every row the query returns
  -- criticality: error                             error (default): a failure fails the job; warn: only reported
  SELECT count(*) AS cnt, count(*) - count(DISTINCT order_id) AS duplicates
  FROM {{catalog}}.silver_sales.sales_order

`expect: no rows` instead: PASS when the query returns nothing, every returned row is a failure (list the bad rows).
{{catalog}} is replaced with --catalog. The object checked is <schema>.<object> from the folders of the file.

One DQ job per object: orchestration/dq/<layer>/<domain>/<domain>__<object>__dq_<layer>.job.yml runs this file with --checks
dq/<schema>/<object> (or one .sql file of it). Every check runs, then the task fails when an error check
failed. Results: _dq_results / _dq_issues with dq_type SQL (dbx_framework/dq/results.py); the values the
query returned are in _dq_results.metrics, PASS included.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[3]))

from dbx_framework.dq.results import (  # noqa: E402
    ERROR, FAILED, ISSUE_SAMPLE, ISSUE_SCHEMA, ISSUES_TABLE, RESULT_SCHEMA, RESULTS_TABLE, WARN, outcome,
)
from dbx_framework.observability import log, table_version  # noqa: E402


# dq_type of this engine in _dq_results and _dq_issues.
SQL = "SQL"
CHECK_INPUT = "sql"
NO_ROWS = "no rows"
PASS_COLUMN = "__dq_pass"
# Rows of a result kept in metrics: an aggregate check returns one row, a row check its bad rows (in _dq_issues).
METRIC_ROWS = 5
_NAME = re.compile(r"^[a-z0-9_]+$")
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_HEADER = re.compile(r"^--\s*(check|expect|criticality)\s*:\s*(.*?)\s*$", re.IGNORECASE)


def parse_check(path, catalog):
    """The rule of one check file; a file that does not say what it expects is rejected."""
    path = Path(path)
    if path.parent.parent.parent.name != "dq" or not _NAME.match(path.stem):
        raise ValueError(f"{path}: a check is dq/<schema>/<object>/<snake_case_name>.sql")
    text = path.read_text(encoding="utf-8")
    meta = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        if not line.startswith("--"):
            break
        found = _HEADER.match(line)
        if found:
            meta[found.group(1).lower()] = found.group(2)
    criticality = meta.get("criticality", ERROR).lower()
    if criticality not in (ERROR, WARN):
        raise ValueError(f"{path.name}: criticality must be {ERROR} or {WARN}, not {criticality!r}")
    for key in ("check", "expect"):
        if not meta.get(key):
            raise ValueError(f"{path.name}: add the header line '-- {key}: ...'")
    query = text.replace("{{catalog}}", catalog).strip().rstrip(";").strip()
    if not [ln for ln in query.splitlines() if ln.strip() and not ln.strip().startswith("--")]:
        raise ValueError(f"{path.name}: no query")
    expect = meta["expect"]
    return {
        "name": path.stem, "target_table": f"{path.parent.parent.name}.{path.parent.name}",
        "criticality": criticality, "check": {"function": f"expect: {expect}"},
        "description": meta["check"], "expect": NO_ROWS if expect.lower() == NO_ROWS else expect, "query": query,
    }


def find_checks(path, catalog):
    """Rules of one object: every .sql of its folder dq/<schema>/<object> by name, or one .sql file of it."""
    path = Path(path)
    if path.suffix != ".sql" and path.parent.parent.name != "dq":
        raise ValueError(f"{path}: --checks is dq/<schema>/<object> or one .sql file in it")
    files = [path] if path.suffix == ".sql" else sorted(path.glob("*.sql"))
    if not files:
        raise ValueError(f"No checks in {path}")
    return [parse_check(f, catalog) for f in files]


def run_check(spark, rule):
    """(outcome with the returned values in metrics, failed rows as JSON); a query that cannot run is ERROR.

    The query runs again for the failed rows only when it failed: serverless has no cache.
    """
    from pyspark.sql import functions as F

    try:
        result = spark.sql(rule["query"])
        columns = result.columns
        passes = F.lit(False) if rule["expect"] == NO_ROWS else F.coalesce(F.expr(rule["expect"]), F.lit(False))
        checked = result.withColumn(PASS_COLUMN, passes)
        first = checked.limit(METRIC_ROWS).collect()
        totals = checked.agg(F.count(F.lit(1)).alias("rows"),
                             F.sum(F.when(~F.col(PASS_COLUMN), 1).otherwise(0)).alias("failed")).first()
        rows, failed_rows = totals["rows"], totals["failed"] or 0
        metrics = {"rows": rows, "values": [{c: r[c] for c in columns} for r in first]}
        if failed_rows == 0:
            got = json.dumps(metrics["values"][0], default=str) if metrics["values"] else "0 rows"
            details = f"{rule['description']}: expect {rule['expect']} holds, got {got}"
            return dict(outcome(rule, "PASS", 0, details), metrics=metrics), []
        failed = checked.where(~F.col(PASS_COLUMN)).select(*[F.col(f"`{c}`") for c in columns])
        sample = [json.dumps(r.asDict(recursive=True), default=str) for r in failed.limit(ISSUE_SAMPLE).collect()]
        status = "FAIL" if rule["criticality"] == ERROR else "WARN"
        broken = (f"returned {rows} rows" if rule["expect"] == NO_ROWS
                  else f"is false on {failed_rows} of {rows} rows")
        details = f"{rule['description']}: expect {rule['expect']} {broken}, first: {sample[0]}"
        return dict(outcome(rule, status, failed_rows, details), metrics=metrics), sample
    except Exception as error:
        return dict(outcome(rule, "ERROR", 0, f"{type(error).__name__}: {error}"), metrics=None), []


def object_version(spark, name):
    """Delta version of a table; None for a view or a missing object."""
    try:
        version = table_version(spark, name)
    except Exception:
        return None
    return version if version >= 0 else None


def report(found, rule):
    """One readable line per check in the task output."""
    return f"{found['status']:<5} {rule['target_table']}.{rule['name']} [{rule['criticality']}] {found['details']}"


def run(args, spark=None):
    """Run and persist the SQL checks, returning the outcomes and the failed error checks."""
    if spark is None:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.getOrCreate()
    if not _IDENTIFIER.match(args.catalog):
        raise ValueError(f"Unsafe catalog: {args.catalog!r}")

    rules = find_checks(args.checks, args.catalog)
    checked_at = datetime.now(timezone.utc)
    log(f"{len(rules)} SQL checks")

    outcomes, versions = [], {}
    for rule in rules:
        target = f"{args.catalog}.{rule['target_table']}"
        if target not in versions:
            versions[target] = object_version(spark, target)
        found, rows = run_check(spark, rule)
        log(report(found, rule))
        result = (checked_at, args.run_id, SQL, None, rule["target_table"], versions[target], None, None, None,
                  CHECK_INPUT, found["check_name"], found["check_function"], found["criticality"], found["status"],
                  found["failed_rows"], None, None,
                  json.dumps(found["metrics"], default=str) if found["metrics"] else None, found["details"])
        # Each check is appended right away: a later check that hangs keeps the earlier results.
        spark.createDataFrame([result], RESULT_SCHEMA).write.mode("append").saveAsTable(
            f"{args.catalog}.{RESULTS_TABLE}")
        if rows:
            issues = [(checked_at, args.run_id, SQL, rule["target_table"], CHECK_INPUT, rule["name"], rule["criticality"],
                       found["details"], row) for row in rows]
            spark.createDataFrame(issues, ISSUE_SCHEMA).write.mode("append").saveAsTable(
                f"{args.catalog}.{ISSUES_TABLE}")
        outcomes.append(dict(found, target_table=rule["target_table"]))

    failed = {f"{o['target_table']}.{o['check_name']}": o["status"]
              for o in outcomes if o["status"] in FAILED and o["criticality"] == ERROR}
    counts = {s: sum(o["status"] == s for o in outcomes) for s in ("PASS", "WARN", "FAIL", "ERROR")}
    log(f"SQL checks: {counts}")
    return outcomes, failed


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--checks", required=True, help="dq/<schema>/<object>, or one .sql file in it")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--run-id", required=True)
    return parser.parse_args(argv)


def main(argv=None):
    _, failed = run(parse_args(argv))
    if failed:
        raise RuntimeError(f"DQ failed: {failed}")


if __name__ == "__main__":
    main()
