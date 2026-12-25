"""Daily DQ of a Bronze SCD2 table with DQX: the rules of dbx_framework/dq/dqx/rules.py run by dbx_framework/dq/runner.py.

Job task: python_file dbx_framework/dq/dqx/run_dq.py with the Landing config (--config: the source and its versions),
the Bronze config (--bronze-config) and the DQ settings (--dq-config) of the dataset (arguments as in
dbx_framework/loads/cli.py). DQX (databricks-labs-dqx) must be installed on the cluster, see
orchestration/_job_clusters/dqx_libraries.yml. Fails the task when a rule of criticality error failed or could not run.
"""
from functools import partial
from pathlib import Path
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[3]))

from pyspark.sql import SparkSession, functions as F  # noqa: E402
from pyspark.sql.window import Window  # noqa: E402

from dbx_framework.config.configs import read_json  # noqa: E402
from dbx_framework.core.events import CHECK_FAILED  # noqa: E402
from dbx_framework.core.plugins import plugins_of  # noqa: E402
from dbx_framework.dq import runner  # noqa: E402
from dbx_framework.dq.dqx.rules import checks, validate  # noqa: E402
from dbx_framework.dq.runner import ERROR, ISSUE_SAMPLE, LOADER, WARN, outcome  # noqa: E402
from dbx_framework.loads import cli  # noqa: E402


# The plugin of this job (dbx_framework/plugins/quality/dqx) and its dq_type in _dq_results and _dq_issues.
PLUGIN = "dqx"
DQX = "DQX"
# Names of the DQX result columns (ExtraParams.result_column_names).
RESULT_COLUMNS = {"errors": "dq_errors", "warnings": "dq_warnings"}


def make_engine(spark):
    """DQX engine writing its results to the dq_errors and dq_warnings columns."""
    from databricks.labs.dqx.config import ExtraParams
    from databricks.labs.dqx.engine import DQEngine

    from dbx_framework.connections.workspace_client import workspace_client

    return DQEngine(workspace_client(), spark=spark, extra_params=ExtraParams(result_column_names=RESULT_COLUMNS))


def validate_rules(engine, rules_by_input):
    """Let DQX reject unknown functions or arguments before any data is read."""
    for name, rules in rules_by_input.items():
        status = engine.validate_checks(rules)
        if status.has_errors:
            raise ValueError(f"Invalid DQX rules for input {name}: {status.errors}")


def issues(checked, columns):
    """One row per failed rule of a checked row: the DQX results exploded, the row itself as JSON."""
    row = F.to_json(F.struct(*[F.col(f"`{c}`") for c in columns]))
    parts = [
        checked.select(F.explode(RESULT_COLUMNS[kind]).alias("i"), row.alias("row_data")).select(
            F.lit(criticality).alias("criticality"), F.col("i.name").alias("check_name"),
            F.col("i.message").alias("message"), F.coalesce(F.col("i.skipped"), F.lit(False)).alias("skipped"),
            "row_data",
        )
        for kind, criticality in (("errors", ERROR), ("warnings", WARN))
    ]
    return parts[0].unionByName(parts[1])


def summarize(issue_rows, rules):
    """Status per rule: ERROR when DQX skipped it, FAIL (error) or WARN (warn) when rows failed, else PASS."""
    stats = {
        r["check_name"]: r
        for r in issue_rows.groupBy("check_name").agg(
            F.count("*").alias("failed_rows"), F.max("skipped").alias("skipped"), F.first("message").alias("message"),
        ).collect()
    }
    outcomes = []
    for rule in rules:
        found = stats.get(rule["name"])
        if found is None:
            outcomes.append(outcome(rule, "PASS"))
        elif found["skipped"]:
            outcomes.append(outcome(rule, "ERROR", 0, found["message"]))
        else:
            status = "FAIL" if rule.get("criticality", ERROR) == ERROR else "WARN"
            outcomes.append(outcome(rule, status, found["failed_rows"], found["message"]))
    return outcomes


def issue_sample(issue_rows, limit=ISSUE_SAMPLE):
    """At most `limit` failed rows per rule, for _dq_issues."""
    order = Window.partitionBy("check_name").orderBy("message", "row_data")
    return (
        issue_rows.where(~F.col("skipped"))
        .withColumn("_n", F.row_number().over(order))
        .where(F.col("_n") <= limit)
        .select("check_name", "criticality", "message", "row_data")
    )


def apply_checks(engine, df, rules, ref_dfs):
    checked = engine.apply_checks_by_metadata(df, rules, ref_dfs=ref_dfs)
    # With an observer configured DQX also returns its metrics observation.
    return checked[0] if isinstance(checked, tuple) else checked


def run_input(engine, df, rules, ref_dfs):
    """Outcomes and sampled failed rows of one input; an exception becomes ERROR outcomes, not a crash."""
    try:
        found = issues(apply_checks(engine, df, rules, ref_dfs), df.columns).cache()
        try:
            return summarize(found, rules), issue_sample(found).collect()
        finally:
            found.unpersist()
    except Exception as error:
        return [outcome(rule, "ERROR", 0, f"{type(error).__name__}: {error}") for rule in rules], []


def run(args, spark=None, engine=None):
    """Run and persist the DQX DQ of one dataset, returning the outcomes and the failed rules."""
    spark = spark or SparkSession.builder.getOrCreate()
    engine = engine or make_engine(spark)

    def plan(config):
        validate(config)
        rules_by_input = checks(config)
        validate_rules(engine, rules_by_input)
        return rules_by_input

    return runner.run(args, DQX, plan, partial(run_input, engine), spark)


def parse_args(argv=None):
    return cli.parse_args(argv, connector=True, dq=True)


def main(argv=None):
    args = parse_args(argv)
    cli.read_load_config(args, LOADER)
    registry = plugins_of(args.connector_config)
    _, failed = registry.get(PLUGIN, "quality").check(SparkSession.builder.getOrCreate(), args)
    if failed:
        registry.events.emit(CHECK_FAILED, table=read_json(args.bronze_config)["target_table"], failed=failed,
                             catalog=args.catalog, run_id=args.run_id)
        raise RuntimeError(f"DQ failed: {failed}")


if __name__ == "__main__":
    main()
