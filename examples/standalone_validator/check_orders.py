"""Check a table with the SQL checks of the framework and nothing else of it: no Snowflake, no DQX, no service tables.

    python check_orders.py --sample            on your machine: a table of three rows, made for the run
    python check_orders.py --catalog <name>    on Databricks: <name>.silver_sales.sales_order, read only

The checks are the .sql files of dq/<schema>/<object>. The results are printed; the exit code is 1 when a check of
criticality error fails or a check cannot run.
"""
import argparse
from pathlib import Path
import sys
import tempfile

from pyspark.sql import SparkSession

from dbx_framework.dq.results import FAILED
from dbx_framework.dq.sql.run_dq import find_checks, report, run_check


# Databricks runs the file of a job through exec() without `__file__`; the script path is then argv[0].
CHECKS = Path(globals().get("__file__", sys.argv[0])).resolve().parent / "dq" / "silver_sales" / "sales_order"
SAMPLE_CATALOG = "spark_catalog"


def check_orders(spark, catalog):
    """{check: status} of every check of the table."""
    statuses = {}
    for rule in find_checks(CHECKS, catalog):
        found, _ = run_check(spark, rule)
        print(report(found, rule))
        statuses[rule["name"]] = found["status"]
    return statuses


def sample_session(folder):
    """A local Spark session with the sample table in the folder; an existing table is an error, not overwritten."""
    spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
             .config("spark.sql.warehouse.dir", Path(folder).as_uri()).getOrCreate())
    spark.sql("CREATE SCHEMA IF NOT EXISTS silver_sales")
    rows = spark.sql("SELECT * FROM VALUES (1, 10.0), (2, 25.5), (3, -4.0) AS t(order_id, amount)")
    rows.write.saveAsTable("silver_sales.sales_order")
    return spark


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--catalog", help="catalog of the table silver_sales.sales_order")
    source.add_argument("--sample", action="store_true", help="check a small table made for the run")
    args = parser.parse_args(argv)
    if args.sample:
        with tempfile.TemporaryDirectory() as folder:
            statuses = check_orders(sample_session(folder), SAMPLE_CATALOG)
    else:
        statuses = check_orders(SparkSession.builder.getOrCreate(), args.catalog)
    return 1 if set(statuses.values()) & set(FAILED) else 0


if __name__ == "__main__":
    # Not sys.exit(0): Databricks reports any SystemExit of a job as a failure.
    if main():
        sys.exit(1)
