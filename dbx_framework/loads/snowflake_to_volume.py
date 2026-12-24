"""Read a Snowflake table with the Spark Snowflake connector and land it as Parquet in a Volume.

Files go to <landing_path>/ingestion_date=YYYY-MM-DD/hour=HH/run_id=<run id>/ (UTC, time of the run), where
volume_to_table picks them up with Auto Loader. The run_id folder keeps several runs of one hour apart.
Job task: python_file dbx_framework/loads/snowflake_to_volume.py, arguments in dbx_framework/loads/cli.py.
"""
from datetime import datetime, timezone
from pathlib import Path
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[2]))

from pyspark.sql import SparkSession  # noqa: E402

from dbx_framework.config.connectors import load_spark_connector  # noqa: E402
from dbx_framework.connections.snowflake_sql import check_identifier  # noqa: E402
from dbx_framework.core.plugins import connect_source  # noqa: E402
from dbx_framework.loads import cli  # noqa: E402
from dbx_framework.observability import SRC_LND, load_run, step  # noqa: E402


LOADER = "snowflake_to_volume"


def landing_partition(landing_path, run_id, now=None):
    """Folder of one run under the landing path, by UTC ingestion date and hour."""
    now = now or datetime.now(timezone.utc)
    return f"{landing_path.rstrip('/')}/ingestion_date={now:%Y-%m-%d}/hour={now:%H}/run_id={run_id}"


def run(spark, connector_config, source_table, landing_path, run_id, catalog):
    """source_table is schema.table in Snowflake."""
    query = f"SELECT * FROM {check_identifier(source_table)}"
    read = connect_source("snowflake", spark, connector_config)
    source = f"{load_spark_connector(connector_config)['database']}.{source_table}"
    target_path = landing_partition(landing_path, run_id)

    with load_run(spark, catalog, source_table, LOADER, run_id, target_path, step=SRC_LND,
                  sources={source: None}) as record:
        with step("extract to parquet", record["metrics"], source=source, path=target_path):
            # The folder belongs to this run only: overwrite just makes a retried task start clean.
            read(query).write.mode("overwrite").parquet(target_path)
        with step("count written rows", record["metrics"]) as s:
            # Parquet row counts come from file footers, so this does not query Snowflake again.
            s["rows"] = spark.read.parquet(target_path).count()
        record["inserted_rows"] = s["rows"]


def parse_args(argv=None):
    return cli.parse_args(argv, connector=True)


def main(argv=None):
    args = parse_args(argv)
    config = cli.read_load_config(args, LOADER)
    run(
        SparkSession.builder.getOrCreate(),
        connector_config=args.connector_config,
        source_table=config["source_table"],
        landing_path=cli.resolve(config, "landing_path", args),
        run_id=args.run_id,
        catalog=args.catalog,
    )


if __name__ == "__main__":
    main()
