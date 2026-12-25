"""Append new Landing rows to a Bronze Delta table, validated against the dataset contract.

Used for Landing -> Bronze of file based flows (see volume_to_table). Reads only rows added to Landing since the
previous run (Delta stream, checkpoint, AvailableNow) and appends them insert-only; a replayed batch is a no-op.
The contract is the "contract" list of the dataset config: one {"name", "type", "nullable"} entry per
column, type in Spark JSON form ("string", "date", "decimal(18,10)").
With the plugin governance on, the load stops before it reads anything when the data owner has not classified a column of
the contract yet (dbx_framework/governance/pii_file.py): Bronze only adds rows, so a column left out would stay empty.
Job task: python_file dbx_framework/loads/table_to_table.py, arguments in dbx_framework/loads/cli.py.
"""
from pathlib import Path
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[2]))

from pyspark import cloudpickle  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402
from pyspark.sql.types import StructType  # noqa: E402

import dbx_framework  # noqa: E402
from dbx_framework.core.plugins import governance_of  # noqa: E402
from dbx_framework.loads import cli  # noqa: E402
from dbx_framework.loads.volume_to_table import LND_TECHNICAL  # noqa: E402
from dbx_framework.observability import LND_BRONZE, commits_after, latest_loads, load_run, step, table_version  # noqa: E402


LOADER = "table_to_table"


# Landing technical columns carried to Bronze for lineage; the other ones stay in Landing.
CARRIED_TO_BRONZE = ("_source_file",)


def contract_schema(columns):
    """Build the contract StructType from the config column list."""
    return StructType.fromJson({
        "type": "struct",
        "fields": [
            {"name": c["name"], "type": c["type"], "nullable": c.get("nullable", True), "metadata": {}}
            for c in columns
        ],
    })


def normalize_to_contract(df, contract, dataset="dataset", passthrough=()):
    """Reject drift, cast fields explicitly and validate required values.

    passthrough columns are not part of the drift check and are appended unchanged after the contract.
    """

    input_columns = {column.lower(): column for column in df.columns if column not in passthrough}
    if len(input_columns) != len(df.columns) - len(passthrough):
        raise ValueError("Input has duplicate column names when compared case-insensitively")

    expected = {field.name.lower() for field in contract.fields}
    actual = set(input_columns)
    missing = sorted(expected - actual)
    unexpected = sorted(actual - expected)
    if missing or unexpected:
        raise ValueError(
            f"Schema drift for {dataset}: missing={missing}, unexpected={unexpected}"
        )

    normalized = df.select(
        *[
            F.col("`" + input_columns[field.name.lower()].replace("`", "``") + "`")
            .cast(field.dataType)
            .alias(field.name)
            for field in contract.fields
        ],
        *passthrough,
    )
    for field in contract.fields:
        if not field.nullable and normalized.filter(F.col(field.name).isNull()).limit(1).count():
            raise ValueError(f"Required column {field.name} contains NULL values")
    return normalized


def source_system(source_table):
    """<source> of the Landing table <catalog>.lnd_<source>.<table>: the schema of Landing names the source."""
    schema = source_table.split(".")[-2]
    source = schema.removeprefix("lnd_")
    if source in ("", schema):
        raise ValueError(f"{source_table} is not in a Landing schema lnd_<source>, so its source system is not known")
    return source


def append_batch(batch, batch_id, contract, source, target_table, run_id):
    # foreachBatch runs in its own session on Standard access mode: set ANSI casts here.
    batch.sparkSession.conf.set("spark.sql.ansi.enabled", "true")
    if batch.isEmpty():
        return
    lnd_only = [c for c in LND_TECHNICAL if c not in CARRIED_TO_BRONZE]
    rows = normalize_to_contract(batch.drop(*lnd_only), contract_schema(contract), target_table, CARRIED_TO_BRONZE)
    (
        rows
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit(source))
        .withColumn("_run_id", F.lit(run_id))
        .write.format("delta").mode("append")
        .option("txnAppId", f"{target_table}:bronze").option("txnVersion", batch_id)
        .saveAsTable(target_table)
    )


def protect_columns(spark, contract, target_table, governance):
    """Tag the columns of the contract before the first row is written; stop when that is not possible yet."""
    catalog, dataset = target_table.split(".", 1)
    columns, classified = [c["name"] for c in contract], governance.classified_columns(dataset)
    waiting = [c for c in columns if c.lower() not in classified]
    if waiting:
        raise ValueError(f"{dataset}: the data owner has to classify columns of the contract first: {waiting}. Nothing was "
                         f"read, the rows stay in Landing for the next run")
    if not spark.catalog.tableExists(target_table):
        raise ValueError(f"{target_table} does not exist, so its columns cannot be tagged before the first rows: describe it "
                         f"with CREATE TABLE in its table file {dataset.split('.')[1]}.sql and deploy")
    governance.tag_columns(spark, catalog, dataset, columns)


def run(spark, source_table, target_table, contract, checkpoint_path, run_id, catalog, governance=None):
    """contract is the config column list, see contract_schema; governance the plugin that knows which columns are
    classified (governance_of), None when it is switched off."""
    source = source_system(source_table)
    # On serverless and Standard access mode foreachBatch runs in its own process, which may not find the files of the
    # bundle: send the functions of the framework with the batch function instead of their names.
    cloudpickle.register_pickle_by_value(dbx_framework)
    dataset = target_table.split(".", 1)[1]
    sources = latest_loads(spark, catalog, [source_table.split(".", 1)[1]])
    with load_run(spark, catalog, dataset, LOADER, run_id, target_table, step=LND_BRONZE, sources=sources) as record:
        if not spark.catalog.tableExists(source_table):
            # Landing is created by the first file Auto Loader ingests.
            record["inserted_rows"] = 0
            return
        if governance:
            protect_columns(spark, contract, target_table, governance)
        # foreachBatch runs in its own process on Standard access mode, so its counters cannot be returned:
        # the numbers come from the stream progress and the Delta history of the Bronze table instead.
        version_before = table_version(spark, target_table)
        with step("stream new Landing rows and append", record["metrics"], source=source_table, checkpoint=checkpoint_path,
                  version_before=version_before) as s:
            query = (
                spark.readStream.table(source_table)
                .writeStream.foreachBatch(
                    lambda batch, batch_id: append_batch(batch, batch_id, contract, source, target_table, run_id)
                )
                .option("checkpointLocation", checkpoint_path)
                .trigger(availableNow=True)
                .start()
            )
            query.awaitTermination()
            progress = [p for p in query.recentProgress if p["numInputRows"]]
            s["batches"], s["read_rows"] = len(progress), sum(p["numInputRows"] for p in progress)
        with step("read append results", record["metrics"], table=target_table) as s:
            writes = [c for c in commits_after(spark, target_table, version_before) if c["operation"] == "WRITE"]
            s["commits"], s["inserted_rows"] = len(writes), sum(c.get("numOutputRows", 0) for c in writes)
        record.update(target_version=table_version(spark, target_table), inserted_rows=s["inserted_rows"])


def parse_args(argv=None):
    return cli.parse_args(argv, environment=True)


def main(argv=None):
    args = parse_args(argv)
    config = cli.read_load_config(args, LOADER)
    governance = governance_of(args.connector_env)
    run(
        SparkSession.builder.getOrCreate(),
        source_table=f"{args.catalog}.{config['source_table']}",
        target_table=f"{args.catalog}.{config['target_table']}",
        contract=config["contract"],
        checkpoint_path=cli.checkpoint_path(config, args),
        run_id=args.run_id,
        catalog=args.catalog,
        governance=governance,
    )


if __name__ == "__main__":
    main()
