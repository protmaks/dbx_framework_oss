"""Load new files of a Unity Catalog Volume into a Landing Delta table with Auto Loader.

The landing directory is <landing_path>/ingestion_date=YYYY-MM-DD/hour=HH/... (see snowflake_to_volume).
Auto Loader (cloudFiles) finds the files on its own and keeps the processed ones in the checkpoint, so a run
reads only files that arrived after the previous run: no listing by date, no file lookup in control tables.
One checkpoint per flow; the inferred schema is kept next to it. A new source column stops the load
(failOnNewColumns) until the contract and the schema are updated on purpose.
Every ingested file gets one row in dbx_framework._load_file_log (audit and reconciliation only).
Job task: python_file dbx_framework/loads/volume_to_table.py, arguments in dbx_framework/loads/cli.py.
"""
from pathlib import Path
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[2]))

from pyspark.sql import SparkSession, functions as F  # noqa: E402

from dbx_framework.loads import cli  # noqa: E402
from dbx_framework.observability import FILE_LOG_TABLE, SRC_LND, load_run, step, table_version  # noqa: E402


LOADER = "volume_to_table"


# Columns the Landing table adds to the source columns; Bronze drops all but _source_file.
LND_TECHNICAL = (
    "_source_file", "_source_file_size", "_source_file_modified_at",
    "_ingestion_date", "_ingestion_hour", "_load_id", "_loaded_at",
)
PARTITION_COLUMNS = ("ingestion_date", "hour")
EMPTY_LANDING_ERROR = "CF_EMPTY_DIR_FOR_SCHEMA_INFERENCE"


def autoloader_options(file_format, checkpoint_path, extra=None):
    """cloudFiles options of one flow; extra (config autoloader_options) overrides the defaults."""
    return {
        "cloudFiles.format": file_format,
        "cloudFiles.schemaLocation": checkpoint_path,
        "cloudFiles.schemaEvolutionMode": "failOnNewColumns",
        "cloudFiles.partitionColumns": ",".join(PARTITION_COLUMNS),
        # Skips _SUCCESS, _committed_* and other marker files of the Spark writer.
        "pathGlobFilter": f"*.{file_format}",
        **(extra or {}),
    }


def with_file_columns(df, run_id):
    """Add the Landing technical columns: source file, landing partition and load."""
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_source_file_size", F.col("_metadata.file_size"))
        .withColumn("_source_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingestion_date", F.col("ingestion_date").cast("date"))
        .withColumn("_ingestion_hour", F.col("hour").cast("int"))
        .drop(*PARTITION_COLUMNS)
        .withColumn("_load_id", F.lit(run_id))
        .withColumn("_loaded_at", F.current_timestamp())
    )


def file_log_rows(batch, dataset, target_table, batch_id):
    """One audit row per source file of a micro-batch."""
    return (
        batch.groupBy(
            "_source_file", "_source_file_size", "_source_file_modified_at",
            "_ingestion_date", "_ingestion_hour", "_load_id",
        )
        .agg(F.count(F.lit(1)).alias("row_count"), F.max("_loaded_at").alias("loaded_at"))
        .select(
            F.lit(dataset).alias("dataset"),
            F.col("_source_file").alias("file_path"),
            F.col("_source_file_size").alias("file_size"),
            F.col("_source_file_modified_at").alias("file_modified_at"),
            F.col("_ingestion_date").alias("ingestion_date"),
            F.col("_ingestion_hour").alias("ingestion_hour"),
            "row_count",
            F.col("_load_id").alias("load_id"),
            F.lit(batch_id).cast("long").alias("batch_id"),
            F.lit(target_table).alias("target"),
            "loaded_at",
        )
    )


def append_batch(batch, batch_id, dataset, target_table, file_log_table):
    """Append a micro-batch to Landing and its files to the file log.

    txnAppId/txnVersion make a replayed batch (restart after a failure) a no-op instead of a duplicate.
    """
    try:
        batch.persist()
        persisted = True
    except Exception:  # serverless may not allow it: the batch is read again for every write, with the same rows
        persisted = False
    try:
        if batch.isEmpty():
            return
        (
            batch.write.format("delta").mode("append")
            .option("txnAppId", f"{target_table}:lnd").option("txnVersion", batch_id)
            .saveAsTable(target_table)
        )
        (
            file_log_rows(batch, dataset, target_table, batch_id).write.format("delta").mode("append")
            .option("txnAppId", f"{target_table}:file_log").option("txnVersion", batch_id)
            .saveAsTable(file_log_table)
        )
    finally:
        if persisted:
            batch.unpersist()


def run(spark, landing_path, file_format, target_table, checkpoint_path, run_id, catalog,
        file_log_table, options=None):
    dataset = target_table.split(".", 1)[1]
    with load_run(spark, catalog, dataset, LOADER, run_id, target_table, step=SRC_LND,
                  sources={landing_path: None}) as record:
        with step("stream new files", record["metrics"], path=landing_path, checkpoint=checkpoint_path) as s:
            reader = spark.readStream.format("cloudFiles")
            for key, value in autoloader_options(file_format, checkpoint_path, options).items():
                reader = reader.option(key, value)
            try:
                source = reader.load(landing_path)
            except Exception as exc:
                # The first run before any file has landed: nothing to infer the schema from yet.
                if EMPTY_LANDING_ERROR not in str(exc):
                    raise
                s["batches"], s["read_rows"] = 0, 0
                record["inserted_rows"] = 0
                return
            query = (
                with_file_columns(source, run_id)
                .writeStream.foreachBatch(
                    lambda batch, batch_id: append_batch(batch, batch_id, dataset, target_table, file_log_table)
                )
                .option("checkpointLocation", checkpoint_path)
                .trigger(availableNow=True)
                .start()
            )
            query.awaitTermination()
            progress = [p for p in query.recentProgress if p["numInputRows"]]
            s["batches"], s["read_rows"] = len(progress), sum(p["numInputRows"] for p in progress)
        with step("read file log", record["metrics"], table=file_log_table) as f:
            f["files"] = (
                spark.table(file_log_table).where(F.col("load_id") == run_id).where(F.col("target") == target_table)
                .count() if s["read_rows"] else 0
            )
        record.update(target_version=table_version(spark, target_table), inserted_rows=s["read_rows"])


def parse_args(argv=None):
    return cli.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    config = cli.read_load_config(args, LOADER)
    run(
        SparkSession.builder.getOrCreate(),
        landing_path=cli.resolve(config, "landing_path", args),
        file_format=config.get("file_format", "parquet"),
        target_table=f"{args.catalog}.{config['target_table']}",
        checkpoint_path=cli.checkpoint_path(config, args),
        run_id=args.run_id,
        catalog=args.catalog,
        file_log_table=f"{args.catalog}.{config.get('file_log_table', FILE_LOG_TABLE)}",
        options=config.get("autoloader_options"),
    )


if __name__ == "__main__":
    main()
