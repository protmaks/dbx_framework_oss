"""Load new Excel files of a Unity Catalog Volume into a Landing Delta table.

The landing directory is <landing_path>/export_date=YYYY-MM-DD/<file>.xlsx. The date folder is required: exports of
different days often have the same file name, and Auto Loader does not load an overwritten file again.
One sheet is read row by row as it is, without a header: the columns A, B, C, ... get the names of the config list
"columns" and every value is text. So a sheet may be a table or a form; Silver takes it apart.
Auto Loader finds the files and keeps the processed ones in the checkpoint. A file that breaks a rule (no such sheet,
a value outside the configured columns, no rows, not in a date folder) stops the load with its name, and nothing of
its batch is written. Correct or delete the file and run again.
The files of a batch are read on the driver, so they must fit in its memory (cloudFiles.maxFilesPerTrigger).
Job task: python_file dbx_framework/loads/excel_to_table.py, arguments in dbx_framework/loads/cli.py.
"""
from datetime import date
from io import BytesIO
from pathlib import Path
import re
import sys

# Run as a spark_python_task script: put the bundle root on the path so `dbx_framework.*` resolves.
# Databricks runs the file through exec() without `__file__`; the script path is then argv[0].
sys.path.insert(0, str(Path(globals().get("__file__", sys.argv[0])).resolve().parents[2]))

from pyspark import cloudpickle  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    DateType, IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

import dbx_framework  # noqa: E402
from dbx_framework.excel_functions import _ensure_openpyxl  # noqa: E402
from dbx_framework.loads import cli  # noqa: E402
from dbx_framework.loads.volume_to_table import EMPTY_LANDING_ERROR, append_batch  # noqa: E402
from dbx_framework.observability import FILE_LOG_TABLE, SRC_LND, load_run, step, table_version  # noqa: E402


LOADER = "excel_to_table"

ROW_NUMBER = "row_number"
DATE_FOLDER = re.compile(r"/export_date=(\d{4}-\d{2}-\d{2})/")


def export_date(path):
    """The date of the folder export_date=YYYY-MM-DD the file is in."""
    folder = DATE_FOLDER.search(path)
    try:
        return date.fromisoformat(folder.group(1))
    except (AttributeError, ValueError):
        raise ValueError(f"{path}: the file is not in a folder export_date=YYYY-MM-DD") from None


def read_sheet(content, path, columns, sheet_name=None):
    """The rows of one sheet as (row number, value of A, value of B, ...), all text; empty rows are left out.

    sheet_name None reads the first sheet. path only names the file in the errors.
    """
    _ensure_openpyxl()
    import openpyxl

    try:
        # data_only: the last calculated value of a formula, not its text.
        workbook = openpyxl.load_workbook(BytesIO(content), data_only=True)
    except Exception as exc:
        raise ValueError(f"{path}: cannot be read as .xlsx: {type(exc).__name__}: {exc}") from exc
    sheets = {sheet.title: sheet for sheet in workbook.worksheets}
    if sheet_name is not None and sheet_name not in sheets:
        raise ValueError(f"{path}: no sheet {sheet_name!r}, the file has {list(sheets)}")
    sheet = sheets[sheet_name] if sheet_name is not None else workbook.worksheets[0]

    rows = []
    for number, cells in enumerate(sheet.iter_rows(min_row=1, min_col=1, values_only=True), start=1):
        values = [None if value is None or value == "" else str(value) for value in cells]
        if any(value is not None for value in values[len(columns):]):
            raise ValueError(f"{path}: row {number} of sheet {sheet.title!r} has values outside the "
                             f"{len(columns)} configured columns {list(columns)}")
        values = values[:len(columns)]
        if any(value is not None for value in values):
            rows.append((str(number), *values, *[None] * (len(columns) - len(values))))
    if not rows:
        raise ValueError(f"{path}: sheet {sheet.title!r} has no rows")
    return rows


def lnd_schema(columns):
    """Row number and sheet columns as text, then the Landing technical columns of volume_to_table without _loaded_at."""
    return StructType([
        *[StructField(name, StringType()) for name in (ROW_NUMBER, *columns)],
        StructField("_source_file", StringType()),
        StructField("_source_file_size", LongType()),
        StructField("_source_file_modified_at", TimestampType()),
        StructField("_ingestion_date", DateType()),
        StructField("_ingestion_hour", IntegerType()),
        StructField("_load_id", StringType()),
    ])


def lnd_rows(files, columns, sheet_name, run_id):
    """Rows of lnd_schema for the files of a batch (binaryFile: path, length, modificationTime, content)."""
    return [
        (*row, file["path"], file["length"], file["modificationTime"], day, None, run_id)
        for file in files
        for day in [export_date(file["path"])]
        for row in read_sheet(file["content"], file["path"], columns, sheet_name)
    ]


def load_batch(batch, batch_id, columns, sheet_name, dataset, target_table, file_log_table, run_id):
    """Read every file of a micro-batch, then append the rows to Landing and the files to the file log."""
    rows = lnd_rows(batch.collect(), columns, sheet_name, run_id)
    if rows:
        df = batch.sparkSession.createDataFrame(rows, lnd_schema(columns))
        append_batch(df.withColumn("_loaded_at", F.current_timestamp()), batch_id, dataset, target_table, file_log_table)


def new_files(spark, landing_path, options=None):
    """Stream of the .xlsx files Auto Loader has not processed yet; options overrides the defaults."""
    reader = spark.readStream.format("cloudFiles")
    for key, value in {
        "cloudFiles.format": "binaryFile",
        "cloudFiles.maxFilesPerTrigger": "100",
        "pathGlobFilter": "*.xlsx",
        # A failed batch is replayed with the same files: without this, deleting a broken file would not help.
        "ignoreMissingFiles": "true",
        **(options or {}),
    }.items():
        reader = reader.option(key, value)
    return reader.load(landing_path)


def check_columns(columns):
    """The config list "columns": unique lower case names that do not clash with the columns of the loader."""
    bad = [c for c in columns if not re.fullmatch(r"[a-z][a-z0-9_]*", c) or c == ROW_NUMBER]
    if not columns or bad or len(set(columns)) != len(columns):
        raise ValueError(f"columns must be unique snake_case names other than {ROW_NUMBER!r}, not {columns}")


def run(spark, landing_path, target_table, columns, checkpoint_path, run_id, catalog, file_log_table,
        sheet_name=None, options=None):
    check_columns(columns)
    # On serverless and Standard access mode foreachBatch runs in its own process, which may not find the files of the
    # bundle: send the functions of the framework with the batch function instead of their names.
    cloudpickle.register_pickle_by_value(dbx_framework)
    dataset = target_table.split(".", 1)[1]
    with load_run(spark, catalog, dataset, LOADER, run_id, target_table, step=SRC_LND,
                  sources={landing_path: None}) as record:
        with step("stream new files", record["metrics"], path=landing_path, checkpoint=checkpoint_path) as s:
            try:
                source = new_files(spark, landing_path, options)
            except Exception as exc:
                # The first run before any file has landed.
                if EMPTY_LANDING_ERROR not in str(exc):
                    raise
                s["batches"], s["files"] = 0, 0
                record["inserted_rows"] = 0
                return
            query = (
                source.select("path", "modificationTime", "length", "content")
                .writeStream.foreachBatch(
                    lambda batch, batch_id: load_batch(
                        batch, batch_id, columns, sheet_name, dataset, target_table, file_log_table, run_id)
                )
                .option("checkpointLocation", checkpoint_path)
                .trigger(availableNow=True)
                .start()
            )
            query.awaitTermination()
            progress = [p for p in query.recentProgress if p["numInputRows"]]
            s["batches"], s["files"] = len(progress), sum(p["numInputRows"] for p in progress)
        with step("read file log", record["metrics"], table=file_log_table) as f:
            # The stream counts files, the rows of their sheets are only in the file log.
            f["rows"] = (
                spark.table(file_log_table).where(F.col("load_id") == run_id).where(F.col("target") == target_table)
                .agg(F.sum("row_count")).first()[0] or 0
            ) if s["files"] else 0
        record.update(target_version=table_version(spark, target_table), inserted_rows=f["rows"])


def parse_args(argv=None):
    return cli.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    config = cli.read_load_config(args, LOADER)
    run(
        SparkSession.builder.getOrCreate(),
        landing_path=cli.resolve(config, "landing_path", args),
        target_table=f"{args.catalog}.{config['target_table']}",
        columns=config["columns"],
        checkpoint_path=cli.checkpoint_path(config, args),
        run_id=args.run_id,
        catalog=args.catalog,
        file_log_table=f"{args.catalog}.{config.get('file_log_table', FILE_LOG_TABLE)}",
        sheet_name=config.get("sheet_name"),
        options=config.get("autoloader_options"),
    )


if __name__ == "__main__":
    main()
