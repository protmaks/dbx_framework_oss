"""Bronze of the pipeline linkedin__post_analytics__sdp: the streaming table bronze_linkedin.post_analytics_sdp.

The Excel files of the Volume, row by row, with the columns and types of the contract the job uses too
(catalog/02_bronze/bronze_linkedin/post_analytics/post_analytics.json). The pipeline has no Landing: the files stay in the
Volume. It keeps the list of the loaded files itself, so an update reads only new ones.
A file that cannot be read (not .xlsx, no rows, not in a folder export_date=YYYY-MM-DD) fails the update with its name and
nothing of its batch is written. Correct or delete the file and start the next update.
This file only declares the table: `spark` comes from the pipeline, and an update may run the file several times.
"""
from pathlib import Path

from pyspark import cloudpickle, pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

import dbx_framework
from dbx_framework.config.configs import read_json
from dbx_framework.core.layout import object_file
from dbx_framework.loads.excel_to_table import ROW_NUMBER, export_date, new_files, read_sheet
from dbx_framework.loads.table_to_table import contract_schema, source_system

ROOT = Path(dbx_framework.__file__).resolve().parents[1]
CATALOG = spark.conf.get("linkedin.catalog")  # noqa: F821

# The same files, columns and contract as the job linkedin__post_analytics__src_lnd_bronze_silver.
FILES = read_json(str(object_file("lnd_linkedin.post_analytics", ROOT, ".json")))
BRONZE = read_json(str(object_file("bronze_linkedin.post_analytics", ROOT, ".json")))
COLUMNS = FILES["columns"]
CONTRACT = contract_schema(BRONZE["contract"])

# The functions that read a file run on the workers, which may not find the files of the bundle: send their code.
cloudpickle.register_pickle_by_value(dbx_framework)


@F.udf(ArrayType(StructType([StructField(name, StringType()) for name in (ROW_NUMBER, *COLUMNS)])))
def sheet_rows(path, content):
    """The rows of the first sheet of a file; an error names the file and stops the update."""
    export_date(path)  # Silver takes the day of the export from the folder
    return read_sheet(content, path, COLUMNS)


@dp.table(
    name=f"{CATALOG}.bronze_linkedin.post_analytics_sdp",
    comment="Exports of the statistics of LinkedIn posts, loaded by the pipeline linkedin__post_analytics__sdp; rows are "
            "only added. Grain: one row per file and row of its sheet.",
)
@dp.expect_all_or_fail({f"{field.name} is filled": f"{field.name} IS NOT NULL"
                        for field in CONTRACT.fields if not field.nullable})
def post_analytics_sdp():
    return (
        new_files(spark, FILES["landing_path"].format(catalog=CATALOG))  # noqa: F821
        .select(F.col("path").alias("_source_file"), F.explode(sheet_rows("path", "content")).alias("sheet"))
        .select(
            *[F.col(f"sheet.{field.name}").cast(field.dataType).alias(field.name) for field in CONTRACT.fields],
            "_source_file",
            F.current_timestamp().alias("_ingested_at"),
            F.lit(source_system(f"{CATALOG}.{FILES['target_table']}")).alias("_source_system"),
        )
    )
