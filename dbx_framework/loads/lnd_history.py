"""Shape source rows into Landing rows: snake_case names, the source types kept as they are.

Used by dbx_framework/loads/snowflake_to_table_history.py. Input rows carry the source columns plus the technical
columns _dbx_event_type, _dbx_event_time, _dbx_load_id and _dbx_loaded_at. History is not collapsed here: that is
Silver's job.
"""
import re

from pyspark.sql import functions as F

from dbx_framework.config.configs import version_key_columns


TECHNICAL_COLUMNS = ("_dbx_event_type", "_dbx_event_time", "_dbx_load_id", "_dbx_loaded_at")


def snake_case(name):
    return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()


def lnd_column(column):
    """The source column with its Landing name and its source type; used by the loader and the DQ alike.

    Landing keeps the types the connector reads (NUMBER(38,0) as decimal(38,0), TIMESTAMP_NTZ as timestamp):
    Silver sets its own types (casts of the Silver config).
    """
    return F.col(f"`{column}`").alias(snake_case(column))


def to_lnd(df, config):
    """Rename to snake_case, keep the source types (lnd_column). Data quality is checked by dbx_framework/dq, not here.

    No key or content hash: they depend on business_keys and ignore_changes_in, which may change, while Landing rows are
    never rewritten. Readers compute a hash when they read Landing (dbx_framework/pipelines/key_hash.py).
    """
    source_columns = [c for c in df.columns if c not in TECHNICAL_COLUMNS]
    renamed = {c: snake_case(c) for c in source_columns}
    if len(set(renamed.values())) != len(renamed):
        raise ValueError("Column names collide after snake_case conversion")
    present = set(renamed.values())
    # version_key and version_start exist only for the load types that read versions (delta, append).
    required = (set(config["business_keys"])
                | set(version_key_columns(config) if "version_key" in config else [])
                | {config[k] for k in ("version_start",) if k in config})
    if required - present:
        raise ValueError(f"Required columns missing in source: {sorted(required - present)}")

    out = df.select(
        *[lnd_column(c) for c in source_columns],
        F.col("_dbx_event_type"), F.col("_dbx_event_time").cast("timestamp").alias("_dbx_event_time"),
        F.col("_dbx_load_id"), F.col("_dbx_loaded_at"),
    )
    return out
