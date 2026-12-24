"""Durable progress state for batch loaders.

Unlike ``_load_log``, this table is operational state: its retention must cover
the lifetime of a flow. The log remains an append-only observability record and
may be cleaned independently.
"""


STATE_TABLE = "dbx_framework._load_watermark"
# Rows are keyed by the full name of the target table (catalog.schema.table), passed as ``dataset``.


def _sql_string(value):
    return "'" + value.replace("'", "''") + "'"


def read_boundary(spark, state_table, dataset):
    """Return the last successfully confirmed upper bound for ``dataset``."""
    row = spark.sql(
        f"SELECT watermark FROM {state_table} WHERE dataset = {_sql_string(dataset)}"
    ).first()
    return row["watermark"] if row else None


def confirm_window(spark, state_table, dataset, window_to, load_id):
    """Confirm a successful window, never moving a watermark backwards."""
    spark.sql(
        f"""MERGE INTO {state_table} AS state
USING (SELECT {_sql_string(dataset)} AS dataset, {_sql_string(window_to)} AS watermark,
              {_sql_string(load_id)} AS load_id) AS success
ON state.dataset = success.dataset
WHEN MATCHED AND (state.watermark IS NULL OR state.watermark < success.watermark) THEN
  UPDATE SET watermark = success.watermark, updated_at = current_timestamp(),
             load_id = success.load_id
WHEN NOT MATCHED THEN
  INSERT (dataset, watermark, updated_at, load_id)
  VALUES (success.dataset, success.watermark, current_timestamp(), success.load_id)"""
    )


def reset(spark, state_table, dataset, load_id):
    """Forget the watermark of a dataset whose target table is gone: the next window starts at initial_from.

    The row stays (watermark NULL, load_id of the reset), so the reset is visible in the state table.
    """
    spark.sql(
        f"""UPDATE {state_table}
SET watermark = NULL, updated_at = current_timestamp(), load_id = {_sql_string(load_id)}
WHERE dataset = {_sql_string(dataset)} AND watermark IS NOT NULL"""
    )


def backfill(spark, state_table, dataset, from_boundary, load_id):
    """Rewind one dataset to request a replay from ``from_boundary``.

    This is deliberately explicit: a failed replay leaves the flow safely
    rewound, and a later normal run repeats the range instead of skipping it.
    """
    spark.sql(
        f"""MERGE INTO {state_table} AS state
USING (SELECT {_sql_string(dataset)} AS dataset, {_sql_string(from_boundary)} AS watermark,
              {_sql_string(load_id)} AS load_id) AS request
ON state.dataset = request.dataset
WHEN MATCHED THEN
  UPDATE SET watermark = request.watermark, updated_at = current_timestamp(),
             load_id = request.load_id
WHEN NOT MATCHED THEN
  INSERT (dataset, watermark, updated_at, load_id)
  VALUES (request.dataset, request.watermark, current_timestamp(), request.load_id)"""
    )
