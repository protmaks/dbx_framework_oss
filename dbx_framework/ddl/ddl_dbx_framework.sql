-- Runtime parameter: catalog. This file is safe to run independently.
-- Framework service tables: all names start with an underscore.
USE CATALOG {{catalog}};

CREATE SCHEMA IF NOT EXISTS dbx_framework;

-- Streaming state of every flow (Auto Loader file state and schema, Delta stream offsets), one folder per flow:
-- checkpoints/<target layer schema>/<source_schema>/<table>. Deleting a folder makes the flow reload everything.
CREATE VOLUME IF NOT EXISTS dbx_framework.checkpoints;

-- Files generated for test delivery and operational distribution.
CREATE VOLUME IF NOT EXISTS dbx_framework.distribution;

-- One row per rule per DQ run, also for failed runs: Bronze by dbx_framework/dq/runner.py (DQX), Silver and Gold by
-- dbx_framework/dq/sql/run_dq.py (SQL check files dq/<schema>/<object>/*.sql, one job <domain>__<object> - [dq_silver] / [dq_gold] per table). Shared schema: dbx_framework/dq/results.py.
CREATE TABLE IF NOT EXISTS dbx_framework._dq_results (
  checked_at TIMESTAMP,
  run_id STRING COMMENT 'job run id',
  dq_type STRING COMMENT 'rule engine of the DQ run: DQX (dbx_framework/dq/dqx, Bronze) or SQL (dbx_framework/dq/sql, Silver and Gold)',
  source_table STRING COMMENT 'DQX: the Snowflake table Bronze is compared with (SCHEMA.TABLE); SQL: NULL',
  target_table STRING COMMENT 'table checked, schema.table without the catalog: a Bronze table (DQX), a Silver or Gold object (SQL)',
  target_version BIGINT COMMENT 'Delta version of target_table checked: Bronze at the start of the run (DQX), the object at check time (SQL; NULL for a view)',
  completed_through STRING COMMENT 'source time the checked load is complete through',
  window_from DATE,
  window_to DATE,
  check_input STRING COMMENT 'counts, diff, bronze, sample, sample_same_day, source (dbx_framework/dq/inputs.py), load_log, or sql (a SQL check file)',
  check_name STRING,
  check_function STRING COMMENT 'DQX check function, or for SQL its expect: line, what passes (e.g. expect: duplicates = 0)',
  criticality STRING COMMENT 'error fails the job, warn does not',
  status STRING COMMENT 'PASS, FAIL, WARN, ERROR (the rule could not run)',
  failed_rows BIGINT,
  source_rows BIGINT COMMENT 'DQX counts: Bronze rows the source makes, started in the period (system_day START)',
  target_rows BIGINT COMMENT 'DQX counts: the same in target_table (Bronze)',
  metrics STRING COMMENT 'counts: JSON per axis and event type: source_rows, target_rows, source_same_day_rows, target_same_day_rows, days, differing_days; SQL: what the query returned (rows, values of the first rows), PASS included',
  details STRING COMMENT 'DQX message of a failed row; SQL: what was checked, expected and returned; or the error'
) USING DELTA;
COMMENT ON TABLE dbx_framework._dq_results IS 'Data quality results: one row per rule per DQ run of a table (target_table), also for failed runs. Bronze by dbx_framework/dq/runner.py (dq_type DQX), Silver and Gold by dbx_framework/dq/sql/run_dq.py (dq_type SQL). status PASS, FAIL, WARN or ERROR; a failed error rule fails the DQ job. Sample failed rows are in _dq_issues (run_id).';

-- Failed rows of the DQ runs, at most ISSUE_SAMPLE per rule and run (dbx_framework/dq/results.py), every engine.
CREATE TABLE IF NOT EXISTS dbx_framework._dq_issues (
  checked_at TIMESTAMP,
  run_id STRING COMMENT 'job run id, joins _dq_results',
  dq_type STRING COMMENT 'rule engine of the DQ run, as in _dq_results',
  target_table STRING COMMENT 'table checked, schema.table, as in _dq_results',
  check_input STRING,
  check_name STRING,
  criticality STRING,
  message STRING COMMENT 'DQX message (compare_datasets: the row diff as JSON); SQL: what was checked, expected and returned',
  row_data STRING COMMENT 'JSON of the checked row'
) USING DELTA;
COMMENT ON TABLE dbx_framework._dq_issues IS 'Sample of failed rows of the DQ runs: at most a fixed number per rule and run, the row as JSON in row_data and the rule message. Written by dbx_framework/dq/runner.py (DQX) and dbx_framework/dq/sql/run_dq.py (SQL); dq_type tells the engine. Joins _dq_results on run_id and check_name.';

-- One row per load of one dataset, written by dbx_framework/observability.py (write_load_log): RUNNING at the start
-- (in a src job by the __log_lnd_RUNNING task, before the Landing loader), replaced by SUCCESS or FAILED (MERGE) at the
-- end. A RUNNING row: the load is running or was killed.
-- Deletion vectors give row-level concurrency, so the MERGEs of parallel jobs do not conflict.
-- A Landing table loaded by a src job gets a src_lnd row, its Bronze SCD2 table a lnd_bronze row, every business model a
-- business_silver row and every Gold object a business_gold row. sources links a row to the loads it read.
CREATE TABLE IF NOT EXISTS dbx_framework._load_log (
  dataset STRING COMMENT 'schema.table of the target',
  step STRING COMMENT 'src_lnd, lnd_bronze, business_silver, business_gold',
  load_id STRING COMMENT 'job run id',
  window_from STRING,
  window_to STRING,
  total_rows BIGINT COMMENT 'rows in the target after the load (Landing at target_version, Silver)',
  upsert_rows BIGINT,
  delete_rows BIGINT,
  inserted_rows BIGINT,
  status STRING COMMENT 'RUNNING (load running or killed), SUCCESS or FAILED (its outcome, replaces the RUNNING row)',
  error STRING,
  started_at TIMESTAMP,
  finished_at TIMESTAMP,
  loader STRING,
  target STRING,
  sources STRING COMMENT 'JSON: input dataset -> load_id it was read at; source system object -> null',
  target_version BIGINT,
  metrics STRING COMMENT 'JSON: step name -> the numbers the step reported'
) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true');
ALTER TABLE dbx_framework._load_log SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true');
COMMENT ON TABLE dbx_framework._load_log IS 'Load audit log: per load of one dataset and layer step (src_lnd, lnd_bronze, business_silver, business_gold, ...) one row: RUNNING at the start, replaced by SUCCESS or FAILED at the end; a RUNNING row means the load is running or was killed. Holds the window, row counts, status, error, target Delta version, per-step metrics and the load_id of every input read (sources). Written by load_run in dbx_framework/observability.py.';
ALTER TABLE dbx_framework._load_log ALTER COLUMN status COMMENT 'RUNNING (load running or killed), SUCCESS or FAILED (its outcome, replaces the RUNNING row)';

-- Durable progress state for loaders that use a time watermark. Unlike
-- _load_log this is not an audit table and must not be removed by log retention.
CREATE TABLE IF NOT EXISTS dbx_framework._load_watermark (
  dataset STRING,
  watermark STRING,
  updated_at TIMESTAMP,
  load_id STRING,
  target_id STRING COMMENT 'Delta id of the target table the watermark was confirmed for; NULL: not checked (full_reload, after a reset or a backfill)',
  target_version BIGINT COMMENT 'Delta version of the target table when the watermark was confirmed'
) USING DELTA;
COMMENT ON TABLE dbx_framework._load_watermark IS 'Watermark per target table (catalog.schema.table) for loaders with a time window: every source event up to watermark is in the target. Advanced only after a successful chunk, rewound by a backfill, set to NULL when the target table of a full_reload is missing. Read and written by dbx_framework/load_state.py. Durable state, not an audit table: never delete rows.';
ALTER TABLE dbx_framework._load_watermark ALTER COLUMN dataset COMMENT 'Full name of the target table: catalog.schema.table';

-- One row per source file ingested by Auto Loader, written by dbx_framework/loads/volume_to_table.py.
-- Audit and reconciliation only: files are found by Auto Loader (checkpoint), never through this table.
-- Load status and errors of the run are in _load_log (load_id = load_id).
CREATE TABLE IF NOT EXISTS dbx_framework._load_file_log (
  dataset STRING,
  file_path STRING,
  file_size BIGINT,
  file_modified_at TIMESTAMP,
  ingestion_date DATE,
  ingestion_hour INT,
  row_count BIGINT,
  load_id STRING,
  batch_id BIGINT,
  target STRING,
  loaded_at TIMESTAMP
) USING DELTA;
COMMENT ON TABLE dbx_framework._load_file_log IS 'File ingestion audit: one row per source file loaded by Auto Loader (path, size, modification time, row count, load_id). Written by dbx_framework/loads/volume_to_table.py. Audit and reconciliation only: files are tracked by the Auto Loader checkpoint, not by this table.';

-- Tables each product is built from, rebuilt daily by dbx_framework/product_lineage.py from the product tags of the
-- Gold tables and system.access.table_lineage. product_lineage.py recreates it from this definition on every run
-- (CREATE OR REPLACE): no history, and a changed definition needs no migration.
CREATE TABLE IF NOT EXISTS dbx_framework._product_lineage (
  product STRING COMMENT 'product tag of the Gold table (Gold schema DDL), e.g. Sales',
  gold_table STRING COMMENT 'Gold table of the product, schema.table',
  table_name STRING COMMENT 'table gold_table is built from, schema.table; the Gold table itself at depth 0',
  type STRING COMMENT 'kind of table_name (information_schema.tables.table_type): TABLE (managed or external), VIEW, MATERIALIZED_VIEW, STREAMING_TABLE, FOREIGN, METRIC_VIEW',
  layer STRING COMMENT 'layer tag of the schema of table_name: lnd, bronze, silver, silver_business, gold',
  depth INT COMMENT 'fewest lineage steps from table_name to gold_table',
  refreshed_at TIMESTAMP COMMENT 'UTC, run that wrote the row'
) USING DELTA;
COMMENT ON TABLE dbx_framework._product_lineage IS 'Product lineage: per product and Gold table every table of the catalog it is built from (system.access.table_lineage of the last 90 days, walked upstream, the dbx_framework schema and dropped tables excluded). Products come from the product tag of the Gold schemas. Rebuilt daily by dbx_framework/product_lineage.py.';

-- One row per file and channel delivery, written by dbx_framework/distribution_log.py. Channel-specific fields are
-- populated by EMAIL, SFTP or VOLUME; the other channel fields stay NULL.
-- Existing tables missing newer columns are upgraded by dbx_framework/ddl/run_ddl.py after this file runs.
CREATE TABLE IF NOT EXISTS dbx_framework._distribution_files (
  reporting_date DATE COMMENT 'date the file reports on',
  product STRING COMMENT 'product the file belongs to, e.g. Sales',
  distribution_name STRING COMMENT 'name of the distribution (distribution_name of its config, display_name by default)',
  job_name STRING COMMENT 'job that generated and sent the file',
  run_id STRING COMMENT 'job run id',
  file_name STRING COMMENT 'attached file; NULL when it was not generated',
  remote_path STRING COMMENT 'folder the file was uploaded to: on the SFTP server, or /Volumes/... for a Volume',
  volume_path STRING COMMENT 'Volume folder where the file was archived',
  channel STRING COMMENT 'EMAIL, SFTP or VOLUME',
  source_table STRING COMMENT 'Gold source table',
  display_name STRING COMMENT 'Name of the distribution for people (display_name of its config)',
  row_count BIGINT COMMENT 'data rows in the file, header excluded; NULL when it was not generated',
  file_size_bytes BIGINT COMMENT 'NULL when the file was not generated',
  generated_at TIMESTAMP COMMENT 'UTC; NULL when the file was not generated',
  sent_at TIMESTAMP COMMENT 'UTC, accepted by the mail server; NULL when not sent',
  status STRING COMMENT 'RUNNING, SENT or FAILED',
  error STRING COMMENT 'why it failed',
  attempts INT COMMENT 'send attempts of the run; 0 when the file was not generated',
  updated_at TIMESTAMP COMMENT 'UTC, last write of the row: a RUNNING row not updated for long is a killed run',
  sender STRING COMMENT 'From address',
  to_recipients STRING COMMENT 'To addresses, comma separated',
  cc_recipients STRING COMMENT 'Cc addresses, comma separated',
  subject STRING,
  message_id STRING COMMENT 'Message-ID of the email accepted by the mail server',
  sftp_host STRING COMMENT 'SFTP server; NULL for a copy to a Volume'
) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors' = 'true');
ALTER TABLE dbx_framework._distribution_files SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true');
COMMENT ON TABLE dbx_framework._distribution_files IS 'Delivery audit for every file and channel: EMAIL, SFTP or VOLUME. One row per reporting date, product, distribution and run; channel-specific fields are nullable.';
