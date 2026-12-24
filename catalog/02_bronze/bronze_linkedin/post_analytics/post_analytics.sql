-- Runtime parameter: catalog. This file is safe to run independently.
-- Run by hand on a SQL warehouse or Databricks Runtime 16.3+ (several columns in one ALTER).
-- The contract of post_analytics.json, then the columns the loader adds (dbx_framework/loads/table_to_table.py).
USE CATALOG {{catalog}};

CREATE TABLE IF NOT EXISTS bronze_linkedin.post_analytics (
  row_number     INT,
  column_a       STRING,
  column_b       STRING,
  column_c       STRING,
  _source_file   STRING,
  _ingested_at   TIMESTAMP,
  _source_system STRING,
  _run_id        STRING
);

COMMENT ON TABLE bronze_linkedin.post_analytics IS 'Exports of the statistics of LinkedIn posts, every file that was loaded into Landing; rows are only added. The metrics are totals at the time of the export, so a later file of the same post is a new snapshot. Grain: one row per file and row of its sheet.';

ALTER TABLE bronze_linkedin.post_analytics ALTER COLUMN
  row_number     COMMENT 'Number of the row on the sheet, from 1; empty rows are not loaded',
  column_a       COMMENT 'Column A: name of a metric, link of the post or category of the audience',
  column_b       COMMENT 'Column B: value of the metric, engagements of the link or value of the category',
  column_c       COMMENT 'Column C: percent of the audience, empty in the other blocks',
  _source_file   COMMENT 'Path of the file; its folder export_date=YYYY-MM-DD is the day of the export',
  _ingested_at   COMMENT 'Time the row was written',
  _source_system COMMENT 'Source of the Landing schema: linkedin',
  _run_id        COMMENT 'Job run id of the load that wrote the row';
