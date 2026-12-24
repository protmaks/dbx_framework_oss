-- Runtime parameter: catalog. This file is safe to run independently.
-- Run by hand on a SQL warehouse or Databricks Runtime 16.3+ (several columns in one ALTER).
-- Columns and types as the loader writes them (dbx_framework/loads/excel_to_table.py).
USE CATALOG {{catalog}};

CREATE TABLE IF NOT EXISTS lnd_linkedin.post_analytics (
  row_number               STRING,
  column_a                 STRING,
  column_b                 STRING,
  column_c                 STRING,
  _source_file             STRING,
  _source_file_size        BIGINT,
  _source_file_modified_at TIMESTAMP,
  _ingestion_date          DATE,
  _ingestion_hour          INT,
  _load_id                 STRING,
  _loaded_at               TIMESTAMP
) CLUSTER BY (_ingestion_date);

COMMENT ON TABLE lnd_linkedin.post_analytics IS 'Exports of the statistics of LinkedIn posts, the rows of the sheet as they are. One file is one post on the day of the export: metrics, links and audience one under another. Grain: one row per file and row of its sheet.';

ALTER TABLE lnd_linkedin.post_analytics ALTER COLUMN
  row_number               COMMENT 'Number of the row on the sheet, from 1; empty rows are not loaded',
  column_a                 COMMENT 'Column A: name of a metric, link of the post or category of the audience',
  column_b                 COMMENT 'Column B: value of the metric, engagements of the link or value of the category',
  column_c                 COMMENT 'Column C: percent of the audience, empty in the other blocks',
  _source_file             COMMENT 'Path of the file; its folder export_date=YYYY-MM-DD is the day of the export',
  _source_file_size        COMMENT 'Size of the file in bytes',
  _source_file_modified_at COMMENT 'Time the file was last changed',
  _ingestion_date          COMMENT 'Day of the export, from the folder of the file',
  _ingestion_hour          COMMENT 'Always empty: the folders of the exports have no hour',
  _load_id                 COMMENT 'Job run id of the load that wrote the row',
  _loaded_at               COMMENT 'Time the row was written';
