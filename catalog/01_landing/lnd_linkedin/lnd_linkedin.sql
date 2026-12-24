-- Runtime parameter: catalog. This file is safe to run independently.
USE CATALOG {{catalog}};

CREATE SCHEMA IF NOT EXISTS lnd_linkedin;

ALTER SCHEMA lnd_linkedin SET TAGS ('layer' = 'lnd', 'source' = 'linkedin');

-- Landing of the Excel exports: files/post_analytics/export_date=YYYY-MM-DD/<file>.xlsx
CREATE VOLUME IF NOT EXISTS lnd_linkedin.files;
