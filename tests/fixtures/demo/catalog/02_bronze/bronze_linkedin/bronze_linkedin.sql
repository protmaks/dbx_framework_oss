-- Runtime parameter: catalog. This file is safe to run independently.
USE CATALOG {{catalog}};

CREATE SCHEMA IF NOT EXISTS bronze_linkedin;

ALTER SCHEMA bronze_linkedin SET TAGS ('layer' = 'bronze', 'source' = 'linkedin');
