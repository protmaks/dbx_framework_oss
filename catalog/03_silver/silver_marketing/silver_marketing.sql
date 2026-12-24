-- Runtime parameter: catalog. This file is safe to run independently.
USE CATALOG {{catalog}};

CREATE SCHEMA IF NOT EXISTS silver_marketing;

ALTER SCHEMA silver_marketing SET TAGS ('layer' = 'silver_business', 'domain' = 'marketing', 'source' = 'linkedin');
