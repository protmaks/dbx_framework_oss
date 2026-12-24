-- Runtime parameter: catalog. This file is safe to run independently.
USE CATALOG {{catalog}};

CREATE SCHEMA IF NOT EXISTS gold_marketing;

ALTER SCHEMA gold_marketing SET TAGS ('layer' = 'gold', 'domain' = 'marketing', 'source' = 'linkedin', 'product' = 'Marketing');
