# Databricks notebook source
# DBTITLE 1,imports
import json
import os
import sys

sys.path.insert(0, os.path.abspath("../../../.."))

from dbx_framework.models import MATERIALIZATIONS, apply

# COMMAND ----------

# DBTITLE 1,widgets
# materialization: view (recreated only when MODEL_SQL changed) or table (rebuilt every run); from the job of the model.
dbutils.widgets.text("catalog", "demo_dev")
dbutils.widgets.dropdown("materialization", "view", list(MATERIALIZATIONS))

catalog = dbutils.widgets.get("catalog").strip()
materialization = dbutils.widgets.get("materialization").strip()

print(f"catalog: {catalog}")
print(f"materialization: {materialization}")

# COMMAND ----------

# DBTITLE 1,MODEL_SQL - silver_marketing.linkedin_post
# Spark SQL of the model; names resolve in the catalog of the run. dbx_framework/models.py applies it as a view or a table.
# try_*: a value that cannot be read becomes NULL, so one wrong file does not stop every reader of the view; the DQ
# check of the model finds it.
MODEL_SQL = """
CREATE OR REPLACE VIEW silver_marketing.linkedin_post (
  post_id,
  export_date,
  post_url,
  published_at,
  impressions,
  members_reached,
  profile_viewers,
  followers_gained,
  social_engagements,
  reactions,
  comments,
  reposts,
  saves,
  sends,
  link_engagements,
  premium_custom_button_engagements
)
AS
WITH files AS (
  -- one file is one post: its metrics become the columns of one row; links and audience are not read
  SELECT
    _source_file,
    max(_ingested_at)                                                                    AS ingested_at,
    max(column_b) FILTER (WHERE column_a = 'Post URL')                                   AS post_url,
    max(column_b) FILTER (WHERE column_a = 'Post Date')                                  AS post_date,
    max(column_b) FILTER (WHERE column_a = 'Post Publish Time')                          AS post_time,
    max(column_b) FILTER (WHERE column_a = 'Impressions')                                AS impressions,
    max(column_b) FILTER (WHERE column_a = 'Members reached')                            AS members_reached,
    max(column_b) FILTER (WHERE column_a = 'Profile viewers from this post')             AS profile_viewers,
    max(column_b) FILTER (WHERE column_a = 'Followers gained from this post')            AS followers_gained,
    max(column_b) FILTER (WHERE column_a = 'Social engagements')                         AS social_engagements,
    max(column_b) FILTER (WHERE column_a = 'Reactions')                                  AS reactions,
    max(column_b) FILTER (WHERE column_a = 'Comments')                                   AS comments,
    max(column_b) FILTER (WHERE column_a = 'Reposts')                                    AS reposts,
    max(column_b) FILTER (WHERE column_a = 'Saves')                                      AS saves,
    max(column_b) FILTER (WHERE column_a = 'Sends on LinkedIn')                          AS sends,
    max(column_b) FILTER (WHERE column_a = 'Link engagements')                           AS link_engagements,
    max(column_b) FILTER (WHERE column_a = 'Premium custom button engagements')          AS premium_custom_button_engagements
  FROM bronze_linkedin.post_analytics
  GROUP BY _source_file
),
typed AS (
  SELECT
    _source_file,
    ingested_at,
    -- .../<author>_<title>-share-<id>-<code> or ...-ugcPost-<id>-<code>
    nullif(regexp_extract(post_url, '-(share|ugcPost)-([0-9]+)', 2), '')                 AS post_id,
    try_cast(regexp_extract(_source_file, '/export_date=([0-9-]+)/', 1) AS DATE)         AS export_date,
    post_url,
    try_to_timestamp(concat(post_date, ' ', post_time), 'M/d/yyyy h:mm a')               AS published_at,
    try_cast(replace(impressions, ',', '') AS BIGINT)                                    AS impressions,
    try_cast(replace(members_reached, ',', '') AS BIGINT)                                AS members_reached,
    try_cast(replace(profile_viewers, ',', '') AS BIGINT)                                AS profile_viewers,
    try_cast(replace(followers_gained, ',', '') AS BIGINT)                               AS followers_gained,
    try_cast(replace(social_engagements, ',', '') AS BIGINT)                             AS social_engagements,
    try_cast(replace(reactions, ',', '') AS BIGINT)                                      AS reactions,
    try_cast(replace(comments, ',', '') AS BIGINT)                                       AS comments,
    try_cast(replace(reposts, ',', '') AS BIGINT)                                        AS reposts,
    try_cast(replace(saves, ',', '') AS BIGINT)                                          AS saves,
    try_cast(replace(sends, ',', '') AS BIGINT)                                          AS sends,
    try_cast(replace(link_engagements, ',', '') AS BIGINT)                               AS link_engagements,
    try_cast(replace(premium_custom_button_engagements, ',', '') AS BIGINT)              AS premium_custom_button_engagements
  FROM files
),
ranked AS (
  -- several files of a post on one day: the last loaded one; in one load the larger totals, they only grow.
  -- A file without a post id stays a row of its own, for the DQ check to find.
  SELECT
    *,
    row_number() OVER (
      PARTITION BY coalesce(post_id, _source_file), export_date
      ORDER BY ingested_at DESC, impressions DESC, _source_file
    ) AS position
  FROM typed
)
SELECT
  post_id,
  export_date,
  post_url,
  published_at,
  impressions,
  members_reached,
  profile_viewers,
  followers_gained,
  social_engagements,
  reactions,
  comments,
  reposts,
  saves,
  sends,
  link_engagements,
  premium_custom_button_engagements
FROM ranked
WHERE position = 1
"""

# COMMAND ----------

# DBTITLE 1,apply
result = apply(spark, catalog, MODEL_SQL, materialization)

# COMMAND ----------

# DBTITLE 1,result for _load_log
dbutils.notebook.exit(json.dumps(result))
