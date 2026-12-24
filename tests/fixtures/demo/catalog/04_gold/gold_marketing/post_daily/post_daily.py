# Databricks notebook source
# DBTITLE 1,imports
from datetime import date
import json
import os
import sys

sys.path.insert(0, os.path.abspath("../../../.."))

from dbx_framework.observability import latest_loads
from dbx_framework.pipelines.key_hash import hash_expr

# COMMAND ----------

# DBTITLE 1,widgets
# Export days to build. Empty: every day of Silver, so a file that was loaded late also corrects the days after it.
dbutils.widgets.text("catalog", "demo_dev")
dbutils.widgets.text("from_date", "")
dbutils.widgets.text("to_date", "")

catalog = dbutils.widgets.get("catalog").strip()
from_date = dbutils.widgets.get("from_date").strip()
to_date = dbutils.widgets.get("to_date").strip()

print(f"catalog: {catalog}")
print(f"from_date: {from_date}")
print(f"to_date: {to_date}")

# COMMAND ----------

# DBTITLE 1,parameters
# A row is AMENDED when one of these totals differs from the previous export of the post.
TRACKED_COLUMNS = ("impressions", "members_reached", "followers_gained", "social_engagements", "link_engagements")

silver_table = f"{catalog}.silver_marketing.linkedin_post"
gold_table = f"{catalog}.gold_marketing.post_daily"

if from_date or to_date:
    from_date = date.fromisoformat(from_date or to_date).isoformat()
    to_date = date.fromisoformat(to_date or from_date).isoformat()
    if from_date > to_date:
        raise ValueError(f"from_date {from_date} is after to_date {to_date}")
else:
    days = spark.sql(f"SELECT min(export_date) AS first, max(export_date) AS last FROM {silver_table}").first()
    if days["first"] is None:
        dbutils.notebook.exit(json.dumps({"sources": {}, "metrics": {"skipped": f"{silver_table} has no exports"}}))
    from_date, to_date = days["first"].isoformat(), days["last"].isoformat()

print(f"days: {from_date} .. {to_date}")

# COMMAND ----------

# DBTITLE 1,exports
# Every export, not only the ones of the days: the growth of the first day needs the export before it.
(
    spark.sql(f"""
        SELECT export_date, post_id, post_url, published_at, {', '.join(TRACKED_COLUMNS)}
        FROM {silver_table}
        WHERE post_id IS NOT NULL AND export_date IS NOT NULL
    """)
    .withColumn("_row_hash", hash_expr(TRACKED_COLUMNS))
    .createOrReplaceTempView("post_exports")
)

# COMMAND ----------

# DBTITLE 1,replace days
# Atomic: the days from_date .. to_date are replaced, the other days stay. A day holds the posts exported on it whose
# totals differ from their previous export; a post is never DELETED, a day without its export says nothing about it.
# A row equal to its previous build keeps _sent_at. The columns are in the order of post_daily.sql.
spark.sql(f"""
INSERT INTO {gold_table}
REPLACE WHERE _report_date BETWEEN DATE '{from_date}' AND DATE '{to_date}'
WITH history AS (
  SELECT
    *,
    lag(export_date) OVER (PARTITION BY post_id ORDER BY export_date)        AS previous_report_date,
    lag(impressions) OVER (PARTITION BY post_id ORDER BY export_date)        AS previous_impressions,
    lag(followers_gained) OVER (PARTITION BY post_id ORDER BY export_date)   AS previous_followers_gained,
    lag(social_engagements) OVER (PARTITION BY post_id ORDER BY export_date) AS previous_social_engagements,
    lag(link_engagements) OVER (PARTITION BY post_id ORDER BY export_date)   AS previous_link_engagements,
    lag(_row_hash) OVER (PARTITION BY post_id ORDER BY export_date)          AS previous_row_hash
  FROM post_exports
),
changes AS (
  SELECT
    *,
    CASE WHEN previous_row_hash IS NULL THEN 'NEW' ELSE 'AMENDED' END        AS _change_type
  FROM history
  WHERE export_date BETWEEN DATE '{from_date}' AND DATE '{to_date}'
    AND (previous_row_hash IS NULL OR previous_row_hash <> _row_hash)
)
SELECT
  n.export_date                                          AS _report_date,
  n.post_id,
  n.post_url,
  n.published_at,
  n.impressions,
  n.members_reached,
  n.followers_gained,
  n.social_engagements,
  n.link_engagements,
  n.previous_report_date,
  n.impressions - n.previous_impressions                 AS impressions_growth,
  n.followers_gained - n.previous_followers_gained       AS followers_gained_growth,
  n.social_engagements - n.previous_social_engagements   AS social_engagements_growth,
  n.link_engagements - n.previous_link_engagements       AS link_engagements_growth,
  n._row_hash,
  n._change_type,
  o._sent_at
FROM changes AS n
LEFT JOIN {gold_table} AS o
  ON o._report_date = n.export_date
 AND o.post_id = n.post_id
 AND o._row_hash = n._row_hash
 AND o._change_type = n._change_type
""")

# COMMAND ----------

# DBTITLE 1,result for _load_log
dbutils.notebook.exit(json.dumps({
    "sources": latest_loads(spark, catalog, ["silver_marketing.linkedin_post"]),
    "metrics": {"from_date": from_date, "to_date": to_date},
}))
