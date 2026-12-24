-- Runtime parameter: catalog. This file is safe to run independently.
-- Run by hand on a SQL warehouse or Databricks Runtime 16.3+ (several columns in one ALTER).
-- The notebook post_daily.py fills the columns by position: keep the order of its SELECT.
USE CATALOG {{catalog}};

CREATE TABLE IF NOT EXISTS gold_marketing.post_daily (
  _report_date              DATE,
  post_id                   STRING,
  post_url                  STRING,
  published_at              TIMESTAMP,
  impressions               BIGINT,
  members_reached           BIGINT,
  followers_gained          BIGINT,
  social_engagements        BIGINT,
  link_engagements          BIGINT,
  previous_report_date      DATE,
  impressions_growth        BIGINT,
  followers_gained_growth   BIGINT,
  social_engagements_growth BIGINT,
  link_engagements_growth   BIGINT,
  _row_hash                 STRING,
  _change_type              STRING,
  _sent_at                  TIMESTAMP
) CLUSTER BY (_report_date);

COMMENT ON TABLE gold_marketing.post_daily IS 'Statistics of LinkedIn posts by day of the export, with the growth since the previous export of the post. Grain: per day one row per post whose totals differ from its previous export. Pending rows: _sent_at IS NULL.';

ALTER TABLE gold_marketing.post_daily ALTER COLUMN
  _report_date              COMMENT 'Day of the export',
  post_id                   COMMENT 'Id of the post; with _report_date the key of the row',
  post_url                  COMMENT 'URL of the post',
  published_at              COMMENT 'Time the post was published, as shown in the export',
  impressions               COMMENT 'Times the post was shown, total on the day of the export',
  members_reached           COMMENT 'Members who saw the post, each counted once, total on the day of the export',
  followers_gained          COMMENT 'New followers that came from the post, total on the day of the export',
  social_engagements        COMMENT 'Social engagements with the post as counted by LinkedIn, total on the day of the export',
  link_engagements          COMMENT 'Engagements with the links of the post, total on the day of the export',
  previous_report_date      COMMENT 'Day of the previous export of the post, NULL for the first one',
  impressions_growth        COMMENT 'impressions minus their total of the previous export, NULL for the first one',
  followers_gained_growth   COMMENT 'followers_gained minus their total of the previous export, NULL for the first one',
  social_engagements_growth COMMENT 'social_engagements minus their total of the previous export, NULL for the first one',
  link_engagements_growth   COMMENT 'link_engagements minus their total of the previous export, NULL for the first one',
  _row_hash                 COMMENT 'SHA-256 of the totals (TRACKED_COLUMNS of post_daily.py); the growth is not part of it, so a late file for an earlier day corrects the growth without sending the row again',
  _change_type              COMMENT 'NEW for the first export of the post, AMENDED when a total differs from the previous export',
  _sent_at                  COMMENT 'Time the row was sent to the recipient, NULL while pending';
