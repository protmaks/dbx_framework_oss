-- Silver of the pipeline linkedin__post_analytics__sdp: the materialized view silver_marketing.linkedin_post_sdp.
-- The query is the one of MODEL_SQL in catalog/03_silver/silver_marketing/linkedin_post/linkedin_post.py, only the Bronze
-- table differs: change both together. So the pipeline and the job give the same rows for the same files.
-- The expectations only count: a row that breaks one stays visible, as in the view of the job.
CREATE OR REFRESH MATERIALIZED VIEW ${linkedin.catalog}.silver_marketing.linkedin_post_sdp (
  CONSTRAINT post_is_known EXPECT (post_id IS NOT NULL),
  CONSTRAINT export_date_is_known EXPECT (export_date IS NOT NULL),
  CONSTRAINT published_at_is_known EXPECT (published_at IS NOT NULL),
  CONSTRAINT impressions_are_known EXPECT (impressions IS NOT NULL)
)
COMMENT 'Statistics of LinkedIn posts, built by the pipeline linkedin__post_analytics__sdp. Every metric is the total since the post was published, as on the day of the export. Grain: one row per post_id and export_date, from the last loaded file of that day.'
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
  FROM ${linkedin.catalog}.bronze_linkedin.post_analytics_sdp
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
