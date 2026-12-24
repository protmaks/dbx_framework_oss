-- Runtime parameter: catalog. This file is safe to run independently.
-- Descriptions of the view silver_marketing.linkedin_post, defined by MODEL_SQL in linkedin_post.py: dbx_framework/models.py
-- puts them into its CREATE VIEW (any runtime), the deploy DDL job applies a change with COMMENT ON (dbx_framework/ddl/columns.py).
-- Run by hand on a SQL warehouse or Databricks Runtime 16.1+ (COMMENT ON COLUMN of a view).
USE CATALOG {{catalog}};

COMMENT ON TABLE silver_marketing.linkedin_post IS 'Statistics of LinkedIn posts. Every metric is the total since the post was published, as on the day of the export. Grain: one row per post_id and export_date, from the last loaded file of that day.';

COMMENT ON COLUMN silver_marketing.linkedin_post.post_id IS 'Id of the post, from its URL; NULL when the file has no URL of a post';
COMMENT ON COLUMN silver_marketing.linkedin_post.export_date IS 'Day of the export, from the folder of the file';
COMMENT ON COLUMN silver_marketing.linkedin_post.post_url IS 'URL of the post';
COMMENT ON COLUMN silver_marketing.linkedin_post.published_at IS 'Time the post was published, as shown in the export. The export names no time zone: the value is read in the time zone of the session.';
COMMENT ON COLUMN silver_marketing.linkedin_post.impressions IS 'Times the post was shown';
COMMENT ON COLUMN silver_marketing.linkedin_post.members_reached IS 'Members who saw the post, each counted once';
COMMENT ON COLUMN silver_marketing.linkedin_post.profile_viewers IS 'Views of the profile of the author that came from the post';
COMMENT ON COLUMN silver_marketing.linkedin_post.followers_gained IS 'New followers of the author that came from the post';
COMMENT ON COLUMN silver_marketing.linkedin_post.social_engagements IS 'Social engagements with the post as counted by LinkedIn, such as reactions, comments and reposts';
COMMENT ON COLUMN silver_marketing.linkedin_post.reactions IS 'Reactions to the post';
COMMENT ON COLUMN silver_marketing.linkedin_post.comments IS 'Comments on the post';
COMMENT ON COLUMN silver_marketing.linkedin_post.reposts IS 'Reposts of the post';
COMMENT ON COLUMN silver_marketing.linkedin_post.saves IS 'Times the post was saved';
COMMENT ON COLUMN silver_marketing.linkedin_post.sends IS 'Times the post was sent in a message';
COMMENT ON COLUMN silver_marketing.linkedin_post.link_engagements IS 'Engagements with the links of the post';
COMMENT ON COLUMN silver_marketing.linkedin_post.premium_custom_button_engagements IS 'Engagements with the custom button of a Premium profile';
