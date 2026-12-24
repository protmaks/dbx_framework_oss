-- check: every row has a post, a day, a time of publishing and every metric
-- expect: no rows
-- criticality: error
-- The model turns what it cannot read into NULL: a file of something else, a renamed metric, a new format of a date.
-- premium_custom_button_engagements is not checked: only a Premium profile has the button.
SELECT
  *
FROM {{catalog}}.silver_marketing.linkedin_post
WHERE post_id IS NULL
   OR export_date IS NULL
   OR published_at IS NULL
   OR impressions IS NULL
   OR members_reached IS NULL
   OR profile_viewers IS NULL
   OR followers_gained IS NULL
   OR social_engagements IS NULL
   OR reactions IS NULL
   OR comments IS NULL
   OR reposts IS NULL
   OR saves IS NULL
   OR sends IS NULL
   OR link_engagements IS NULL
