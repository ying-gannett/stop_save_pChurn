-- Summarize GA4 page views, screen views, and video play clicks per anonymous ID
-- and recorded site code. Supply @start_date and @end_date as inclusive DATE
-- parameters. For pre-inference features, end the window before inference.
-- Missing d031_website_id values remain NULL, as in the GA platform query.
--
-- The page key uses page_path first and falls back to page_location. It ignores
-- query strings and fragments. Distinct ePaper paths for actions like scrolling
-- and zooming count separately.
--   page_path: URL path.
--   page_location: Full URL, with relative paths also observed for ePaper.
-- Blank and '0' Presto content IDs are excluded from distinct content counts.
-- Page-view mix counts event rows. A share is NULL if its denominator is zero.

WITH events AS (
  SELECT
    COALESCE(
      NULLIF(LOWER(TRIM(d050_user_anonymous_id)), ''),
      NULLIF(LOWER(TRIM(d049_user_anonymous_id)), '')
    ) AS anonymous_id,
    d031_website_id AS site_code,
    is_page_view,
    is_screen_view,
    is_video_play_click,
    NULLIF(NULLIF(TRIM(d089_content_id), ''), '0') AS content_id,
    NULLIF(LOWER(TRIM(d134_content_type)), '') AS content_type,
    NULLIF(TRIM(page_path), '') AS page_path,
    NULLIF(TRIM(page_location), '') AS page_location
  FROM `gannett-enterprise-data.google_analytics_cz.ga4_events_refined`
  WHERE event_date BETWEEN @start_date AND @end_date
    AND (is_page_view = 1 OR is_screen_view = 1 OR is_video_play_click = 1)
),
keyed_events AS (
  SELECT
    anonymous_id,
    site_code,
    is_page_view,
    is_screen_view,
    is_video_play_click,
    content_id,
    content_type,
    CASE
      WHEN is_page_view IS DISTINCT FROM 1 THEN NULL
      WHEN page_path IS NOT NULL THEN
        REGEXP_REPLACE(page_path, r'[?#].*$', '')
      WHEN NET.HOST(page_location) IS NOT NULL THEN
        COALESCE(
          NULLIF(
            REGEXP_EXTRACT(page_location, r'(?i)^https?://[^/?#]+([^?#]*)'),
            ''
          ),
          '/'
        )
      ELSE -- Relative locations, such as ePaper paths beginning with /HTML5/.
        REGEXP_REPLACE(page_location, r'[?#].*$', '')
    END AS page_key
  FROM events
  WHERE anonymous_id IS NOT NULL
)
select 
  *,
  SAFE_DIVIDE(unique_pageview_content_items, unique_pageviews) AS content_share_of_pageviews,
  SAFE_DIVIDE(unique_pageview_story_items, unique_pageview_content_items) AS story_share_of_classified_pageview_content_items,
  SAFE_DIVIDE(unique_pageview_gallery_items, unique_pageview_content_items) AS gallery_share_of_classified_pageview_content_items,
  SAFE_DIVIDE(unique_pageview_unclassified_items, unique_pageview_content_items) AS unclassified_share_of_pageview_content_items,
  COUNT(DISTINCT IF(is_screen_view = 1, content_id, NULL)) AS unique_screenview_content_items,
  COUNT(DISTINCT IF(is_video_play_click = 1, content_id, NULL)) AS unique_video_play_content_items
from (
  SELECT
    anonymous_id,
    site_code,
    COUNT(DISTINCT page_key) AS unique_pageviews,
    COUNT(DISTINCT IF(is_page_view = 1, content_id, NULL)) AS unique_pageview_content_items,
    COUNT(DISTINCT IF(is_page_view = 1 AND content_type = 'story', content_id, NULL)) AS unique_pageview_story_items,
    COUNT(DISTINCT IF(is_page_view = 1 AND content_type = 'gallery', content_id, NULL)) AS unique_pageview_gallery_items,
    COUNT(DISTINCT IF(is_page_view = 1 AND content_type IS NULL, content_id, NULL)) AS unique_pageview_unclassified_items,
  FROM keyed_events
  GROUP BY anonymous_id, site_code
);
