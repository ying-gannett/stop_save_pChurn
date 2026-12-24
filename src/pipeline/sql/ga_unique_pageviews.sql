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
-- Content coverage counts distinct page paths. Content mix counts distinct IDs.
-- A populated type on any page view of an ID takes precedence over a missing
-- type in that anonymous ID and site group. Shares are NULL for zero denominators.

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
  WHERE event_date BETWEEN '2025-12-29' AND '2026-11-01'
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
),
feature_counts AS (
  SELECT
    anonymous_id,
    site_code,
    COUNT(DISTINCT page_key) AS unique_pageviews,
    COUNT(DISTINCT IF(content_id IS NOT NULL, page_key, NULL)) AS unique_pageviews_with_content,
    COUNT(DISTINCT IF(is_page_view = 1, content_id, NULL)) AS pageview_total_unique_content_items,
    COUNT(DISTINCT IF(is_page_view = 1 AND content_type IS NOT NULL, content_id, NULL)) AS pageview_unique_classified_items,
    COUNT(DISTINCT IF(is_page_view = 1 AND content_type = 'story', content_id, NULL)) AS pageview_unique_story_items,
    COUNT(DISTINCT IF(is_page_view = 1 AND content_type = 'gallery', content_id, NULL)) AS pageview_unique_gallery_items,
    COUNT(DISTINCT IF(is_screen_view = 1, content_id, NULL)) AS screenview_total_unique_content_items,
    COUNT(DISTINCT IF(is_video_play_click = 1, content_id, NULL)) AS video_play_total_unique_content_items
  FROM keyed_events
  GROUP BY anonymous_id, site_code
)
SELECT
  anonymous_id,
  site_code,
  unique_pageviews,
  unique_pageviews_with_content, 
  SAFE_DIVIDE(unique_pageviews_with_content, unique_pageviews) AS content_share_of_pageviews,   -- Share of page views with a content ID, NULL if no page views.
  pageview_total_unique_content_items,
  pageview_unique_classified_items,
  pageview_total_unique_content_items - pageview_unique_classified_items AS pageview_unique_unclassified_items,
  SAFE_DIVIDE(
    pageview_total_unique_content_items - pageview_unique_classified_items,
    pageview_total_unique_content_items
  ) AS pageview_unclassified_share_of_content_items,  -- Share of page view content items without a content type, NULL if no page view content items.
  pageview_unique_story_items,
  SAFE_DIVIDE(pageview_unique_story_items, pageview_unique_classified_items) AS pageview_story_share_of_classified_content_items,
  pageview_unique_gallery_items,
  SAFE_DIVIDE(pageview_unique_gallery_items, pageview_unique_classified_items) AS pageview_gallery_share_of_classified_content_items,  
  screenview_total_unique_content_items,
  video_play_total_unique_content_items
FROM feature_counts;

