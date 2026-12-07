-- Count distinct pages from GA4 page-view events per anonymous ID and recorded
-- site code. Supply @start_date and @end_date as inclusive DATE parameters.
-- Missing d031_website_id values remain NULL, as in the GA platform query.
--
-- The page key uses page_path first and falls back to page_location. It ignores
-- query strings and fragments. Distinct ePaper paths for actions like scrolling
-- and zooming count separately.
--   page_path: URL path.
--   page_location: Full URL, with relative paths also observed for ePaper.

WITH page_events AS (
  SELECT
    COALESCE(
      NULLIF(LOWER(TRIM(d050_user_anonymous_id)), ''),
      NULLIF(LOWER(TRIM(d049_user_anonymous_id)), '')
    ) AS anonymous_id,
    d031_website_id AS site_code,
    NULLIF(TRIM(page_path), '') AS page_path,
    NULLIF(TRIM(page_location), '') AS page_location
  FROM `gannett-enterprise-data.google_analytics_cz.ga4_events_refined`
  WHERE event_date BETWEEN @start_date AND @end_date
    AND is_page_view = 1
),
page_keys AS (
  SELECT
    anonymous_id,
    site_code,
    CASE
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
  FROM page_events
  WHERE anonymous_id IS NOT NULL
    AND COALESCE(page_path, page_location) IS NOT NULL
)
SELECT
  anonymous_id, site_code,
  COUNT(DISTINCT page_key) AS unique_pageviews
FROM page_keys
GROUP BY anonymous_id, site_code;
