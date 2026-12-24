-- Price-path inventory for Regular contacts with at least 30 days since first contact (December 6 cutoff).
-- One row per cohort x start price x step-up price, with contacts by arm and by first contact channel.
-- Used to check which exact paths fall inside a start-price / step-up grouping before projecting CNRC.
-- No minimum count: every path is listed.
WITH params AS (
  SELECT DATE '2026-12-06' AS cutoff
)
SELECT
  p.cohort,
  p.start_price_group,
  ROUND(CAST(p.start_price AS FLOAT64), 2) AS start_price,
  ROUND(CAST(p.step_up_price AS FLOAT64), 2) AS step_up_price,
  COUNT(*) AS contacts,
  COUNTIF(p.Treatment = 'Control') AS control,
  COUNTIF(p.Treatment = 'Midpoint') AS midpoint,
  COUNTIF(p.Treatment NOT IN ('Control', 'Midpoint')) AS tiered,
  COUNTIF(p.contact_channels IN ('Called', 'Contacted both ways - Called-In first')) AS call_center_first,
  COUNTIF(DATE_ADD(DATE(p.earliest_contact_date), INTERVAL 180 DAY) <= cutoff) AS with_180_days
FROM `gannett-datascience.stop_save_refactor_staging.ss_test_P3_usages_features` p
CROSS JOIN params
WHERE DATE_ADD(DATE(p.earliest_contact_date), INTERVAL 30 DAY) <= cutoff
  AND p.churn_code IN (0, 1)
  AND p.Repeat_StopSaves = 'not repeat stop-saves'
  AND p.Repeat_Restarts = 'not repeat restarts'
GROUP BY cohort, start_price_group, start_price, step_up_price
ORDER BY cohort DESC, start_price, step_up_price;
