-- Start price group 5 (above $16.99 up to $19.99) -> step-up $24.99: day-180 results by cohort x arm.
-- Population: Regular contacts (not repeat stop-saves, not repeat restarts) whose first contact was the call center,
-- with at least 180 days since first contact (December 6 cutoff). Both cohorts (Three-Offer and Two-Offer).
-- Same stop and revenue rules as regular_cc_cnrc180_projected_scenarios.sql and regular_cc_cnrc_trend_projected.sql
-- (actual results only, no projection).
--   churn_rate_180 = contacts who stopped within 180 days of first contact / contacts
--   cnrc_180       = standardized revenue paid within 180 days of first contact / contacts
WITH params AS (
  SELECT DATE '2026-12-06' AS cutoff
),
cc AS (
  SELECT
    p.cohort,
    p.Treatment AS treatment,
    DATE(p.earliest_contact_date) AS d0,
    IF(p.churn_code = 1, DATE(p.perm_stop_date), NULL) AS stop_date,
    p.payment_history
  FROM `gannett-datascience.stop_save_refactor_staging.ss_test_P3_usages_features` p
  CROSS JOIN params
  WHERE p.cohort IN ('Three-Offer Cohort', 'Two-Offer Cohort')
    AND p.contact_channels IN ('Called', 'Contacted both ways - Called-In first')
    AND p.Repeat_StopSaves = 'not repeat stop-saves'
    AND p.Repeat_Restarts = 'not repeat restarts'
    AND p.churn_code IN (0, 1)
    AND ROUND(CAST(p.start_price AS FLOAT64), 2) > 16.99
    AND ROUND(CAST(p.start_price AS FLOAT64), 2) <= 19.99
    AND ROUND(CAST(p.step_up_price AS FLOAT64), 2) = 24.99
    AND DATE_ADD(DATE(p.earliest_contact_date), INTERVAL 180 DAY) <= cutoff
),
per_contact AS (
  SELECT
    cohort, treatment,
    COALESCE(stop_date BETWEEN d0 AND DATE_ADD(d0, INTERVAL 180 DAY), FALSE) AS stopped_180,
    (SELECT COALESCE(SUM(i.paid_amount_standardized), 0) FROM UNNEST(payment_history) i
      WHERE DATE(i.payment_date) <= DATE_ADD(d0, INTERVAL 180 DAY)) AS revenue_180
  FROM cc
)
SELECT
  cohort,
  treatment,
  COUNT(*) AS contacts,
  COUNTIF(stopped_180) AS stopped_by_day_180,
  ROUND(COUNTIF(stopped_180) / COUNT(*), 3) AS churn_rate_180,
  ROUND(SUM(revenue_180) / COUNT(*), 2) AS cnrc_180
FROM per_contact
GROUP BY cohort, treatment
ORDER BY cohort DESC, treatment;
