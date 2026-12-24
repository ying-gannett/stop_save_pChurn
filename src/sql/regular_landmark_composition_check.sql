-- Why the landmark save rate rises with H in the call center.
-- Part A (fixed_cohort): the same day-180-eligible Regular contacts tracked at H = 0..180.
--   Save rate here can only stay flat or fall as H grows.
-- Part B (by_contact_month): day-30 outcomes by month of first contact, to show how the
--   contact mix behind each landmark differs (older months dominate the longer landmarks).
-- Same population, stop and revenue rules as experiment_event_time_panel.sql (December 6 cutoff).
WITH params AS (
  SELECT DATE '2026-12-06' AS analysis_cutoff_date
),
regular AS (
  SELECT
    p.id_subscrip,
    p.cohort,
    p.Treatment AS treatment,
    CASE
      WHEN p.contact_channels IN ('Called', 'Contacted both ways - Called-In first') THEN 'Call center'
      ELSE 'Online'
    END AS first_contact_channel,
    DATE(p.earliest_contact_date) AS first_contact_date,
    IF(DATE(p.earliest_contact_date) < DATE(p.pricing_effective_date), 'Before step-up', 'On/after step-up') AS contact_period,
    IF(p.churn_code = 1, DATE(p.perm_stop_date), NULL) AS voluntary_stop_date,
    p.payment_history,
    analysis_cutoff_date
  FROM `gannett-datascience.stop_save_refactor_staging.ss_test_P3_usages_features` p
  CROSS JOIN params
  WHERE DATE(p.earliest_contact_date) <= analysis_cutoff_date
    AND p.churn_code IN (0, 1)
    AND p.Repeat_StopSaves = 'not repeat stop-saves'
    AND p.Repeat_Restarts = 'not repeat restarts'
),
outcomes AS (
  SELECT
    r.*,
    h AS landmark_days,
    DATE_ADD(first_contact_date, INTERVAL h DAY) AS outcome_end_date,
    voluntary_stop_date BETWEEN first_contact_date AND DATE_ADD(first_contact_date, INTERVAL h DAY) AS stopped,
    (
      SELECT CAST(COALESCE(SUM(i.paid_amount_standardized), 0) AS FLOAT64)
      FROM UNNEST(r.payment_history) i
      WHERE DATE(i.payment_date) <= DATE_ADD(r.first_contact_date, INTERVAL h DAY)
    ) AS standardized_revenue
  FROM regular r
  CROSS JOIN UNNEST([0, 30, 60, 90, 120, 150, 180]) AS h
)
SELECT
  'fixed_cohort' AS view,
  cohort, treatment, first_contact_channel,
  CAST(NULL AS STRING) AS first_contact_month,
  CAST(NULL AS STRING) AS contact_period,
  landmark_days,
  COUNT(*) AS contacts,
  COUNTIF(COALESCE(stopped, FALSE)) AS voluntary_stops,
  ROUND(1 - COUNTIF(COALESCE(stopped, FALSE)) / COUNT(*), 4) AS save_rate,
  ROUND(SUM(standardized_revenue) / COUNT(*), 2) AS cnrc
FROM outcomes
WHERE DATE_ADD(first_contact_date, INTERVAL 180 DAY) <= analysis_cutoff_date
GROUP BY cohort, treatment, first_contact_channel, landmark_days

UNION ALL

SELECT
  'by_contact_month' AS view,
  cohort, treatment, first_contact_channel,
  FORMAT_DATE('%Y-%m', first_contact_date) AS first_contact_month,
  contact_period,
  landmark_days,
  COUNT(*) AS contacts,
  COUNTIF(COALESCE(stopped, FALSE)) AS voluntary_stops,
  ROUND(1 - COUNTIF(COALESCE(stopped, FALSE)) / COUNT(*), 4) AS save_rate,
  ROUND(SUM(standardized_revenue) / COUNT(*), 2) AS cnrc
FROM outcomes
WHERE landmark_days = 30
  AND outcome_end_date <= analysis_cutoff_date
GROUP BY cohort, treatment, first_contact_channel, first_contact_month, contact_period, landmark_days

ORDER BY view DESC, cohort, treatment, first_contact_channel, first_contact_month, contact_period, landmark_days;
