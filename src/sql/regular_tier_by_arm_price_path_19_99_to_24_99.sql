-- Three-Offer Regular contacts on the $19.99 -> $24.99 price path: CNRC, save rate and contacts by pChurn tier and arm.
-- Same population, stop and revenue rules as experiment_event_time_panel.sql (December 6 cutoff).
-- Three views:
--   day180_landmark        : contacts with >= 180 days since first contact; outcomes through day 180
--   followup30_window180   : contacts with >= 30 days since first contact; outcomes through day 180 or the cutoff, whichever is earlier
--   day30_landmark         : contacts with >= 30 days since first contact; outcomes through day 30
WITH params AS (
  SELECT DATE '2026-12-06' AS analysis_cutoff_date
),
regular AS (
  SELECT
    p.id_subscrip,
    p.Treatment AS treatment,
    COALESCE(p.src_risk_tier, '-') AS src_risk_tier,
    DATE(p.earliest_contact_date) AS first_contact_date,
    IF(p.churn_code = 1, DATE(p.perm_stop_date), NULL) AS voluntary_stop_date,
    p.payment_history,
    analysis_cutoff_date
  FROM `gannett-datascience.stop_save_refactor_staging.ss_test_P3_usages_features` p
  CROSS JOIN params
  WHERE p.cohort = 'Three-Offer Cohort'
    AND ROUND(CAST(p.start_price AS FLOAT64), 2) = 19.99
    AND ROUND(CAST(p.step_up_price AS FLOAT64), 2) = 24.99
    AND DATE(p.earliest_contact_date) <= analysis_cutoff_date
    AND p.churn_code IN (0, 1)
    AND p.Repeat_StopSaves = 'not repeat stop-saves'
    AND p.Repeat_Restarts = 'not repeat restarts'
),
views AS (
  SELECT r.*, v.view, v.min_followup_days,
    LEAST(DATE_ADD(r.first_contact_date, INTERVAL v.window_days DAY), r.analysis_cutoff_date) AS outcome_end_date
  FROM regular r
  CROSS JOIN UNNEST([
    STRUCT('day180_landmark' AS view, 180 AS min_followup_days, 180 AS window_days),
    STRUCT('followup30_window180' AS view, 30 AS min_followup_days, 180 AS window_days),
    STRUCT('day30_landmark' AS view, 30 AS min_followup_days, 30 AS window_days)
  ]) v
  WHERE DATE_ADD(r.first_contact_date, INTERVAL v.min_followup_days DAY) <= r.analysis_cutoff_date
),
outcomes AS (
  SELECT
    view, treatment, src_risk_tier,
    COALESCE(voluntary_stop_date BETWEEN first_contact_date AND outcome_end_date, FALSE) AS stopped,
    DATE_DIFF(outcome_end_date, first_contact_date, DAY) AS followup_days,
    (
      SELECT CAST(COALESCE(SUM(i.paid_amount_standardized), 0) AS FLOAT64)
      FROM UNNEST(payment_history) i
      WHERE DATE(i.payment_date) <= outcome_end_date
    ) AS standardized_revenue
  FROM views
)
SELECT
  view,
  COALESCE(src_risk_tier, 'All tiers') AS src_risk_tier,
  treatment,
  COUNT(*) AS contacts,
  COUNTIF(stopped) AS voluntary_stops,
  COUNT(*) - COUNTIF(stopped) AS retained,
  ROUND(SUM(standardized_revenue), 2) AS standardized_revenue,
  ROUND(1 - COUNTIF(stopped) / COUNT(*), 4) AS save_rate,
  ROUND(SUM(standardized_revenue) / COUNT(*), 2) AS cnrc,
  ROUND(AVG(followup_days), 1) AS avg_followup_days
FROM outcomes
GROUP BY GROUPING SETS ((view, src_risk_tier, treatment), (view, treatment))
ORDER BY view, src_risk_tier, treatment;
