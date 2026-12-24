-- Projected 180-day CNRC (retention-curve projection), by scenario x pChurn tier x arm.
-- Population: Three-Offer Regular contacts whose first contact was the call center, at least 30 days since first
-- contact (December 6 cutoff). Same population, stop and revenue rules as experiment_event_time_panel.sql.
--
-- Scenarios (price-path filters; add rows to the scenarios CTE for new ones):
--   all_paths      : every price path
--   group5_to_2499 : start price group '5. <=19.99' (16.99 < start <= 19.99), step-up $24.99
--   a_start10_1499_to_max1699 : $10.00 <= start <= $14.99, step-up up to $16.99 (includes step-ups to $14.99)
--   b_start10_1699_to_max1999 : $10.00 <= start <= $16.99, step-up up to $19.99 (includes all of A)
--
-- Method
--   Each contact has F = min(180, days since first contact) days of observed outcomes.
--   Revenue observed through day F is kept as is.
--   A contact that stopped by day F adds nothing more.
--   A contact still retained at day F adds the bills still due by day 180:
--       remaining monthly bills (from day F, or from the price-effective date if later, to day 180; 30.44 days per bill)
--     x monthly amount (latest standardized payment; the assigned offer price if none yet)
--     x average chance of staying retained over that period, (1 + S(180) / S(F)) / 2,
--       where S(d) is the share still retained at day d among mature contacts (at least 180 days of follow-up)
--       in the same arm and pChurn tier, call center, Three-Offer, all price paths.
--       Tiers with fewer than 30 mature contacts in an arm use the arm-level curve.
--   Projected CNRC = (observed + projected revenue) / contacts.
--
-- view = 'projection': the slide numbers.
-- view = 'backtest_60' / 'backtest_90': the same method applied to mature contacts in the scenario as if only 60 or
--   90 days were observed, next to their actual day-180 CNRC.
WITH params AS (
  SELECT DATE '2026-12-06' AS cutoff
),
cc AS (
  SELECT
    p.id_subscrip,
    p.Treatment AS treatment,
    COALESCE(p.src_risk_tier, '-') AS src_risk_tier,
    ROUND(CAST(p.start_price AS FLOAT64), 2) AS start_price,
    ROUND(CAST(p.step_up_price AS FLOAT64), 2) AS step_up_price,
    DATE(p.earliest_contact_date) AS d0,
    DATE(p.pricing_effective_date) AS effective_date,
    CAST(p.stop_save_price AS FLOAT64) AS offer_price,
    IF(p.churn_code = 1, DATE(p.perm_stop_date), NULL) AS stop_date,
    p.payment_history,
    cutoff
  FROM `gannett-datascience.stop_save_refactor_staging.ss_test_P3_usages_features` p
  CROSS JOIN params
  WHERE p.cohort = 'Three-Offer Cohort'
    AND p.contact_channels IN ('Called', 'Contacted both ways - Called-In first')
    AND p.Repeat_StopSaves = 'not repeat stop-saves'
    AND p.Repeat_Restarts = 'not repeat restarts'
    AND p.churn_code IN (0, 1)
    AND DATE_ADD(DATE(p.earliest_contact_date), INTERVAL 30 DAY) <= cutoff
),
-- Retention curve S(d) from mature call-center contacts (all paths), by arm x tier and by arm
mature AS (
  SELECT c.treatment, c.src_risk_tier, d,
         COALESCE(c.stop_date BETWEEN c.d0 AND DATE_ADD(c.d0, INTERVAL d DAY), FALSE) AS stopped
  FROM cc c
  CROSS JOIN UNNEST(GENERATE_ARRAY(30, 180)) AS d
  WHERE DATE_ADD(c.d0, INTERVAL 180 DAY) <= c.cutoff
),
curve_tier AS (
  SELECT treatment, src_risk_tier, d, COUNT(*) AS n, 1 - COUNTIF(stopped) / COUNT(*) AS s
  FROM mature GROUP BY treatment, src_risk_tier, d
),
curve_arm AS (
  SELECT treatment, d, 1 - COUNTIF(stopped) / COUNT(*) AS s
  FROM mature GROUP BY treatment, d
),
curve AS (
  SELECT a.treatment, tiers.src_risk_tier, a.d, IF(COALESCE(t.n, 0) >= 30, t.s, a.s) AS s
  FROM curve_arm a
  CROSS JOIN (SELECT DISTINCT src_risk_tier FROM cc) tiers
  LEFT JOIN curve_tier t
    ON t.treatment = a.treatment AND t.src_risk_tier = tiers.src_risk_tier AND t.d = a.d
),
scenarios AS (
  SELECT 'all_paths' AS scenario, 0.0 AS start_gt, 1000.0 AS start_le, 0.0 AS step_up_ge, 1000.0 AS step_up_le
  UNION ALL SELECT 'group5_to_2499', 16.99, 19.99, 24.99, 24.99
  UNION ALL SELECT 'a_start10_1499_to_max1699', 9.999, 14.99, 0.0, 16.99
  UNION ALL SELECT 'b_start10_1699_to_max1999', 9.999, 16.99, 0.0, 19.99
),
scoped AS (
  SELECT s.scenario, c.*
  FROM cc c
  JOIN scenarios s
    ON s.scenario = 'all_paths'
    OR (c.start_price > s.start_gt AND c.start_price <= s.start_le
        AND c.step_up_price >= s.step_up_ge AND c.step_up_price <= s.step_up_le)
),
-- Contacts to project: real follow-up for the projection; 60 and 90 days for the backtest
cases AS (
  SELECT 'projection' AS view, c.*, LEAST(180, DATE_DIFF(c.cutoff, c.d0, DAY)) AS f
  FROM scoped c
  UNION ALL
  SELECT CONCAT('backtest_', CAST(b AS STRING)) AS view, c.*, b AS f
  FROM scoped c CROSS JOIN UNNEST([60, 90]) AS b
  WHERE DATE_ADD(c.d0, INTERVAL 180 DAY) <= c.cutoff
),
projected AS (
  SELECT
    k.scenario, k.view, k.treatment, k.src_risk_tier, k.f,
    (SELECT COALESCE(SUM(i.paid_amount_standardized), 0) FROM UNNEST(k.payment_history) i
      WHERE DATE(i.payment_date) <= DATE_ADD(k.d0, INTERVAL k.f DAY)) AS observed_revenue,
    (SELECT COALESCE(SUM(i.paid_amount_standardized), 0) FROM UNNEST(k.payment_history) i
      WHERE DATE(i.payment_date) <= DATE_ADD(k.d0, INTERVAL 180 DAY)) AS revenue_180_if_known,
    COALESCE(k.stop_date BETWEEN k.d0 AND DATE_ADD(k.d0, INTERVAL k.f DAY), FALSE) AS stopped_by_f,
    COALESCE((SELECT i.paid_amount_standardized FROM UNNEST(k.payment_history) i
               WHERE DATE(i.payment_date) <= DATE_ADD(k.d0, INTERVAL k.f DAY)
               ORDER BY i.payment_date DESC LIMIT 1), k.offer_price) AS monthly_amount,
    GREATEST(DATE_DIFF(DATE_ADD(k.d0, INTERVAL 180 DAY),
                       GREATEST(DATE_ADD(k.d0, INTERVAL k.f DAY), DATE_SUB(k.effective_date, INTERVAL 1 DAY)), DAY), 0) / 30.44
      AS remaining_bills,
    (1 + s180.s / NULLIF(sf.s, 0)) / 2 AS avg_survival
  FROM cases k
  LEFT JOIN curve sf ON sf.treatment = k.treatment AND sf.src_risk_tier = k.src_risk_tier AND sf.d = k.f
  LEFT JOIN curve s180 ON s180.treatment = k.treatment AND s180.src_risk_tier = k.src_risk_tier AND s180.d = 180
),
per_contact AS (
  SELECT *,
    observed_revenue
      + IF(stopped_by_f OR f >= 180, 0, remaining_bills * monthly_amount * COALESCE(avg_survival, 1)) AS projected_revenue_180
  FROM projected
)
SELECT
  scenario,
  view,
  COALESCE(src_risk_tier, 'All tiers') AS src_risk_tier,
  treatment,
  COUNT(*) AS contacts,
  COUNTIF(f >= 180) AS contacts_with_180_days,
  ROUND(AVG(f), 1) AS avg_observed_days,
  ROUND(SUM(observed_revenue) / COUNT(*), 2) AS cnrc_observed_to_date,
  ROUND(SUM(projected_revenue_180) / COUNT(*), 2) AS cnrc_180_projected,
  ROUND(1 - SUM(observed_revenue) / NULLIF(SUM(projected_revenue_180), 0), 3) AS share_of_revenue_projected,
  IF(STARTS_WITH(view, 'backtest'), ROUND(SUM(revenue_180_if_known) / COUNT(*), 2), NULL) AS cnrc_180_actual
FROM per_contact
GROUP BY GROUPING SETS ((scenario, view, src_risk_tier, treatment), (scenario, view, treatment))
ORDER BY scenario, view DESC, src_risk_tier, treatment;
