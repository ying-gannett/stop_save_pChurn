-- CNRC trend for a fixed group of call-center callers: day 30, 60, 90, 180 and up to the cutoff, by scenario x arm
-- (and pChurn tier).
-- Population: Three-Offer Regular contacts whose first contact was the call center, at least 30 days since first
-- contact (December 6 cutoff), on one of the price-path scenarios below. The same contacts appear at every horizon,
-- so the change from one horizon to the next is a real trend, not a change of population.
--
-- Scenarios (price-path filters; same definitions as regular_cc_cnrc180_projected_scenarios.sql):
--   group5_to_2499            : start price group '5. <=19.99' (16.99 < start <= 19.99), step-up $24.99
--   b_start10_1699_to_max1999 : $10.00 <= start <= $16.99, step-up up to $19.99
--
-- Horizons
--   H = 30, 60, 90, 180: CNRC through day H.
--     A contact with at least H days of follow-up contributes its actual revenue through day H.
--     A contact with fewer (F days, F < H) keeps its actual revenue through day F. If it stopped by day F it adds
--     nothing more; if still retained it adds the bills still due by day H:
--         remaining monthly bills (from day F, or from the price-effective date if later, to day H; 30.44 days per bill)
--       x monthly amount (latest standardized payment; the assigned offer price if none yet)
--       x (1 + S(H) / S(F)) / 2,
--     with S(d) the share still retained at day d among mature contacts (at least 180 days of follow-up), call center,
--     Three-Offer, all price paths, same arm and tier (arm-level curve where a tier has fewer than 30 mature contacts).
--     Day 30 is fully actual, since every contact has at least 30 days.
--   H = 'to_cutoff': a longer landmark, the longest follow-up any contact has (first test contacts to December 6; the
--     day count is in horizon_days). Same rule as above: actual where the contact has that much follow-up, projected
--     otherwise. Past day 180 the retention curve is extended with each arm's average daily stop rate after day 180,
--     from contacts followed past day 180: S(d) = S(180) x (1 - daily stop rate)^(d - 180).
--
-- view = 'trend'    : the slide numbers.
-- view = 'backtest' : mature contacts in the scenario (at least 180 days), projected from day 30 to each horizon as if
--                     only 30 days were observed, next to their actual CNRC at that horizon.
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
    DATE_DIFF(cutoff, DATE(p.earliest_contact_date), DAY) AS days_followed,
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
hmax AS (
  SELECT MAX(days_followed) AS hmax FROM cc
),
-- Daily stop rate after day 180, by arm: stops on days 181+ / days at risk on days 181+
late AS (
  SELECT c.treatment,
         COUNTIF(c.stop_date BETWEEN DATE_ADD(c.d0, INTERVAL 181 DAY) AND c.cutoff) AS stops,
         SUM(DATE_DIFF(LEAST(COALESCE(c.stop_date, c.cutoff), c.cutoff), DATE_ADD(c.d0, INTERVAL 180 DAY), DAY)) AS days_at_risk
  FROM cc c
  WHERE c.days_followed > 180
    AND (c.stop_date IS NULL OR c.stop_date > DATE_ADD(c.d0, INTERVAL 180 DAY))
  GROUP BY c.treatment
),
curve_180 AS (
  SELECT a.treatment, tiers.src_risk_tier, a.d, IF(COALESCE(t.n, 0) >= 30, t.s, a.s) AS s
  FROM curve_arm a
  CROSS JOIN (SELECT DISTINCT src_risk_tier FROM cc) tiers
  LEFT JOIN curve_tier t
    ON t.treatment = a.treatment AND t.src_risk_tier = tiers.src_risk_tier AND t.d = a.d
),
curve AS (
  SELECT treatment, src_risk_tier, d, s FROM curve_180
  UNION ALL
  SELECT c.treatment, c.src_risk_tier, d, c.s * POW(1 - SAFE_DIVIDE(l.stops, l.days_at_risk), d - 180) AS s
  FROM curve_180 c
  JOIN late l USING (treatment)
  CROSS JOIN hmax
  CROSS JOIN UNNEST(GENERATE_ARRAY(181, hmax.hmax)) AS d
  WHERE c.d = 180
),
scenarios AS (
  SELECT 'group5_to_2499' AS scenario, 16.99 AS start_gt, 19.99 AS start_le, 24.99 AS step_up_ge, 24.99 AS step_up_le
  UNION ALL SELECT 'b_start10_1699_to_max1999', 9.999, 16.99, 0.0, 19.99
),
scoped AS (
  SELECT s.scenario, c.*
  FROM cc c
  JOIN scenarios s
    ON c.start_price > s.start_gt AND c.start_price <= s.start_le
   AND c.step_up_price >= s.step_up_ge AND c.step_up_price <= s.step_up_le
),
-- One row per contact x horizon. h = horizon in days (NULL for to_cutoff); f = days observed for that row.
cases AS (
  SELECT 'trend' AS view, CAST(h AS STRING) AS horizon, h, LEAST(h, c.days_followed) AS f, c.*
  FROM scoped c CROSS JOIN UNNEST([30, 60, 90, 180]) AS h
  UNION ALL
  SELECT 'trend', 'to_cutoff', hmax.hmax, LEAST(hmax.hmax, c.days_followed), c.*
  FROM scoped c CROSS JOIN hmax
  UNION ALL
  SELECT 'backtest', CAST(h AS STRING), h, 30, c.*
  FROM scoped c CROSS JOIN UNNEST([30, 60, 90, 180]) AS h
  WHERE c.days_followed >= 180
),
projected AS (
  SELECT
    k.scenario, k.view, k.horizon, k.h, k.treatment, k.src_risk_tier, k.f,
    (SELECT COALESCE(SUM(i.paid_amount_standardized), 0) FROM UNNEST(k.payment_history) i
      WHERE DATE(i.payment_date) <= DATE_ADD(k.d0, INTERVAL k.f DAY)) AS observed_revenue,
    (SELECT COALESCE(SUM(i.paid_amount_standardized), 0) FROM UNNEST(k.payment_history) i
      WHERE DATE(i.payment_date) <= DATE_ADD(k.d0, INTERVAL k.h DAY)) AS revenue_h_if_known,
    COALESCE(k.stop_date BETWEEN k.d0 AND DATE_ADD(k.d0, INTERVAL k.f DAY), FALSE) AS stopped_by_f,
    COALESCE((SELECT i.paid_amount_standardized FROM UNNEST(k.payment_history) i
               WHERE DATE(i.payment_date) <= DATE_ADD(k.d0, INTERVAL k.f DAY)
               ORDER BY i.payment_date DESC LIMIT 1), k.offer_price) AS monthly_amount,
    (GREATEST(DATE_DIFF(DATE_ADD(k.d0, INTERVAL k.h DAY),
                          GREATEST(DATE_ADD(k.d0, INTERVAL k.f DAY), DATE_SUB(k.effective_date, INTERVAL 1 DAY)), DAY), 0) / 30.44)
      AS remaining_bills,
    (1 + sh.s / NULLIF(sf.s, 0)) / 2 AS avg_survival
  FROM cases k
  LEFT JOIN curve sf ON sf.treatment = k.treatment AND sf.src_risk_tier = k.src_risk_tier AND sf.d = k.f
  LEFT JOIN curve sh ON sh.treatment = k.treatment AND sh.src_risk_tier = k.src_risk_tier AND sh.d = k.h
),
per_contact AS (
  SELECT *,
    observed_revenue
      + IF(stopped_by_f OR f >= h, 0, remaining_bills * monthly_amount * COALESCE(avg_survival, 1)) AS cnrc_revenue
  FROM projected
)
SELECT
  scenario,
  view,
  horizon,
  COALESCE(src_risk_tier, 'All tiers') AS src_risk_tier,
  treatment,
  COUNT(*) AS contacts,
  MAX(h) AS horizon_days,
  COUNTIF(f >= h) AS contacts_fully_observed,
  ROUND(AVG(f), 1) AS avg_observed_days,
  ROUND(SUM(cnrc_revenue) / COUNT(*), 2) AS cnrc,
  ROUND(1 - SUM(observed_revenue) / NULLIF(SUM(cnrc_revenue), 0), 3) AS share_of_revenue_projected,
  IF(view = 'backtest', ROUND(SUM(revenue_h_if_known) / COUNT(*), 2), NULL) AS cnrc_actual
FROM per_contact
GROUP BY GROUPING SETS ((scenario, view, horizon, src_risk_tier, treatment), (scenario, view, horizon, treatment))
ORDER BY scenario, view DESC, src_risk_tier, treatment, horizon;
