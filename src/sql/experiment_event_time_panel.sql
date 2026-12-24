-- Latest contact snapshot and Regular User landmarks from the prepared staging facts.
WITH contacts AS (
  SELECT
    p.id_subscrip,
    p.cohort,
    p.Treatment AS treatment,
    DATE(p.earliest_contact_date) AS first_contact_date,
    p.pricing_effective_date,
    p.start_price_group,
    CAST(p.start_price AS FLOAT64) AS start_price,
    CAST(p.step_up_price AS FLOAT64) AS step_up_price,
    CAST(p.stop_save_price AS FLOAT64) AS stop_save_price,
    p.src_risk_tier,
    p.market,
    p.frequency,
    p.breadth,
    p.tenure,
    p.session_per_day_in_90d,
    CASE
      WHEN p.contact_channels IN ('Called', 'Contacted both ways - Called-In first')
        THEN 'Call center'
      ELSE 'Online'
    END AS first_contact_channel,
    IF(
      p.Repeat_StopSaves = 'not repeat stop-saves' AND p.Repeat_Restarts = 'not repeat restarts',
      'Regular User', 'Gamer'
    ) AS user_group,
    p.Repeat_StopSaves AS repeat_stop_save_label,
    p.Repeat_Restarts AS repeat_restart_label,
    IF(p.churn_code = 1, p.perm_stop_date, NULL) AS voluntary_stop_date,
    p.second_contact_date,
    p.repeat_restart_date,
    p.first_lower_payment_date,
    p.payment_history,
    r.restart_invoice_history
  FROM `{{usage_analysis_table}}` p
  LEFT JOIN `{{p3_revenue_table}}` r ON p.id_subscrip = r.origin_id_subscrip
  WHERE DATE(p.earliest_contact_date) <= @analysis_cutoff_date
    AND p.churn_code IN (0, 1)
),
windows AS (
  SELECT
    c.*,
    landmark_days,
    COALESCE(
      DATE_ADD(first_contact_date, INTERVAL landmark_days DAY), @analysis_cutoff_date
    ) AS outcome_end_date
  FROM contacts c
  CROSS JOIN UNNEST([CAST(NULL AS INT64), 30, 60, 90, 120, 150, 180]) AS landmark_days
  WHERE landmark_days IS NULL OR user_group = 'Regular User'
)
SELECT
  id_subscrip, cohort, treatment, user_group, landmark_days, outcome_end_date,
  first_contact_date, start_price_group, start_price, step_up_price, stop_save_price,
  src_risk_tier, market, first_contact_channel,
  frequency, breadth, tenure, session_per_day_in_90d,
  DATE_DIFF(first_contact_date, pricing_effective_date, DAY) AS contact_days_from_step_up,
  CASE WHEN voluntary_stop_date BETWEEN first_contact_date AND outcome_end_date
    THEN DATE_DIFF(voluntary_stop_date, first_contact_date, DAY)
  END AS voluntary_stop_day,
  (
    SELECT CAST(COALESCE(SUM(i.paid_amount_standardized), 0) AS FLOAT64)
    FROM UNNEST(payment_history) i
    WHERE DATE(i.payment_date) <= outcome_end_date
  ) AS standardized_revenue,
  repeat_stop_save_label, repeat_restart_label,
  COALESCE(second_contact_date BETWEEN first_contact_date AND outcome_end_date, FALSE)
    AS repeated_contact,
  COALESCE(repeat_restart_date BETWEEN first_contact_date AND outcome_end_date, FALSE)
    AS repeat_restarted,
  COALESCE(first_lower_payment_date BETWEEN first_contact_date AND outcome_end_date, FALSE)
    AS paid_below_offer,
  CASE WHEN repeat_restart_date <= outcome_end_date THEN COALESCE((
    SELECT i.service_period_type
    FROM UNNEST(restart_invoice_history) i WITH OFFSET AS service_order
    WHERE i.observed_date <= outcome_end_date
    ORDER BY service_order
    LIMIT 1
  ), 'No Payment') END AS restart_contract,
  EXISTS (
    SELECT 1 FROM UNNEST(restart_invoice_history) i
    WHERE repeat_restart_date <= outcome_end_date
      AND i.observed_date <= outcome_end_date AND i.had_restart_stop_save
  ) AS restart_stop_save
FROM windows
WHERE outcome_end_date <= @analysis_cutoff_date
