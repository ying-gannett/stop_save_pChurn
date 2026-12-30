-- Analysis extract: one row per assigned subscription in the experiment (contacted or not).
--
-- Source: P2 unfiltered results, with P3 usage features attached where available.
-- Rows are not filtered here; notebooks choose populations through src/analysis/populations.py:
--   * in_p2_filtered      : passes the P2 filters (no conflict tag, did not pay the target price); the readout
--                           population. P3 usage features exist only for these rows.
--   * qualifying contact  : first_contact_date IS NOT NULL AND churn_code IN (0, 1)
--   * user_group          : 'Regular User' (no repeat stop-save, no repeat restart) or 'Gamer'
--   * first_contact_channel : 'Call center' (called, or called first when both ways), 'Online', 'No contact'
-- Event dates are kept as recorded. Apply the analysis cutoff in the notebook (dates after
-- analysis_cutoff_date are not yet observed); the column carries the cutoff the extract was pulled for.
SELECT
  @analysis_cutoff_date AS analysis_cutoff_date,
  p.id_subscrip,
  p.billing_account,
  p.website_id,
  p.inference_date,
  p.email_date,
  p.pricing_effective_date,
  p.cohort,
  p.Treatment AS treatment,
  COALESCE(p.src_risk_tier, '-') AS src_risk_tier,
  p.pricegroup,
  p.start_price_group,
  ROUND(CAST(p.start_price AS FLOAT64), 2) AS start_price,
  ROUND(CAST(p.step_up_price AS FLOAT64), 2) AS step_up_price,
  ROUND(CAST(p.stop_save_price AS FLOAT64), 2) AS stop_save_price,

  -- Contact
  p.contact_channels,
  p.contact_groups,
  p.contact_timing,
  DATE(p.earliest_contact_date) AS first_contact_date,
  DATE(p.first_call_date) AS first_call_date,
  DATE(p.first_online_date) AS first_online_date,
  DATE(p.second_contact_date) AS second_contact_date,
  CASE
    WHEN p.earliest_contact_date IS NULL THEN 'No contact'
    WHEN p.contact_channels IN ('Called', 'Contacted both ways - Called-In first') THEN 'Call center'
    ELSE 'Online'
  END AS first_contact_channel,
  p.first_contact_after_stop,

  -- Outcome
  p.churn_code,
  DATE(p.perm_stop_date) AS perm_stop_date,
  DATE(p.perm_stop_sys_date) AS perm_stop_sys_date,
  p.is_vol_perm,
  p.stop_code,
  DATE(p.first_lower_payment_date) AS first_lower_payment_date,

  -- Gamer labels (P2 final classification)
  p.Repeat_StopSaves AS repeat_stop_save_label,
  p.Repeat_Restarts AS repeat_restart_label,
  IF(p.Repeat_StopSaves = 'not repeat stop-saves' AND p.Repeat_Restarts = 'not repeat restarts',
     'Regular User', 'Gamer') AS user_group,
  p.has_rejoin,
  DATE(p.first_rejoin_date) AS first_rejoin_date,
  DATE(p.repeat_restart_date) AS repeat_restart_date,
  p.ever_winback_rejoin,

  -- Filters and maturity
  p.conflict_tag,
  p.paid_target,
  COALESCE(p.conflict_tag = 'No' AND p.paid_target = 0, FALSE) AS in_p2_filtered,
  p.is_two_payment_cycle_ago,

  -- Customer features (pChurn source; P3 usage features for P2-filtered rows)
  CAST(p.frequency AS FLOAT64) AS frequency,
  CAST(p.breadth AS FLOAT64) AS breadth,
  CAST(p.tenure AS FLOAT64) AS tenure,
  CAST(p.tt_cost AS FLOAT64) AS tt_cost,
  u.market,
  u.tier AS market_tier,
  u.is_T1T2,
  u.is_selected_80Mkts,
  CAST(u.modelscore AS FLOAT64) AS rfv_modelscore,
  u.rfv_bin,
  u.favor_platforms,
  CAST(u.session_per_day_in_90d AS FLOAT64) AS session_per_day_in_90d
FROM `{{p2_unfiltered_table}}` p
LEFT JOIN `{{usage_analysis_table}}` u
  ON u.id_subscrip = p.id_subscrip AND u.billing_account = p.billing_account
WHERE p.email_date <= @analysis_cutoff_date
