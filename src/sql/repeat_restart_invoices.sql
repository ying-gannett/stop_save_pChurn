-- Analysis extract: repeat restarters' paid invoices after restart, one row per origin subscription x invoice.
--
-- Source: P3 repeat-restart revenue table (one row per original repeat restarter, with its restart invoices).
-- Origin-level columns repeat on every invoice row; an origin with no paid restart invoice has one row with
-- invoice_order NULL. Invoices observed after the analysis cutoff are dropped.
--   service_period_type    : 'Monthly Contract' or 'Longer Contract' (service period over 40 days)
--   had_restart_stop_save  : the restart rate plan was a stop-save rate
SELECT
  r.origin_id_subscrip,
  r.actual_paid_invoice_value,
  r.expected_fixed_revenue,
  r.service_period_months AS first_service_period_months,
  r.service_period_type AS first_service_period_type,
  r.had_restart_stop_save AS any_restart_stop_save,
  invoice_order,
  i.observed_date AS invoice_observed_date,
  CAST(i.service_period AS INT64) AS invoice_service_period_days,
  i.service_period_type AS invoice_service_period_type,
  i.had_restart_stop_save AS invoice_restart_stop_save
FROM `{{p3_revenue_table}}` r
LEFT JOIN UNNEST(r.restart_invoice_history) i WITH OFFSET AS invoice_order
  ON i.observed_date <= @analysis_cutoff_date
