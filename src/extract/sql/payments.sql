-- Analysis extract: one row per subscription x payment date, through the analysis cutoff.
--
-- Source: P2 unfiltered payment_history. Payments count only after the first contact, on or after the price
-- effective date, and before the stop was created (P2 revenue rules), so only contacted subscriptions have rows.
--   paid_amount_raw          : amount actually paid that day
--   paid_amount_standardized : the same payment floored at the arm's stop-save offer (deck CNRC uses this)
-- Join to subscriptions.sql on id_subscrip + billing_account. CNRC through day H = sum of payments with
-- payment_date <= first_contact_date + H days, divided by eligible contacts.
SELECT
  p.id_subscrip,
  p.billing_account,
  DATE(h.payment_date) AS payment_date,
  CAST(h.paid_amount_raw AS FLOAT64) AS paid_amount_raw,
  CAST(h.paid_amount_standardized AS FLOAT64) AS paid_amount_standardized
FROM `{{p2_unfiltered_table}}` p
CROSS JOIN UNNEST(p.payment_history) h
WHERE p.email_date <= @analysis_cutoff_date
  AND DATE(h.payment_date) <= @analysis_cutoff_date
