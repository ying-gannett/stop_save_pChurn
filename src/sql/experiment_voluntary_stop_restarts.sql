-- Voluntary stops after the pricing notice, including assigned subscriptions without a qualifying contact.
WITH stops AS (
  SELECT
    p.id_subscrip AS origin_id_subscrip,
    p.website_id,
    p.cohort,
    p.Treatment AS treatment,
    p.start_price,
    p.step_up_price,
    p.perm_stop_date,
    CASE
      WHEN p.earliest_contact_date IS NULL THEN 'No qualifying contact'
      WHEN p.contact_channels IN ('Called', 'Contacted both ways - Called-In first') THEN 'Call center'
      ELSE 'Online'
    END AS first_contact_channel
  FROM `{{p2_unfiltered_table}}` p
  LEFT JOIN `{{p1_event_table}}` e
    ON p.billing_account = e.zuora_billing_account AND p.id_subscrip = e.id_subscrip
  WHERE p.churn_code = 1
    AND p.perm_stop_date BETWEEN COALESCE(e.pricing_notice_date, p.email_date) AND @analysis_cutoff_date
),
stop_identities AS (
  SELECT DISTINCT s.origin_id_subscrip, s.website_id, s.perm_stop_date, e.consumer_id
  FROM stops s
  JOIN `gannett-enterprise-data.consumers_nonpii_cz.consumer_events` e
    ON SAFE_CAST(JSON_VALUE(e.event_attributes, '$.id_subscrip') AS INT64) = s.origin_id_subscrip
    AND DATE(e.event_timestamp) = s.perm_stop_date
    AND JSON_VALUE(e.event_attributes, '$.website_id') = s.website_id
  WHERE e.event_name = 'stop_permanent'
    AND e.event_timestamp >= DATETIME '2026-04-03 00:00:00'
    AND e.event_timestamp < DATETIME(DATE_ADD(@analysis_cutoff_date, INTERVAL 1 DAY))
),
restart_events AS (
  SELECT
    s.origin_id_subscrip,
    SAFE_CAST(JSON_VALUE(e.event_attributes, '$.idsubscrip') AS INT64) AS restart_id_subscrip,
    DATE(e.event_timestamp) AS restart_date
  FROM stop_identities s
  JOIN `gannett-enterprise-data.consumers_nonpii_cz.consumer_events` e
    ON e.consumer_id = s.consumer_id
    AND JSON_VALUE(e.event_attributes, '$.website_id') = s.website_id
    AND DATE(e.event_timestamp) BETWEEN s.perm_stop_date AND DATE_ADD(s.perm_stop_date, INTERVAL 90 DAY)
  WHERE e.event_name = 'start_new'
    AND e.event_timestamp >= DATETIME '2026-04-03 00:00:00'
    AND e.event_timestamp < DATETIME(DATE_ADD(@analysis_cutoff_date, INTERVAL 1 DAY))
),
first_restarts AS (
  SELECT origin_id_subscrip, restart_id_subscrip, restart_date
  FROM restart_events
  WHERE restart_id_subscrip != origin_id_subscrip
  QUALIFY ROW_NUMBER() OVER (PARTITION BY origin_id_subscrip ORDER BY restart_date, restart_id_subscrip) = 1
),
invoices AS (
  SELECT
    r.origin_id_subscrip,
    r.restart_id_subscrip,
    r.restart_date,
    p.id_invoice,
    DATE(p.id_payment_date) AS payment_date,
    SAFE.PARSE_DATE('%Y%m%d', CAST(p.service_start_date AS STRING)) AS service_start,
    DATE_ADD(SAFE.PARSE_DATE('%Y%m%d', CAST(p.service_end_date AS STRING)), INTERVAL 1 DAY) AS service_end_exclusive
  FROM first_restarts r
  JOIN `gannett-enterprise-data.consumers_curated_zone_assets.subscriptions_invoice_payment` p
    ON p.id_subscrip = r.restart_id_subscrip
  WHERE {{qualifying_paid_invoice_sql}}
),
first_terms AS (
  SELECT
    i.origin_id_subscrip,
    DATE_DIFF(i.service_end_exclusive, i.service_start, DAY) AS service_period_days
  FROM invoices i
  JOIN `gannett-enterprise-data.consumers_curated_zone_assets.subscriptions_rate_new` r
    ON r.id_subscrip = i.restart_id_subscrip
    AND i.service_end_exclusive BETWEEN r.effective_date AND r.end_date
  JOIN `gannett-enterprise-data.consumers_rfz.rate_mapping_combined` m
    ON LOWER(TRIM(r.rate_key_system)) = LOWER(TRIM(m.rate_key_system))
    AND r.rate_key_value = m.rate_key_value
  WHERE i.service_start >= i.restart_date
    AND i.service_start < i.service_end_exclusive
    AND COALESCE(i.payment_date, i.service_start) <= @analysis_cutoff_date
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY i.origin_id_subscrip ORDER BY i.service_start, i.service_end_exclusive, i.id_invoice
  ) = 1
)
SELECT
  s.cohort, s.treatment, s.first_contact_channel, s.start_price, s.step_up_price,
  COUNT(*) AS voluntary_stops,
  COUNTIF(r.restart_date IS NOT NULL) AS restarts,
  COUNTIF(t.service_period_days BETWEEN 365 AND 366) AS annual_restarts,
  COUNTIF(r.restart_date IS NOT NULL AND t.service_period_days IS NULL) AS unknown_restart_term,
  COUNTIF(DATE_ADD(s.perm_stop_date, INTERVAL 90 DAY) <= @analysis_cutoff_date) AS stops_with_90_days,
  COUNTIF(r.restart_date IS NOT NULL AND DATE_ADD(s.perm_stop_date, INTERVAL 90 DAY) <= @analysis_cutoff_date)
    AS restarts_with_90_days,
  COUNTIF(t.service_period_days BETWEEN 365 AND 366 AND DATE_ADD(s.perm_stop_date, INTERVAL 90 DAY) <= @analysis_cutoff_date)
    AS annual_restarts_with_90_days
FROM stops s
LEFT JOIN first_restarts r USING (origin_id_subscrip)
LEFT JOIN first_terms t USING (origin_id_subscrip)
GROUP BY s.cohort, s.treatment, s.first_contact_channel, s.start_price, s.step_up_price
ORDER BY s.cohort, s.treatment, s.first_contact_channel, s.start_price, s.step_up_price
