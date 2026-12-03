-- Draft analytical query for leakage-safe prior price-increase response features.
--
-- This query is intentionally read-only and is not yet wired into run_prepare_data.py.
-- It reads raw consumer events because the current P1/P2 uniqueness rules retain only
-- accounts with one pricing-notice date and therefore cannot supply repeat-campaign history.
--
-- Initial identity boundary: prior and current campaigns must share id_subscrip.
-- If coverage is too low, evaluate a separately validated consumer-level linkage rather
-- than adding a broad account join here.

DECLARE contact_horizon_days INT64 DEFAULT 90;
DECLARE history_lookback_days INT64 DEFAULT 730;

WITH scoring_population AS (
  SELECT DISTINCT
    billing_account,
    id_subscrip,
    inference_date,
    email_date
  FROM `gannett-datascience.test_results_zone.ss_test_P3_usages_features`
),
raw_events AS (
  SELECT
    event_name,
    event_timestamp,
    consumer_id,
    event_attributes
  FROM `gannett-enterprise-data.consumers_nonpii_cz.consumer_events`
  WHERE event_timestamp >= DATETIME(DATE_SUB(
      (SELECT MIN(inference_date) FROM scoring_population),
      INTERVAL history_lookback_days DAY
    ))
    AND event_timestamp < DATETIME(DATE_ADD(
      (SELECT MAX(inference_date) FROM scoring_population),
      INTERVAL 1 DAY
    ))
    AND event_name IN (
      'pricing_action_target',
      'contact_stop_save',
      'stop_save',
      'snap_cancel_subscription_click_after_reason_selection'
    )
),
historical_campaigns AS (
  SELECT * EXCEPT(target_event_timestamp)
  FROM (
    SELECT
      event_timestamp AS target_event_timestamp,
      consumer_id,
      LOWER(TRIM(JSON_VALUE(event_attributes, '$.account_number'))) AS billing_account,
      SAFE_CAST(JSON_VALUE(event_attributes, '$.id_subscrip') AS INT64) AS id_subscrip,
      DATE_TRUNC(DATE(event_timestamp), WEEK(FRIDAY)) AS pricing_notice_date,
      SAFE_CAST(
        JSON_VALUE(event_attributes, '$.pricing_effective_date') AS DATE
      ) AS pricing_effective_date,
      SAFE_CAST(
        JSON_VALUE(event_attributes, '$.pre_pricing_monthly_price') AS FLOAT64
      ) AS pre_pricing_monthly_price,
      SAFE_CAST(
        JSON_VALUE(event_attributes, '$.target_monthly_price') AS FLOAT64
      ) AS target_monthly_price
    FROM raw_events
    WHERE event_name = 'pricing_action_target'
      AND JSON_VALUE(event_attributes, '$.target') = '1'
      AND SAFE_CAST(JSON_VALUE(event_attributes, '$.id_subscrip') AS INT64) IS NOT NULL
  )
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id_subscrip, pricing_notice_date
    ORDER BY target_event_timestamp DESC
  ) = 1
),
contact_events AS (
  SELECT DISTINCT
    event_timestamp AS contact_timestamp,
    COALESCE(
      SAFE_CAST(JSON_VALUE(event_attributes, '$.id_subscrip') AS INT64),
      SAFE_CAST(JSON_VALUE(event_attributes, '$.idsubscrip') AS INT64)
    ) AS id_subscrip,
    CASE
      WHEN event_name = 'snap_cancel_subscription_click_after_reason_selection'
        THEN 'Online cancel'
      ELSE 'Called'
    END AS contact_channel
  FROM raw_events
  WHERE event_name IN (
      'contact_stop_save',
      'stop_save',
      'snap_cancel_subscription_click_after_reason_selection'
    )
    AND (
      event_name != 'snap_cancel_subscription_click_after_reason_selection'
      OR JSON_VALUE(event_attributes, '$.snap_flow_product') = 'digital'
    )
),
-- Attribute a contact to the most recent eligible price notice so one contact does not
-- label multiple campaigns when their 90-day windows overlap.
campaign_contact_matches AS (
  SELECT
    campaign.id_subscrip,
    campaign.pricing_notice_date,
    contact.contact_timestamp,
    contact.contact_channel
  FROM historical_campaigns AS campaign
  JOIN contact_events AS contact
    ON campaign.id_subscrip = contact.id_subscrip
    AND DATE(contact.contact_timestamp) BETWEEN campaign.pricing_notice_date
      AND DATE_ADD(campaign.pricing_notice_date, INTERVAL contact_horizon_days DAY)
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY
      contact.id_subscrip,
      contact.contact_timestamp,
      contact.contact_channel
    ORDER BY campaign.pricing_notice_date DESC
  ) = 1
),
campaign_outcomes AS (
  SELECT
    campaign.*,
    COALESCE(contact.contacted_within_90d, 0) AS contacted_within_90d,
    contact.first_contact_delay_days,
    campaign.target_monthly_price - campaign.pre_pricing_monthly_price
      AS price_increase_amount,
    SAFE_DIVIDE(
      campaign.target_monthly_price - campaign.pre_pricing_monthly_price,
      NULLIF(campaign.pre_pricing_monthly_price, 0)
    ) AS price_increase_pct
  FROM historical_campaigns AS campaign
  LEFT JOIN (
    SELECT
      id_subscrip,
      pricing_notice_date,
      1 AS contacted_within_90d,
      DATE_DIFF(
        DATE(MIN(contact_timestamp)),
        pricing_notice_date,
        DAY
      ) AS first_contact_delay_days
    FROM campaign_contact_matches
    GROUP BY id_subscrip, pricing_notice_date
  ) AS contact
    ON campaign.id_subscrip = contact.id_subscrip
    AND campaign.pricing_notice_date = contact.pricing_notice_date
),
eligible_history AS (
  SELECT
    scoring.billing_account AS current_billing_account,
    scoring.id_subscrip AS current_id_subscrip,
    scoring.inference_date AS current_inference_date,
    history.*
  FROM scoring_population AS scoring
  JOIN campaign_outcomes AS history
    ON scoring.id_subscrip = history.id_subscrip
    AND history.pricing_notice_date
      >= DATE_SUB(scoring.inference_date, INTERVAL history_lookback_days DAY)
    -- A prior campaign is usable only after its complete response window is observable.
    AND DATE_ADD(history.pricing_notice_date, INTERVAL contact_horizon_days DAY)
      < scoring.inference_date
),
history_aggregates AS (
  SELECT
    current_billing_account,
    current_id_subscrip,
    current_inference_date,
    COUNT(*) AS prior_price_increase_count,
    COUNTIF(
      pricing_notice_date >= DATE_SUB(current_inference_date, INTERVAL 365 DAY)
    ) AS prior_price_increase_count_365d,
    COUNTIF(contacted_within_90d = 1) AS prior_price_contact_count,
    COUNTIF(
      contacted_within_90d = 1
      AND pricing_notice_date >= DATE_SUB(current_inference_date, INTERVAL 365 DAY)
    ) AS prior_price_contact_count_365d,
    SAFE_DIVIDE(
      COUNTIF(contacted_within_90d = 1),
      COUNT(*)
    ) AS prior_price_contact_rate,
    MAX(contacted_within_90d) AS ever_contacted_after_prior_price_increase,
    ARRAY_AGG(
      STRUCT(
        pricing_notice_date,
        price_increase_amount,
        price_increase_pct,
        contacted_within_90d,
        first_contact_delay_days
      )
      ORDER BY pricing_notice_date DESC
      LIMIT 1
    )[OFFSET(0)] AS last_prior_campaign
  FROM eligible_history
  GROUP BY
    current_billing_account,
    current_id_subscrip,
    current_inference_date
)
SELECT
  scoring.billing_account,
  scoring.id_subscrip,
  scoring.inference_date,
  IF(history.prior_price_increase_count IS NULL, 0, 1)
    AS has_prior_price_increase,
  COALESCE(history.prior_price_increase_count, 0)
    AS prior_price_increase_count,
  COALESCE(history.prior_price_increase_count_365d, 0)
    AS prior_price_increase_count_365d,
  COALESCE(history.prior_price_contact_count, 0)
    AS prior_price_contact_count,
  COALESCE(history.prior_price_contact_count_365d, 0)
    AS prior_price_contact_count_365d,
  history.prior_price_contact_rate,
  history.ever_contacted_after_prior_price_increase,
  DATE_DIFF(
    scoring.inference_date,
    history.last_prior_campaign.pricing_notice_date,
    DAY
  ) AS days_since_last_prior_price_notice,
  history.last_prior_campaign.price_increase_amount
    AS last_prior_price_increase_amount,
  history.last_prior_campaign.price_increase_pct
    AS last_prior_price_increase_pct,
  history.last_prior_campaign.contacted_within_90d
    AS contacted_after_last_price_increase,
  history.last_prior_campaign.first_contact_delay_days
    AS last_prior_price_contact_delay_days
FROM scoring_population AS scoring
LEFT JOIN history_aggregates AS history
  ON scoring.billing_account = history.current_billing_account
  AND scoring.id_subscrip = history.current_id_subscrip
  AND scoring.inference_date = history.current_inference_date;
