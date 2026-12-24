-- Audit source quality and usage coverage for assignments with complete pricing follow-up.
SELECT
  p.email_date, p.cohort, p.Treatment AS treatment,
  COUNT(*) AS unfiltered_p2,
  COUNTIF(p.paid_target = 0 AND p.conflict_tag = 'No') AS screened_p2,
  COUNTIF(p.paid_target = 1) AS paid_step_up_after_contact,
  COUNTIF(p.first_contact_after_stop) AS first_contact_after_stop,
  COUNTIF(p.conflict_tag = 'Yes' AND p.churn_code = 1 AND NOT p.first_contact_after_stop)
    AS voluntary_stop_without_contact,
  COUNTIF(p.conflict_tag = 'Yes' AND p.churn_code = 2 AND NOT p.first_contact_after_stop)
    AS involuntary_stop_with_contact,
  COUNTIF(p.conflict_tag IS NULL) AS missing_consumer_event_coverage,
  COUNTIF(p.paid_target = 0 AND p.conflict_tag = 'No' AND p.churn_code = 2)
    AS screened_involuntary_stops,
  COUNTIF(p.paid_target = 0 AND p.conflict_tag = 'No'
          AND (p.churn_code IS NULL OR p.churn_code != 2) AND u.id_subscrip IS NULL)
    AS screened_missing_usage_population,
  COUNTIF(u.id_subscrip IS NOT NULL AND (u.churn_code IS NULL OR u.churn_code != 2))
    AS analysis_population
FROM `{{p2_unfiltered_table}}` p
LEFT JOIN `{{usage_analysis_table}}` u ON p.id_subscrip = u.id_subscrip
WHERE DATE_ADD(p.pricing_effective_date, INTERVAL @pricing_horizon_days DAY)
      <= @analysis_cutoff_date
GROUP BY p.email_date, p.cohort, p.Treatment
