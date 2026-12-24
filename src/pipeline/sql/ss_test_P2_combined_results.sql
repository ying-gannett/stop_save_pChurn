-- Experiment config result: test_results_zone.stop_save_test_applied_Bart
-- Workflow table tokens are rendered by src/pipeline/run_prepare_data.py.
  -- balanced by site and price level, 
  -- quarterly/annuals are excluded
  -- Two-Offer Cohort: modeltype=MIDPOINT
    -- Treatment: MIDPOINT:CONTROL=1:1
  -- Three-Offer Cohort: modeltype=PCHURN
    -- Treatment: MIDPOINT:CONTROL:TIERED=1:1:1
    -- TIERED: RISK1-5 maintain pchurn ratio.

create or replace table `{{p2_unfiltered_table}}`
as
with raw as (  -- cleaned ss_test_applied
  select 
    *, 
    date_add(inference_date, interval 5 day) as email_date 
  from (
    SELECT distinct    
      lower(trim(subscription)) as billing_account, -- zuora_subscriptionid = billing_account
      pricegroup,
      cast(currentrate AS NUMERIC) as start_price, 
      cast(newrate AS NUMERIC) as step_up_price,
      cast(stopsave AS NUMERIC) as stop_save_price,
      date(effective) as pricing_effective_date,
      if(modeltype='PCHURN', 'Three-Offer Cohort', 'Two-Offer Cohort') as cohort, 
      case 
        when grouptype='MIDPOINT' then 'Midpoint'
        when grouptype='CONTROL' then 'Control'
        else 'Tiered'
      end as Treatment,
      {{intervention_inference_date_sql}} as inference_date,
      -- account, term, length, filedate, ebill, paymentmethod, product, reason, brandid, marketid, grouptype,
    FROM `{{intervention_table}}`
  )
),
lk as (  
  SELECT distinct 
    lower(trim(l.billing_account)) as billing_account, 
    l.circ_idsubscrip as id_subscrip,
    l.product_type
  from `gannett-enterprise-data.consumers_linkage_cz.subscription_link_latest` l 
  where l.billing_system = 'ZUORA' and circ_site != 'PLAY'
),
ss_applied as (   -- link billing_account and id_subscrip
  select * from (
    select 
      lk.id_subscrip,
      raw.*
    from raw 
    left join lk on
    raw.billing_account = lk.billing_account   
    where raw.cohort = 'Two-Offer Cohort'
    union all
    select 
      p.id_subscrip,
      raw.*
    from raw 
    left join `{{stop_save_source_table}}` p on
    raw.billing_account = lower(trim(p.billing_account))   
    and raw.inference_date = p.inference_date
    where raw.cohort = 'Three-Offer Cohort' 
  )
  where id_subscrip is not null 
  QUALIFY 
  COUNT(DISTINCT id_subscrip) OVER(PARTITION BY billing_account) = 1
  and 
  COUNT(DISTINCT email_date) OVER(PARTITION BY billing_account) = 1
),
b as (
  select distinct
    ss_applied.* except(id_subscrip), 
    ss_applied.id_subscrip as id_subscrip_manual, 
    g.* except(zuora_billing_account, pricing_notice_date, pricing_effective_date, pre_pricing_monthly_price, target_monthly_price) 
  from ss_applied
  left join `{{p1_event_table}}` g on
    ss_applied.billing_account = g.zuora_billing_account
),
p1 as (
  select
    b.*,
    y.risk_tier as src_risk_tier,
    zf.frequency, zf.breadth, zf.tenure, cast(zf.tt_cost AS NUMERIC) as tt_cost,
    concat(b.Treatment, ' - ', y.risk_tier) as treatment_plus_tier,
    case
      when b.start_price <= 4.99 then '1. <=4.99'
      when b.start_price <= 9.99 then '2. <=9.99'
      when b.start_price <= 14.99 then '3. <=14.99'
      when b.start_price <= 16.99 then '4. <=16.99'
      when b.start_price <= 19.99 then '5. <=19.99'
      else '6. >19.99 or null'
    end as start_price_group,
    cast(REGEXP_EXTRACT(b.pricegroup, r'(\d+)') as int64) as pricegroup_order
  from b
  left join `{{stop_save_source_table}}` y on
    lower(trim(y.billing_account)) = b.billing_account
    and y.inference_date = b.inference_date
  left join `gannett-enterprise-data.models_sz.source_pchurn_staging` zf on
    b.inference_date = zf.inference_date
    and b.id_subscrip = zf.id_subscrip
),
pays as (
  select
    lower(trim(p.account)) as billing_account, p.id_subscrip,
    p.amount_without_tax + p.balance as billing_amount,
    p.id_payment_date
  from `gannett-enterprise-data.consumers_curated_zone_assets.subscriptions_invoice_payment` p
  where p.id_payment_date >= '2026-04-03'
    and {{qualifying_paid_invoice_sql}}
),
paid_by_date as (
  select
    p1.billing_account, p1.id_subscrip, p.id_payment_date as payment_date,
    sum(p.billing_amount) as paid_amount_raw,
    sum(if(p.billing_amount < p1.stop_save_price, p1.stop_save_price, p.billing_amount))
      as paid_amount_standardized,
    countif(p.billing_amount < p1.stop_save_price) > 0 as paid_lower,
    countif(p.billing_amount = p1.step_up_price) > 0 as paid_target
  from p1
  join pays p on p1.billing_account = p.billing_account and p1.id_subscrip = p.id_subscrip
    and p.id_payment_date > p1.earliest_contact_date
    and p.id_payment_date >= p1.pricing_effective_date
  where p1.perm_stop_sys_date is null or p.id_payment_date < p1.perm_stop_sys_date
  group by p1.billing_account, p1.id_subscrip, p.id_payment_date
),
paid as ( -- payments after contact + payments on/after pricing effective date. retained users' and churned users' payments before stop was created
  select
    billing_account, id_subscrip,
    sum(paid_amount_raw) as tt_paid_raw,
    sum(paid_amount_standardized) as tt_paid_single_saved,
    min(if(paid_lower, payment_date, null)) as first_lower_payment_date,
    if(logical_or(paid_target), 1, 0) as paid_target,
    count(*) as cnt_payments,
    if(count(*) > 1, 1, 0) as at_least_paid_twice,
    array_agg(struct(payment_date, paid_amount_raw, paid_amount_standardized) order by payment_date)
      as payment_history
  from paid_by_date
  group by billing_account, id_subscrip
),
subscription_payments as (
  select distinct
    p1.*,
    coalesce(p.tt_paid_raw, 0) as revenue_raw,
    coalesce(p.tt_paid_single_saved, 0) as revenue_single_saved,
    p.payment_history,
    date(p.first_lower_payment_date) as first_lower_payment_date,
    coalesce(p.paid_target, 0) as paid_target,
    coalesce(p.cnt_payments, 0) as cnt_payments,
    coalesce(p.at_least_paid_twice, 0) as at_least_paid_twice   
  from p1
  left join paid p on
    p1.billing_account = p.billing_account
    and p1.id_subscrip = p.id_subscrip   
)
select
  * except(Repeat_StopSaves),
  case
    when first_lower_payment_date is null and Repeat_StopSaves = 'not repeat stop-saves'
      then Repeat_StopSaves
    when first_lower_payment_date is null then concat(Repeat_StopSaves, ', not pay lower than ss')
    when Repeat_StopSaves = 'not repeat stop-saves' then
      if(contains_substr(contact_groups, '|'),
         'seek offer both channels, pay lower than ss', 'seek offer 2+, pay lower than ss')
    else concat(Repeat_StopSaves, ', pay lower than ss')
  end as Repeat_StopSaves,
  if(email_date <= max(if(at_least_paid_twice=1, email_date, null)) over(), 1, 0) as is_two_payment_cycle_ago
from subscription_payments;


create or replace table `{{p2_combined_table}}`
as
select * from `{{p2_unfiltered_table}}`
where paid_target = 0   -- exclude 60 users who contacted but pay target price 
  and conflict_tag = 'No'  -- exclude 1964(Y/N = 1964/101834 | 2%) vol perm without contact associated(EDE-14782 closed and can't explain) or invol perm with contact associated. 
  and conflict_tag is not null  -- exclude 28 priced users not covered in consumer_events table
  -- and is_two_payment_cycle_ago = 1 -- only matured users
;
