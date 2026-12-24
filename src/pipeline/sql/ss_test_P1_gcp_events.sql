-- todo: Repeat restarts vs winbacks = 180 days vs 90 days
-- Destination tokens are rendered by src/pipeline/run_prepare_data.py.

-- Part 1. Sourcing from GCP consumer_events
  declare launch_date Date default '2026-04-03';  -- first batch of pricing email in the stop-save test was sent
  create or replace table `{{p1_event_table}}`   -- 133,227 up to 08-19-2026
  as
  with src as (   -- raw events
    select *
    FROM `gannett-enterprise-data.consumers_nonpii_cz.consumer_events`
    WHERE event_timestamp >= launch_date
    and event_name in ("pricing_action_target", "contact_stop_save", "stop_save", 'snap_cancel_subscription_click_after_reason_selection', "stop_permanent", "start_new")
  ),
  priced as (     -- notify pricing of digital users every Sunday
    select * from (
      SELECT distinct 
        consumer_id,
        lower(trim(json_value(event_attributes, '$.account_number'))) as zuora_billing_account,
        cast(json_value(event_attributes, '$.id_subscrip') as int64) as id_subscrip,
        json_value(event_attributes, '$.website_id') as website_id,
        DATE_TRUNC(SAFE_CAST(json_value(event_attributes, '$.notice_date') as date), WEEK(FRIDAY)) as pricing_notice_date,
        SAFE_CAST(json_value(event_attributes, '$.pricing_effective_date') as date) as pricing_effective_date,
        cast(json_value(event_attributes, '$.pre_pricing_monthly_price') as float64) as pre_pricing_monthly_price,
        cast(json_value(event_attributes, '$.target_monthly_price') as float64) as target_monthly_price,
      FROM src
      WHERE event_name = "pricing_action_target"
      and json_value(event_attributes, '$.target') = "1"
    )
    QUALIFY 
    COUNT(DISTINCT id_subscrip) OVER(PARTITION BY zuora_billing_account) = 1
    and 
    COUNT(DISTINCT pricing_notice_date) OVER(PARTITION BY zuora_billing_account) = 1
  ),
  contact_events as (
    select distinct
      event_timestamp as contact_time,
      cast(case
        when event_name = 'stop_save' then json_value(event_attributes, '$.idsubscrip')
        else json_value(event_attributes, '$.id_subscrip')
      end as int64) as id_subscrip,
      if(event_name = 'snap_cancel_subscription_click_after_reason_selection',
         'OL Cancel', 'Called') as channel
    from src
    where event_name in ('contact_stop_save', 'stop_save')
      or (event_name = 'snap_cancel_subscription_click_after_reason_selection'
          and json_value(event_attributes, '$.snap_flow_product') = 'digital')
  ),
  contacts as (
    select
      t.id_subscrip,
      min(c.contact_time) as earliest_contact_date,
      min(if(c.channel = 'Called', c.contact_time, null)) as min_contact_call_date,
      min(if(c.channel = 'OL Cancel', c.contact_time, null)) as min_contact_ol_date,
      countif(c.channel = 'Called') as call_counts,
      countif(c.channel = 'OL Cancel') as olContact_counts,
      date(array_agg(c.contact_time order by c.contact_time limit 2)[safe_offset(1)])
        as second_contact_date
    from (select distinct id_subscrip, pricing_notice_date from priced) t
    join contact_events c on c.id_subscrip = t.id_subscrip
      and c.contact_time >= t.pricing_notice_date
    group by t.id_subscrip
  ),
  vol_perm as (   -- vol perm stops
    select * from (
      SELECT distinct 
        date(src.event_timestamp) as perm_stop_date,
        SAFE_CAST(json_value(src.event_attributes, '$.system_date') as date) as perm_stop_sys_date,
        cast(json_value(src.event_attributes, '$.id_subscrip') as int64) as id_subscrip,
        src.consumer_id,
        json_value(src.event_attributes, '$.website_id') as website_id,
        mdm.stop_code,
        mdm.perm_stop_voluntary as is_vol_perm
      FROM src
      join `gannett-enterprise-data.mdm_cz.subscriptions_stop_reasons` mdm
        on lower(trim(json_value(src.event_attributes, '$.coe_cnt_code'))) = lower(trim(mdm.stop_code)) 
      WHERE src.event_name = "stop_permanent" 
      and not REGEXP_CONTAINS(mdm.stop_descriptions, r'Chargeback|Dup')
    )
    QUALIFY 
    COUNT(DISTINCT perm_stop_sys_date) OVER(PARTITION BY id_subscrip) = 1
  ),
  new_start as (  -- new start
    select distinct
      date(event_timestamp) as event_date,
      SAFE_CAST(json_value(event_attributes, '$.system_date') as date) as system_date,
      consumer_id,
      json_value(event_attributes, '$.website_id') as website_id,
      cast(json_value(event_attributes, '$.idsubscrip') as int64) as id_subscrip,
      lower(trim(json_value(event_attributes, '$.gps_source_code'))) as gps_source_code,
      if(contains_substr(m.source_detail, 'win'), 1, 0) as is_winback
    FROM src
    left join `gannett-enterprise-data.mdm_cz.gps_source_mapping` m on
      lower(trim(json_value(event_attributes, '$.gps_source_code'))) = lower(trim(m.gps_source_code))
    WHERE event_name = "start_new"
  ),
  rejoin as (     -- rejoin: new starts within 90 days after vol perm stop (by consumer_id + website_id)
    select distinct
      ps.perm_stop_sys_date, ps.perm_stop_date, 
      ps.id_subscrip as perm_stop_subid, 
      count(distinct ns.id_subscrip) over (partition by ps.id_subscrip) as new_subid_counts,
      if(sum(ns.is_winback) over(partition by ps.id_subscrip)>0, 'repeat restart via winback', 'repeat restart via intro') as ever_winback_rejoin,
      ARRAY_AGG(
        STRUCT(ns.id_subscrip, ns.event_date)
      ) OVER (PARTITION BY ps.id_subscrip
        ORDER BY ns.event_date asc
        rows between unbounded preceding and unbounded following
      )AS restart_history
    from vol_perm ps 
    join new_start ns on
      ps.consumer_id = ns.consumer_id
      and ps.website_id = ns.website_id
      and ns.event_date between ps.perm_stop_date and date_add(ps.perm_stop_date, INTERVAL 90 day) 
    where ps.is_vol_perm is true
  ),
  combine as (
    select
      t.*,
      case
        when c.min_contact_call_date is not null and c.min_contact_ol_date is not null
          then 'Contacted both ways'
        when c.min_contact_call_date is not null then 'Called'
        when c.min_contact_ol_date is not null then 'OL Cancel'
        else 'No Action yet'
      end as contact_channels,
      if(date_diff(c.min_contact_call_date, t.pricing_notice_date, day)<=90, 1, 0) as called_90d_of_notice,
      if(date_diff(c.min_contact_ol_date, t.pricing_notice_date, day)<=90, 1, 0) as olContact_90d_of_notice,
      c.* except(id_subscrip),
      s.perm_stop_sys_date, s.perm_stop_date, 
      coalesce(date(c.earliest_contact_date) > s.perm_stop_date, false) as first_contact_after_stop,
      s.is_vol_perm, stop_code,
      if(date_diff(s.perm_stop_date, t.pricing_notice_date, day) <= 90, 'Yes', 'No') perm_90d_of_notice,
      case
        when s.perm_stop_date is null then 0
        when s.is_vol_perm is true then 1
        else 2
      end as churn_code,
      r.new_subid_counts, r.restart_history,
      r.restart_history[safe_offset(0)].event_date as first_rejoin_date,
      if(r.new_subid_counts is null, 'No Rejoin', 'Rejoin') as has_rejoin,
      coalesce(r.ever_winback_rejoin, 'No Rejoin') as ever_winback_rejoin
    from priced t
    left join contacts c on t.id_subscrip = c.id_subscrip
    left join vol_perm s on   -- create perm stopped after targeted
      t.id_subscrip = s.id_subscrip and s.perm_stop_sys_date >= t.pricing_notice_date
    left join rejoin r on     -- vol perm 90d of targeted and rejoin 90d of vol perm
      t.id_subscrip = r.perm_stop_subid
      and r.perm_stop_date between t.pricing_notice_date and date_add(t.pricing_notice_date, interval 90 day)
  ),
  screened_contacts as (
    select * replace (
      if(first_contact_after_stop, 'No Action yet', contact_channels) as contact_channels,
      if(first_contact_after_stop, null, earliest_contact_date) as earliest_contact_date,
      if(first_contact_after_stop, null, min_contact_call_date) as min_contact_call_date,
      if(first_contact_after_stop, null, min_contact_ol_date) as min_contact_ol_date,
      if(first_contact_after_stop, null, second_contact_date) as second_contact_date,
      if(first_contact_after_stop, 0, call_counts) as call_counts,
      if(first_contact_after_stop, 0, olContact_counts) as olContact_counts,
      if(first_contact_after_stop, 0, called_90d_of_notice) as called_90d_of_notice,
      if(first_contact_after_stop, 0, olContact_90d_of_notice) as olContact_90d_of_notice
    )
    from combine
  ),
  features_1 as (
    select
      c.zuora_billing_account, c.id_subscrip, c.website_id,
      c.pricing_notice_date, c.pricing_effective_date, c.pre_pricing_monthly_price, c.target_monthly_price,
      case
        when c.contact_channels='Contacted both ways' then 
          if(
            c.min_contact_call_date >= c.min_contact_ol_date, 
            'Contacted both ways - Online first', 
            'Contacted both ways - Called-In first')
        else c.contact_channels
      end as contact_channels,
      c.earliest_contact_date,
      date(c.min_contact_call_date) as first_call_date,
      date(c.min_contact_ol_date) as first_online_date,
      c.second_contact_date,
      case
        when c.call_counts>1 then "2+ Called"
        when c.call_counts=1 then "1 Called"
      end as call_counts_tag, 
      case
        when c.olContact_counts>1 then "2+ OL Contact"
        when c.olContact_counts=1 then "1 OL Contact"
      end as ol_contact_counts_tag, 
      c.called_90d_of_notice,
      c.olContact_90d_of_notice,
      c.perm_stop_sys_date, c.perm_stop_date, 
      c.is_vol_perm, c.stop_code, c.perm_90d_of_notice,
      if(c.contact_channels='No Action yet' and c.churn_code=0, null, c.churn_code) as churn_code,
      c.new_subid_counts, c.restart_history, c.first_rejoin_date,
      c.has_rejoin,
      c.ever_winback_rejoin,
      c.first_contact_after_stop,
      case
        when c.first_contact_after_stop then 'Yes'
        when c.contact_channels = 'No Action yet' and c.churn_code = 1 then 'Yes'
        when c.contact_channels != 'No Action yet' and c.churn_code = 2 then 'Yes'
        else 'No'
      end as conflict_tag
    from screened_contacts c
  ),
  feature_2 as (
    select distinct 
      zuora_billing_account, id_subscrip, website_id,
      pricing_notice_date, pricing_effective_date, 
      pre_pricing_monthly_price, target_monthly_price, 
      contact_channels, 
      case
        when contains_substr(contact_channels, "both ways") then concat(call_counts_tag, " | ", ol_contact_counts_tag)
        else coalesce(call_counts_tag, ol_contact_counts_tag, "No Action yet")
      end as contact_groups,
      case
        when ol_contact_counts_tag="2+ OL Contact" or call_counts_tag= "2+ Called" then '2+ Contacts'
        when ol_contact_counts_tag is not null or call_counts_tag is not null then '1 Contacts'
        else '0 Contact'
      end as multi_contact_points,
      earliest_contact_date,
      first_call_date, first_online_date, second_contact_date, first_rejoin_date,
      case
        when earliest_contact_date < pricing_effective_date then 'Contact Before Pricing'
        when not first_contact_after_stop then 'Contact On/After Pricing'
      end as contact_timing,
      case 
        when olContact_90d_of_notice=1 or called_90d_of_notice=1 then 1
        else 0
      end as see_off_90d_of_notice,
      perm_90d_of_notice,
      perm_stop_sys_date, perm_stop_date, is_vol_perm, stop_code,
      churn_code,
      new_subid_counts, restart_history,
      has_rejoin,
      ever_winback_rejoin,
      first_contact_after_stop,
      conflict_tag
    from features_1
  ),
  dated as (
    select *,
      case
        when has_rejoin = 'Rejoin'
          and see_off_90d_of_notice = 1
          and perm_90d_of_notice = 'Yes'
          then first_rejoin_date
      end as repeat_restart_date
    from feature_2
  )
  select
    *,
    case
      when has_rejoin='No Rejoin' and contains_substr(contact_channels, 'Contacted both ways') then 'seek offer both channels'
      when has_rejoin='No Rejoin' and second_contact_date is not null then 'seek offer 2+'
      else "not repeat stop-saves"
    end as Repeat_StopSaves,
    case
      when repeat_restart_date is not null then ever_winback_rejoin
      else "not repeat restarts"
    end as Repeat_Restarts,
  from dated
  ;
