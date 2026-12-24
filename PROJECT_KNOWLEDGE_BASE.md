# pChurn-Assisted Stop & Save Project Knowledge Base

Last reviewed against the repository implementation: 2026-12-14.

This document records the agreed reporting definitions and the current implementation. Section 7 specifies the post-contact readout. Use executable SQL and notebook cells to determine how each saved output was produced.

## 1. Experiment overview

### What is the pChurn-assisted Stop & Save test?

This is a retention-pricing experiment for digital subscriptions receiving a price-change notice. Before a customer contacts the call center or enters the online cancellation flow, the customer is assigned a stop-save strategy. The test asks whether using predicted churn risk to choose a retention offer produces a better retention and revenue outcome than simpler offer rules.

The repository combines the externally produced experiment assignments with downstream behavior:

- the pricing notice and effective date;
- call-center and online-cancel contacts;
- permanent stops and whether they are voluntary;
- restarts after a stop;
- paid invoices after contact and the price change;
- pChurn, RFV, engagement, platform, tenure, cost, and market attributes.

The pChurn inference population is generated every Sunday, and the corresponding pricing-email batch is sent every Friday. For example, the Sunday 2026-03-29 pChurn `inference_date` corresponds to the Friday 2026-04-03 pricing-email batch. The event query uses 2026-04-03 as its launch date. GA history begins no earlier than 2025-12-29 to support a 90-day pre-inference engagement window.

### How is the experiment configured?

The assignment itself is created outside this repository and read from `gannett-datascience.test_results_zone.stop_save_test_applied_Bart`. This repository does not contain the assignment generator, the exact offer-menu definitions, or proof of randomization. It contains the following configuration comments and assignment fields:

| Configuration | Implemented interpretation |
| --- | --- |
| Eligible products | Monthly subscriptions (Quarterly and annual subscriptions are excluded). |
| Balancing | Assignments are balanced by site and starting-price level. |
| Two-Offer Cohort | `modeltype != 'PCHURN'`, labeled `Two-Offer Cohort`; Control and Midpoint are assigned 1:1. |
| Three-Offer Cohort | `modeltype = 'PCHURN'`, labeled `Three-Offer Cohort`; Control, Midpoint, and Tiered are assigned 1:1:1. The Tiered arm preserves the pChurn risk-tier 1-5 distribution. |
| Treatment labels | `CONTROL` becomes `Control`, `MIDPOINT` becomes `Midpoint`, and every other group type becomes `Tiered`. |
| Weekly assignment date | The external file date is normally truncated to Sunday. Five known file dates are explicitly remapped in `src/pipeline/workflow_config.py`. |
| Email date | Defined in P2 as `inference_date + 5 days`, normally Friday. |
| Price fields | `currentrate` is the starting monthly price, `newrate` is the step-up/target price, and `stopsave` is the offered stop-save price. |
| Result primary key | `billing_account` and `id_subscrip` have a one-to-one relationship. This account/subscription identity is the unique identifier and primary key of the resulting data. |

`Control`, `Midpoint`, and `Tiered` are reliable data labels, but their precise customer-facing scripts or offer menus are not defined in this repository. Do not add those details without an external experiment-design source.

### What are we trying to learn?

The primary business question is whether the retention strategies—especially the pChurn-based Tiered strategy—improve retained-customer value relative to Control and Midpoint without creating excessive offer-seeking behavior or repeat-stop/restart loopholes.

The repository approaches that question through five related result families:

1. **Contact and retention:** What share contacts after the price notice, and among contacted Regular Users and Gamers separately, what share is retained versus voluntarily stopped?
2. **Revenue efficiency:** How much standardized post-contact revenue is generated per contacted subscription (CNRC), by cohort and treatment? Use the latest snapshot for separate Regular User and Gamer outcomes, and the 30-, 60-, 90-, and 180-day post-contact landmarks for Regular Users.
3. **Offer-seeking and restart behavior:** Which users repeatedly contact through multiple channels, pay below the intended stop-save rate, stop and restart, or restart on a different contract/rate?
4. **Customer behavior and timing:** How do engagement profiles differ across populations, and how is first-contact timing associated with the Saved rate and CNRC?
5. **Contact propensity:** Among mature users in starting-price group `5. <=19.99`, which pre-contact usage, RFV, price, pChurn, and market signals predict contact after the pricing email, and can the ranking identify candidates for a prospective alternative-pricing test?

Most implemented analyses are descriptive; the contact-propensity notebook is predictive. Treatment assignment may support causal comparisons if the external design confirms randomization and balance, but this repository does not itself establish those assumptions. Contact timing, contact channel, Gamer status, and payment behavior are post-assignment outcomes and must not be interpreted as randomized treatments. Contact propensity predicts behavior under the observed price-increase policy; it does not estimate the causal effect of withholding a price increase.

### Common analysis definitions

| Term | Definition |
| --- | --- |
| Contacted / offer seen | A qualifying post-notice call-center or online-cancel contact. The stop-save flow presents the offer at qualifying contact. P1 stores the channel and contact dates. |
| First contact | The earliest call or online-cancel timestamp after the pricing notice, stored as `earliest_contact_date`. A contact on the permanent-stop date is eligible. If the first contact's calendar date is after the original subscription's `perm_stop_date`, P1 flags the chronology conflict, clears the contact fields, and sets the contact status to `No Action yet`. |
| Saved / retained | A contacted subscription that remains free of a recorded voluntary permanent stop through the reporting endpoint. Save rate measures retention. Offer acceptance is a separate event. |
| Voluntary Stopped | A qualifying post-contact voluntary permanent stop recorded through the reporting endpoint. P1 uses `churn_code = 1` for voluntary stops and supplies `perm_stop_date` for the time window. A stop on the first contact date counts on day zero. |
| Involuntary/other Stopped | `churn_code = 2`; excluded from the current retention and revenue outcome analyses. The pre-email contact-propensity population is not filtered on future `churn_code`, because that outcome is unavailable at scoring time; it may be retained only as a post-model diagnostic. |
| No Action | No contact; if there is also no stop, `churn_code` is set to null rather than Saved. |
| Repeat stop-save | P1 labels contacts across both channels or contacts at two or more points on subscriptions with no rejoin. P2 finalizes the label using qualifying below-offer payments as evidence of repeat or cross-channel contact where the contact history is incomplete. |
| Repeat restarter | A voluntary stopper with `has_rejoin = 'Rejoin'`, `see_off_90d_of_notice = 1`, and `perm_90d_of_notice = 'Yes'`. The offer flag indicates that a qualifying contact occurred within 90 days of notice. The new subscription starts within 90 days of the stop and the restart is labeled intro or winback. |
| Gamer / Regular User | A Gamer has the final P2 Repeat Stop-Save or Repeat Restarter label. A contacted subscription with neither label is a Regular User. Use the latest classification from the staging facts for all reporting windows within a run. |
| Post-contact follow-up | The latest snapshot includes all qualifying contacts through the staging cutoff. A Regular User qualifies for day H once at least H days have elapsed since first contact, with H set to 30, 60, 90, or 180. |
| Legacy batch-age flag | For `is_two_payment_cycle_ago = 1`, the latest email batch with a subscription that has two distinct qualifying paid payment dates establishes the cutoff. That batch and earlier batches qualify. The flag is still used by existing consumers, including the price-point workbook export. Section 7 defines eligibility for post-contact reporting. |
| `revenue_single_saved` | Standardized qualifying paid revenue. Each invoice below the assigned stop-save price is raised to the stop-save price. |
| CNRC | Sum of qualifying standardized revenue through the reporting endpoint divided by all eligible contacted subscriptions in the same cohort, treatment, and Gamer group. Include subscriptions with zero qualifying payments in the denominator. |
| Starting-price group | Derived once in P2 from numeric `start_price`: `<=4.99`, `<=9.99`, `<=14.99`, `<=16.99`, `<=19.99`, and `>19.99 or null`. All downstream analyses consume this `start_price_group` field. |

### How to examine the experiment result

1. Use verified staging facts for the post-contact readout. Set the cutoff to the latest complete day for contacts, stops, restarts, and paid invoices.
2. Report the latest snapshot and the four Regular User landmarks together, with the volume and outcome denominator displayed for each cohort and treatment. Show Gamer outcomes separately in the latest snapshot.
3. Use the same reporting definitions when drilling into starting price, pChurn tier, market, contact channel, contact timing, or other segments.
4. Check the implementation notes in Sections 3–7 before reusing saved results. Regenerate the results after migrating the analysis to the reporting definition or refreshing its staging inputs.

## 2. Prepare-data skill and data lineage

### What the skill does

The repository-local skill at `.agent/skills/prepare-data/SKILL.md` is an operating procedure for an agent; the actual work is performed by `src/pipeline/run_prepare_data.py`. The skill ensures that preparation uses one guarded entry point, runs stages in dependency order, defaults to an isolated staging dataset, stops after a validation failure, and requires explicit approval plus `--environment production --confirm-production` for production writes.

Run a full staging refresh with any date in the target week:

```bash
uv run python src/pipeline/run_prepare_data.py --run-date YYYY-MM-DD
```

The runner resolves the date to that week's Sunday. A single stage can be run with `--stage source`, `ga`, `p1`, `p2`, `revenue`, or `features`, but an individual stage assumes all upstream tables are already current.

### What data are prepared, and through which queries?

```text
weekly pChurn population ─┐
external assignments ─────┼─> P2 experiment result ─> repeat-restart revenue
consumer events ─> P1 ────┤                         └> enriched usage features
invoices/features ─────────┘                              ↑
daily GA platform sessions ───────────────────────────────┘
```

| Stage | Query | Main output in production | Grain and purpose |
| --- | --- | --- | --- |
| 1. Weekly source | `src/pipeline/sql/stop_save_source.sql` | `test_activation_zone.stop_save_test_Bart` | Sunday-partitioned pChurn population: inference date, billing account, subscription, risk tier, and publication/market for the participating-market allowlist. |
| 2. GA platform | `src/pipeline/sql/ss_test_P1_raw_ga_platform.sql` | `test_activation_zone.ss_test_P1_raw_ga_platform` | Daily engaged-session counts by event date, anonymous ID, site code, and platform. Used for the trailing 90-day platform/session features. |
| 3. P1 events | `src/pipeline/sql/ss_test_P1_gcp_events.sql` | `test_results_zone.ss_test_P1_gcp_events` | Intermediate record per targeted subscription/account. Supplies dated notice, contact, stop, and restart facts, contact-based Repeat Stop-Save labels, and Repeat Restarter labels for P2. |
| 4. P2 combined result | `src/pipeline/sql/ss_test_P2_combined_results.sql` | `ss_test_P2_combined_results_unfiltered` and filtered `ss_test_P2_combined_results` | Joins assignments to P1, weekly pChurn, features, and paid invoices. Keeps qualifying original-subscription payments by payment date and finalizes the Repeat Stop-Save label using below-offer payment evidence to reconcile missing contact events. The filtered table applies the source-quality screen. |
| 5. Repeat-restart revenue | `src/pipeline/sql/ss_test_P3_revenue_analysis.sql` | `test_results_zone.ss_test_P3_revenue_analysis` | One row per original Repeat restarter. The same restart invoices and matched rates supply the revenue scenario, service period, stop-save rate flag, and dated restart contract and rate evidence. |
| 6. Usage features | `src/pipeline/sql/ss_test_P3_usages_features.sql` | `test_results_zone.ss_test_P3_usages_features` | P2 result enriched with market metadata, RFV model score/bin, favorite platform(s), and average engaged sessions per day in the trailing 90 days. This is the main input to the four primary analysis notebooks. |

In staging, all mutable outputs above are redirected to `gannett-datascience.stop_save_refactor_staging`. The external intervention table and selected-market reference remain read-only production inputs in both environments.

The price-point workbook export via `src/sql/price_point_raw_data.sql` retains its existing production input and batch-age filter. Its output is based on the workbook's population and follow-up rules. Use staging and Section 7 for the post-contact readout.

For a downstream-only staging refresh, the staging `stop_save_test_Bart` and `ss_test_P1_raw_ga_platform` objects can be views over the existing production inputs, with weekly source and GA coverage verified first. This setup uses the individual `p1`, `p2`, `revenue`, and `features` stages in order.

P2 source-quality screening:

- Under the experiment's business rules, a subscription with a recorded post-notice stop-save contact should pay an offered rate or even less if multi contact points. A subsequent qualifying payment equal to the full step-up price (`paid_target = 1`) indicates a disagreement between the contact and invoice sources.
- A voluntary permanent stop without a recorded contact, an involuntary permanent stop with a recorded contact, or a first contact dated after the original permanent stop is treated as a source disagreement (`conflict_tag = 'Yes'`). P1 exposes `first_contact_after_stop` so the audit can count that reason separately. A missing P1 match leaves the assignment without consumer-event coverage (`conflict_tag IS NULL`).
- The filtered P2 analysis table excludes affected records as potentially inaccurate. The readout uses those existing screens and the prepared P3 usage population. Each reporting view then applies its follow-up rule in Section 7.

Important workflow guardrails:

- pChurn source data and the requested intervention week must exist before dependent work runs;
- the GA table must contain every date needed for the 90-day window;
- P1 must be nonempty, and the P2 and P3 usage-feature outputs must include the requested week;
- filtered P2 rows cannot exceed unfiltered rows;
- repeat-restart revenue must have exactly one complete row for every eligible origin and no extra origins;
- the weekly source row count and average null percentage are compared with history, with a greater-than-10% deviation treated as a failure;
- staging row counts and schemas are compared with production after a full run.

GA catch-up appends dates after the current maximum through the requested end date. It does not repair an older internal gap automatically. Repeat-restarter revenue is prepared by `src/pipeline/sql/ss_test_P3_revenue_analysis.sql`.

The standalone query `src/pipeline/sql/ga_unique_pageviews.sql` summarizes GA4 page views, screen views, and video play clicks over an inclusive date window. It returns one row per anonymous ID and recorded site code with eligible activity and preserves null site codes. `unique_pageviews` counts distinct cleaned page paths. `content_share_of_pageviews` is the fraction of those paths with a valid Presto ID on at least one page view. All distinct content counts exclude blank IDs and the observed `'0'` placeholder.

Story and gallery shares divide the distinct IDs observed with each type by the distinct page-view IDs with any populated type. The unclassified share divides the distinct IDs with no populated type anywhere in the same anonymous-ID and site-code group by all distinct page-view IDs in that group. In the 2026-12-01 partition, 228 combinations of anonymous ID, site code, and content ID included both a `story` tag and a missing tag. The partition had zero IDs with conflicting populated types. Shares are null when their denominator is zero. `unique_screenview_content_items` and `unique_video_play_content_items` count distinct valid Presto IDs on screen-view and video-play-click events, respectively. For pre-inference use, end the date window before the inference date.

## 3. `examine_result.ipynb`

### Data and population

The current notebook executes `src/sql/price_point_detail_data.sql`, which reads the staging `ss_test_P3_usages_features` table and returns one row per subscription that passes the legacy batch-age flag. It includes both No Action and Contacted subscriptions and retains null, Saved, and voluntary-Stop outcomes, while excluding `churn_code = 2`. The top-level outcomes pool Regular Users and Gamers. Post-contact reporting uses the separate populations and follow-up windows in Section 7.

The detail query supplies assignment dates, cohort/treatment, start/step-up/stop-save prices, the P2-defined `start_price_group`, pChurn risk tier, market attributes, contact status/timing, Gamer type, standardized revenue, and payment count.

### What it does

Using `src/examine_result_helpers.py`, it calculates:

- overall contact, save, voluntary-churn, Gamer, revenue, and CNRC metrics;
- the same metrics by cohort and treatment;
- Three-Offer results by starting-price group and treatment;
- contacted-user results by Gamer type and treatment;
- market results for markets with at least 200 subscriptions, ordered by contact rate.

It displays bar charts for contact rate by cohort/treatment, Three-Offer churn rate by start-price/treatment, and CNRC by Gamer type/treatment. It writes the qualifying market summary to `src/notebooks/tables/examine_result/market_summary.csv`.

### Primary question

**Where do the experiment cohorts and treatments differ in contact behavior, retention, and standardized revenue efficiency, and in which price points, Gamer types, or markets are those differences concentrated?**

This is a scorecard and segmentation notebook. It does not calculate confidence intervals, balance diagnostics, or a formal treatment-effect estimate.

## 4. `EDA_complete_v3.ipynb`

### Data and population

The current notebook filters staging `ss_test_P3_usages_features` on the legacy batch-age flag and left-joins staging `ss_test_P3_revenue_analysis` by original subscription. It analyzes accounts that pass that flag first, then defines:

- No Action versus Contacted;
- Contacted Gamers versus Contacted Not Gamers/Regular Users;
- Repeat stop-saves versus Repeat restarters;
- Repeat stop-saves who paid lower versus did not pay lower;
- Repeat restarters on longer contracts, monthly contracts, or a restart stop-save rate;
- Contacted Not Gamers who were Saved versus voluntarily Stopped.

The five primary behavior metrics are `frequency`, `breadth`, `tenure`, `tt_cost`, and RFV `modelscore`. RFV bin, favorite platform, selected-market flags, and market are supporting categorical dimensions.

### What it does

The notebook:

- saves population counts and distribution/quality summaries;
- compares behavior metrics across each population branch using raw, 1st/99th-percentile-clipped, and median/IQR-standardized boxplots;
- drills into one Three-Offer starting-price segment and compares No Action with Contacted Not Gamers, then compares treatments within Contacted Not Gamers;
- fits a common behavioral reference on all Contacted Not Gamers;
- profiles Saved and voluntarily Stopped Not Gamers within contact-channel, contact-timing, cohort, and risk-tier segments;
- ranks Saved-minus-Stopped contrasts and provides descriptive treatment drill-downs for supported segments.

The detailed profiles require at least 20 accounts per outcome/segment. Treatment drill-downs require at least five accounts per outcome/treatment cell.

### Primary question

**What behavioral patterns distinguish No Action, regular contacted users, and the two Gamer branches—and, among regular contacted users, which engagement patterns most distinguish Saved from voluntarily Stopped subscriptions?**

The notebook is intended to explain population composition and behavior, not to estimate treatment effectiveness or a causal effect of behavior.

## 5. `contact_timing_acceptance_analysis.ipynb`

### Data and population

The notebook reads the staging P3 usage table and keeps only:

- subscriptions passing the legacy batch-age flag;
- Contacted users;
- Regular/Not Gamer users—neither Repeat restarters nor Repeat stop-saves;
- `churn_code` 0 or 1, so every row is classified as Saved or voluntarily Stopped.

The current code uses `accepted = 1` when `churn_code = 0`. Its outputs labeled “acceptance” measure retention to date. Timing here describes when first contact occurred relative to email and pricing. Section 7 uses days from first contact to measure follow-up.

### What it does

The active notebook cells:

- summarize population size, Saved proxy, standardized revenue, CNRC, and timing distribution by treatment and before/on-after-pricing timing;
- construct weekly, 30-day monthly, and business-oriented timing bands spanning email delivery through contacts after pricing;
- calculate the save rate with 95% Wilson intervals, revenue, and CNRC in each timing cell;
- plot Two-Offer treatments separately from Three-Offer treatments;
- repeat monthly timing views within cohort/start-price group and cohort/source-risk-tier combinations;
- save low-volume points but mark cells with fewer than 30 users as hollow/unstable;
- retain a broad before-pricing versus on/after-pricing summary.

### Primary question

**Among mature contacted Regular Users, how is the timing of first contact relative to the pricing email and effective date associated with the Saved proxy and CNRC, and does that observed pattern vary by treatment, cohort, start price, or pChurn risk tier?**

Contact timing is chosen by the user after assignment, so the notebook supports descriptive association only. Timing may proxy for urgency, channel, price sensitivity, or other unmeasured customer differences.

### Active versus archived modeling

Sections 4-6 contain commented-out code for point-biserial correlations, bootstrap intervals, spline logistic models, a treatment-by-timing likelihood-ratio test, adjusted weekly odds ratios, and a headline model table. Their old cell outputs and CSV files can remain visible even though the code is currently archived. Do not treat those modeled results as refreshed by a current notebook run unless the code is deliberately re-enabled, reviewed, and executed.

## 6. `contact_propensity_model.ipynb`

### Business question and decision point

The notebook asks whether signals available before the pricing email can rank mature subscriptions in starting-price group `5. <=19.99` by their likelihood of contacting after the planned increase. The operational idea is to identify possible "sleeping bear" users for whom the business may test no increase, a delayed increase, or a smaller increase.

The prediction is made from the inference-date feature snapshot, before the pricing email. The estimand is the probability of contact within a fixed number of days after the email, conditional on receiving the planned price increase. The primary prediction horizon is 90 days after email. The notebook also reports the cumulative timing of first contact among older batches.

### Population, label, and features

The training population reads staging `ss_test_P3_usages_features` and keeps one row per subscription with `is_two_payment_cycle_ago = 1`, the canonical `start_price_group = '5. <=19.99'`, and complete follow-up for the configured contact horizon. The notebook uses the `start_price_group` field from staging P3 for training and staging unfiltered P2 for the audit. Maturity establishes batch age. The fixed label horizon gives every training row the same opportunity to become a positive case.

The label is 1 when first call-center or online-cancel contact occurs from the email date through the configured horizon and 0 otherwise. A contact after the horizon remains 0 for that fixed-horizon target.

The feature allowlist contains only pre-contact fields: pChurn frequency, breadth, tenure, cost, and model score; RFV bin; trailing-90-day engaged sessions and favorite platform; start price, step-up price, and price-increase amount/percentage; and market attributes. Source risk tier and cohort are retained for diagnostic reporting but are not active predictors. Treatment, stop-save price, IDs, dates, contact channel/count/timing, repeat stop-save/restart behavior, churn outcomes, payments, and revenue are not predictors. Future `churn_code` is not used to define the modeling population; it is loaded only for a descriptive holdout diagnostic.

Feature enrichment is prioritized by expected incremental contact signal relative to likely data-engineering effort: (1) prior contact recency and frequency, (2) low-cost account fields already present in the intervention source such as e-bill, payment method, and product, (3) response to a previous price increase, and (4) pre-existing promotion, discount, and price-tenure context. Historical payment friction, recent account changes, and engagement trends remain optional ranks 5-7 only; they are retained as fallback ideas and are not expected to add much. The first enrichment being drafted is prior price-increase response. Its historical outcome window must end before the current inference date. Existing P1/P2 tables cannot recover repeat-notice history because their account-level uniqueness rules retain only one pricing-notice date, so `src/pipeline/sql/contact_propensity_prior_price_response_features.sql` reads the underlying consumer events directly. The initial draft links history on the same subscription ID; cross-subscription consumer linkage is a possible later extension if coverage is inadequate. Validation found that all 1,416,021 targeted pricing events have `DATE(event_timestamp)` equal to the event's `notice_date`, so the draft derives the normalized Friday campaign date from `event_timestamp`. Historical voluntary-stop response was dropped: only 2 of 59,941 eligible same-subscription prior-campaign links had a voluntary permanent stop within 90 days, making the feature unusably sparse for this population.

P3 inherits the filtered P2 population, which excludes some rows using post-contact full-target payment and contact/stop conflict fields. The notebook reports an audit against unfiltered P2 so this selection boundary remains visible. A future operational scoring dataset should reuse the same inference-date feature definitions without applying those post-contact filters.

### Modeling and evaluation

The notebook uses scikit-learn implementations rather than project-specific model code: a prevalence baseline, regularized logistic regression as the interpretable primary model, and histogram gradient boosting as a nonlinear challenger. The primary evaluation is a label-stratified random split with 60% of subscriptions for training, 20% for validation, and 20% for the untouched test set, using a fixed random seed. The active model retains the natural contact prevalence.

A sensitivity analysis uses `imbalanced-learn`'s `RandomUnderSampler` on the training partition only, retaining all contacts and three non-contacts per contact. It fits the same selected logistic specification and uses scikit-learn sigmoid calibration on the frozen undersampled model with the natural-prevalence validation set. After the December 4 weekly refresh, calibration brought the mean test prediction from 24.98% to 8.57% against 8.60% observed. Undersampling captured 56 top-decile contacts versus 55 for natural-prevalence logistic, with slightly weaker overall ranking and probability-loss metrics.

A parallel `RandomOverSampler` sensitivity retains all natural training rows and duplicates contacts to approximately the same 1:3 contact-to-non-contact ratio, then applies the same sigmoid calibration design. After the December 4 weekly refresh, calibration brought the mean test prediction from 24.78% to 8.56%. Oversampling slightly improved ranking and probability-loss metrics and captured 59 contacts in its top decile versus 55 for natural-prevalence logistic. The direction has varied across runs. Natural-prevalence training remains the active approach, with oversampling kept as a potential challenger.

Evaluation includes ROC-AUC, PR-AUC, log loss, Brier score, calibration by probability bin, propensity-decile lift, cumulative contact capture, diagnostics by pChurn tier, permutation importance, and logistic coefficients. After the December 4 weekly refresh, natural-prevalence logistic had holdout ROC-AUC of 0.556 and PR-AUC of 0.1029 against 8.60% prevalence. The top decile had an 11.04% contact rate (1.28× average) and captured 12.85% of test contacts. Histogram gradient boosting had better holdout metrics on this split (ROC-AUC 0.575, PR-AUC 0.1083), while logistic led on validation. The ranking signal remains too weak to support an individual-level price-withholding rule.

### Supporting a "not pricing" decision

Contact propensity is a screening tool, not a pricing-policy effect estimate. It identifies users likely to contact if they receive the increase, but it does not show what their churn or revenue would have been without the increase. Candidate selection should therefore combine contact propensity with existing pChurn risk, expected price increase, expected retained revenue, retention-offer cost, and service cost.

If stronger predictors identify a useful candidate segment, a prospective randomized test can compare standard pricing with a no-price, delayed-price, or reduced-price policy in that segment. Measure contact rate, voluntary churn, retained revenue, offer cost, and service cost over a predeclared horizon to estimate whether withholding the increase improves net retained revenue.

## 7. Post-contact reporting specification

### Population and cutoff

Use the prepared staging P3 usage population for qualifying contacts that occurred by the latest complete cutoff. Set `ANALYSIS_CUTOFF_DATE` to the last day jointly covered by the prepared contact, stop, restart, and invoice facts. Take the first qualifying contact as day zero. Keep the existing source-quality and involuntary-stop exclusions. A qualifying contact can occur before pricing takes effect.

Split Regular Users and Gamers using the final P2 labels from the prepared staging snapshot. Use that classification for every view in the run. A subscription classified as a Gamer on the strength of day-75 evidence contributes to the Gamer snapshot and is excluded from the Regular User landmarks, including day 30. Later evidence can change the classification in subsequent runs. Recent contacts have had less time to show Gamer behavior, so report these groups descriptively.

### Latest snapshot and fixed follow-up

| View | Eligible contacts | Outcome endpoint |
| --- | --- | --- |
| Latest snapshot | All qualifying contacts through the cutoff, with varying follow-up. | The common staging cutoff. |
| Day H, for H = 30, 60, 90, 180 | Regular Users whose first contact date plus H calendar days falls on or before the cutoff. Exactly H days qualifies. | First contact date plus H days for each subscription. |

Report all five views together by cohort and treatment for Regular Users, with Gamer outcomes reported separately in the latest snapshot. For each view, show volume, voluntary stops, save rate, standardized revenue, and CNRC. Volume is the count of eligible contacted subscriptions in the group. Save rate is the share retained through the endpoint, and CNRC divides eligible standardized revenue through that endpoint by the same volume. Eligibility depends on observable calendar follow-up, so subscriptions that stop early or have zero qualifying payments remain in the denominator for windows they reach. Show the four landmark counts alongside the latest snapshot counts in the readout's data-volume slide.

The slide 6 trend adds day 120 and day 150 under the same eligibility and endpoint rules. Report all six trend landmarks by first qualifying contact channel, cohort, and treatment for Regular Users. Split call center and online by the first contact even when a subscriber later uses both channels. Keep the original four landmarks in the volume and summary tables.

Use the snapshot for the broadest current view and label its measures “to date.” Use treatment comparisons within each landmark to compare equal follow-up, with the per-arm counts visible. Read the horizons together. Shorter horizons cover more recent contacts, and longer horizons show durability for contacts old enough to qualify. A difference across horizons can reflect both additional outcomes and a change in which subscriptions are eligible.

### Event and revenue boundaries

- Count voluntary stops from the first contact date through the endpoint, inclusive, using `perm_stop_date`. A same-date contact and stop is a day-zero stop under the prepared data's date-level convention.
- Include qualifying original-subscription payments strictly after first contact and on or after the price-effective date, through the endpoint. Keep the P2 rule that payment must precede `perm_stop_sys_date` when that date exists. A contact before the effective date still enters the denominator once it qualifies for the view.
- Use standardized revenue for CNRC and all revenue reporting. Sum `payment_history.paid_amount_standardized`, which floors each qualifying invoice at the assigned offer.
- Report dated repeat contacts, repeat restarts, below-offer payments, and P3 restart contract and rate evidence in the latest snapshot. The dated indicators can overlap. The final P2 labels define the reporting groups.
- Use email and price-effective dates to describe when customers chose to contact. The outcome windows start at contact.

### Current implementation and saved outputs

The rebuilt `experiment_event_time_analysis.ipynb` uses `src/sql/experiment_event_time_panel.sql` to produce the latest snapshot and Regular User landmarks. It writes cutoff-labeled `staging_*_post_contact` tables and charts under `src/notebooks/tables/experiment_event_time/` and `src/notebooks/charts/experiment_event_time/`. Its slide map uses the original December 18 template. The existing deck and older `d_price_effective` exports reflect the earlier pricing-based run.

The notebook uses dated P2 payments and event dates for cumulative outcomes. For restart contract and rate evidence it uses P3's matched invoices through the snapshot cutoff. P3 uses the service start date as the evidence date for a posted free restart invoice without a payment date.

### Voluntary-stop annual restart readout

Slide 12 uses a stop-based population. `experiment_voluntary_stop_restarts.sql` starts from staging P2 experiment assignments with a voluntary permanent stop after notice and by the cutoff. It includes stoppers without a qualifying contact, which sit outside the post-contact scorecard population. Match the first new subscription for the same consumer and site within 90 days of the original stop, through the cutoff. Use the first matched qualifying bill on that restart to identify 365–366 days of service. Track unknown billed terms and report a sensitivity for stops with a complete 90-day window. The readout assets contain cohort, treatment, first contact channel, exact starting-price, and exact price-path results.

Slide 13 uses the established post-contact snapshot. It counts subscriptions with both a dated repeat contact and a below-offer payment. Its one-bill recovery sensitivity multiplies this count by a stated assumed dollar recovery per bill. The calculation uses the same contact population at each assumption and is separate from observed standardized CNRC.

## 8. Working rules for future analysis

- Inspect the upstream SQL population and filters before changing a notebook result.
- Use `src/pipeline/run_prepare_data.py`; do not execute the six workflow SQL files directly for a refresh.
- Default to staging. Production writes require explicit approval and the production confirmation flags.
- Use standardized revenue for post-contact reporting. CNRC is standardized revenue per eligible contact.
- State the denominator and cutoff. Post-contact outcome reporting uses the latest snapshot and the 30-, 60-, 90-, and 180-day landmarks in Section 7. The legacy batch-age flag remains available for existing consumers, including the workbook export.
- Keep Regular User and Gamer outcome reporting separate. Apply the final P2 classification consistently within a run and show the eligible volumes at each horizon.
- Keep treatment comparisons separate by cohort unless there is a justified pooling strategy; Tiered does not exist in the Two-Offer Cohort.
- Do not interpret Gamer, channel, or contact-timing comparisons causally.
- Regenerate readout tables and charts from verified staging facts. Saved output records the cutoff and definitions of its last run.
- If experiment assignment mechanics, offer definitions, or randomization details are needed, obtain the external design artifact rather than inferring them from treatment labels.
