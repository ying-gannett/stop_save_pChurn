# pChurn-Assisted Stop & Save Project Knowledge Base

Last reviewed against the repository implementation: 2026-12-14.

This document is the project-level reference for future analysis. It describes what the current SQL and notebooks actually implement. When comments, saved notebook outputs, and executable code disagree, treat the current SQL and executable notebook cells as the source of truth, then document any intentional change here.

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
| Weekly assignment date | The external file date is normally truncated to Sunday. Five known file dates are explicitly remapped in `src/workflow_config.py`. |
| Email date | Defined in P2 as `inference_date + 5 days`, normally Friday. |
| Price fields | `currentrate` is the starting monthly price, `newrate` is the step-up/target price, and `stopsave` is the offered stop-save price. |
| Result primary key | `billing_account` and `id_subscrip` have a one-to-one relationship. This account/subscription identity is the unique identifier and primary key of the resulting data. |

`Control`, `Midpoint`, and `Tiered` are reliable data labels, but their precise customer-facing scripts or offer menus are not defined in this repository. Do not add those details without an external experiment-design source.

### What are we trying to learn?

The primary business question is whether the retention strategies—especially the pChurn-based Tiered strategy—improve retained-customer value relative to Control and Midpoint without creating excessive offer-seeking behavior or repeat-stop/restart loopholes.

The repository approaches that question through five related result families:

1. **Contact and retention:** What share contacts after the price notice, and among contacted users what share is Saved versus voluntarily Stopped?
2. **Revenue efficiency:** How much standardized post-contact revenue is generated per contacted subscription (CNRC), by cohort, treatment, starting price, risk tier, market, and behavior type?
3. **Offer-seeking and restart behavior:** Which users repeatedly contact through multiple channels, pay below the intended stop-save rate, stop and restart, or restart on a different contract/rate?
4. **Customer behavior and timing:** How do engagement profiles differ across populations, and how is first-contact timing associated with the Saved rate and CNRC?
5. **Contact propensity:** Among mature users in starting-price group `5. <=19.99`, which pre-contact usage, RFV, price, pChurn, and market signals predict contact after the pricing email, and can the ranking identify candidates for a prospective alternative-pricing test?

Most implemented analyses are descriptive; the contact-propensity notebook is predictive. Treatment assignment may support causal comparisons if the external design confirms randomization and balance, but this repository does not itself establish those assumptions. Contact timing, contact channel, Gamer status, and payment behavior are post-assignment outcomes and must not be interpreted as randomized treatments. Contact propensity predicts behavior under the observed price-increase policy; it does not estimate the causal effect of withholding a price increase.

### Common analysis definitions

| Term | Current code definition |
| --- | --- |
| Contacted | `contact_channels != 'No Action yet'`. Contact may be a call, an online-cancel event, or both. |
| First contact | The earliest call or online-cancel timestamp after the pricing notice, stored as `earliest_contact_date`. |
| Saved | A contacted subscription with `churn_code = 0`, meaning no permanent stop was found. This is a retention-based proxy, not a recorded offer-acceptance event. |
| Voluntary Stopped | `churn_code = 1`, derived from a voluntary permanent-stop event. |
| Involuntary/other Stopped | `churn_code = 2`; excluded from the current retention and revenue outcome analyses. The pre-email contact-propensity population is not filtered on future `churn_code`, because that outcome is unavailable at scoring time; it may be retained only as a post-model diagnostic. |
| No Action | No contact; if there is also no stop, `churn_code` is set to null rather than Saved. |
| Repeat stop-save | No rejoin plus contact through both channels or at least two contact points; P2 further labels whether the user paid below the stop-save price. |
| Repeat restarter | A voluntary stopper who saw an offer within 90 days of notice, stopped within 90 days of notice, and started a new subscription within 90 days of that stop. The restart is labeled intro or winback. |
| Gamer | Analytical umbrella for Repeat stop-save or Repeat restarter behavior. `Not Gamer`/`Regular User` means neither behavior. |
| Mature | `is_two_payment_cycle_ago = 1`. This is a **batch-age flag implemented as a global email-date cutoff**. The latest email batch containing at least one subscription with two distinct qualifying paid payment dates establishes the cutoff; that batch and every earlier batch are labeled mature. Because the price-effective date is approximately one month after the email and the payment cycle is monthly, two qualifying post-effective payment dates indicate that the batch is at least approximately two months old. Requiring only one such subscription is intentional: it establishes that enough time has passed for the batch, while users who stopped or did not retain are not expected to make two payments. The flag does not mean each included subscription paid twice. |
| `revenue_raw` | Sum of qualifying paid invoice amounts after first contact and on/after the price-effective date, ending before a permanent stop where applicable. |
| `revenue_single_saved` | The same qualifying revenue, but each invoice below the assigned stop-save price is raised to the stop-save price. It is a standardized “lower-rate gaming prevented” measure, not strictly actual collected revenue. |
| CNRC | In implemented notebooks, `SUM(revenue_single_saved) / contacted subscriptions`. In the contact-timing notebook all rows are contacted, so the denominator is distinct subscriptions in the timing cell. |
| Starting-price group | Derived once in P2 from numeric `start_price`: `<=4.99`, `<=9.99`, `<=14.99`, `<=16.99`, `<=19.99`, and `>19.99 or null`. All downstream analyses consume this `start_price_group` field. |

### How to examine the experiment result

Use the analyses in this order:

1. Refresh and validate the preparation pipeline in staging, compare it with production, and promote only with explicit production approval.
2. Run `examine_result.ipynb` for the top-level treatment, cohort, price-point, Gamer, and market scorecard.
3. Use `EDA_complete_v3.ipynb` to understand population mix and behavioral differences that may explain aggregate performance.
4. Use `contact_timing_acceptance_analysis.ipynb` to describe the association between first-contact timing, the Saved proxy, and CNRC.
5. Use `contact_propensity_model.ipynb` to evaluate pre-contact signals, holdout probability calibration, and lift for mature users in starting-price group `5. <=19.99`.
6. Use `experiment_event_time_analysis.ipynb` to see how outcomes accumulate after the pricing email and after first contact, with complete follow-up at the chosen horizon.
7. Read results with denominators and population filters visible. Start with cohort-by-treatment comparisons, then examine price, pChurn risk tier, market, contact channel/timing, and Gamer segments.
8. Treat saved CSVs, charts, and notebook cell outputs as snapshots. Re-run the relevant notebook after a production data refresh before quoting a result.

The four mature-analysis notebooks hard-code production result tables. The event-time notebook can read the production or staging tables through the workflow environment mapping.

## 2. Prepare-data skill and data lineage

### What the skill does

The repository-local skill at `.agent/skills/prepare-data/SKILL.md` is an operating procedure for an agent; the actual work is performed by `src/run_prepare_data.py`. The skill ensures that preparation uses one guarded entry point, runs stages in dependency order, defaults to an isolated staging dataset, stops after a validation failure, and requires explicit approval plus `--environment production --confirm-production` for production writes.

Run a full staging refresh with any date in the target week:

```bash
uv run python src/run_prepare_data.py --run-date YYYY-MM-DD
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
| 1. Weekly source | `src/sql/stop_save_source.sql` | `test_activation_zone.stop_save_test_Bart` | Sunday-partitioned pChurn population: inference date, billing account, subscription, risk tier, and publication/market for the participating-market allowlist. |
| 2. GA platform | `src/sql/ss_test_P1_raw_ga_platform.sql` | `test_activation_zone.ss_test_P1_raw_ga_platform` | Daily engaged-session counts by event date, anonymous ID, site code, and platform. Used for the trailing 90-day platform/session features. |
| 3. P1 events | `src/sql/ss_test_P1_gcp_events.sql` | `test_results_zone.ss_test_P1_gcp_events` | One experiment event record per targeted subscription/account after consolidating pricing targets, calls, online-cancel contacts, permanent stops, and starts. Derives contact channel/count/timing, Saved/Stopped status, conflicts, repeat stop-saves, and repeat restarts. |
| 4. P2 combined result | `src/sql/ss_test_P2_combined_results.sql` | `ss_test_P2_combined_results_unfiltered` and filtered `ss_test_P2_combined_results` | Joins the external assignments to P1, weekly pChurn and source features, plus paid invoices. Adds cohort/treatment, prices and the canonical starting-price group, risk tier, frequency/breadth/tenure/cost, actual and standardized revenue, payment behavior, Gamer labels, and the mature cutoff flag. |
| 5. Repeat-restart revenue | `src/sql/ss_test_P3_revenue_analysis.sql` | `test_results_zone.ss_test_P3_revenue_analysis` | One row per original Repeat restarter. Compares actual paid restart-invoice value with a fixed-original-stop-save-price scenario and labels first service period plus whether a restart stop-save rate was applied. This is a scenario analysis, not a causal estimate. |
| 6. Usage features | `src/sql/ss_test_P3_usages_features.sql` | `test_results_zone.ss_test_P3_usages_features` | P2 result enriched with market metadata, RFV model score/bin, favorite platform(s), and average engaged sessions per day in the trailing 90 days. This is the main input to the four primary analysis notebooks. |

In staging, all mutable outputs above are redirected to `gannett-datascience.stop_save_refactor_staging`. The external intervention table and selected-market reference remain read-only production inputs in both environments.

P2 source-quality screening:

- Under the experiment's business rules, a subscription with a recorded post-notice stop-save contact should pay an offered rate. A subsequent qualifying payment equal to the full step-up price (`paid_target = 1`) indicates a disagreement between the contact and invoice sources.
- A voluntary permanent stop without a recorded contact, or an involuntary permanent stop with a recorded contact, is also treated as a source disagreement (`conflict_tag = 'Yes'`). A missing P1 match leaves the assignment without consumer-event coverage (`conflict_tag IS NULL`).
- Gannett cannot currently resolve these source discrepancies. The filtered P2 analysis table excludes the affected records as potentially inaccurate. This workaround is appropriate while exclusions remain a small share. Use unfiltered P2 to reconcile and monitor exclusion counts and shares by email batch, cohort, and treatment.
- The screening uses the available source history, which can include evidence recorded after an early event-time landmark. Use a single screened population across each descriptive curve and disclose this selection boundary.
- Maturity is applied separately by the notebooks or detail SQL.

Important workflow guardrails:

- pChurn source data and the requested intervention week must exist before dependent work runs;
- the GA table must contain every date needed for the 90-day window;
- P1 must be nonempty, and the P2 and P3 usage-feature outputs must include the requested week;
- filtered P2 rows cannot exceed unfiltered rows;
- repeat-restart revenue must have exactly one complete row for every eligible origin and no extra origins;
- the weekly source row count and average null percentage are compared with history, with a greater-than-10% deviation treated as a failure;
- staging row counts and schemas are compared with production after a full run.

GA catch-up appends dates after the current maximum through the requested end date. It does not repair an older internal gap automatically. Repeat-restarter revenue is prepared by `src/sql/ss_test_P3_revenue_analysis.sql`.

The standalone query `src/sql/ga_unique_pageviews.sql` summarizes GA4 page views, screen views, and video play clicks over an inclusive date window. It returns one row per anonymous ID and recorded site code with eligible activity and preserves null site codes. `unique_pageviews` counts distinct cleaned page paths. `content_share_of_pageviews` is the fraction of those paths with a valid Presto ID on at least one page view. All distinct content counts exclude blank IDs and the observed `'0'` placeholder.

Story and gallery shares divide the distinct IDs observed with each type by the distinct page-view IDs with any populated type. The unclassified share divides the distinct IDs with no populated type anywhere in the same anonymous-ID and site-code group by all distinct page-view IDs in that group. In the 2026-12-01 partition, 228 combinations of anonymous ID, site code, and content ID included both a `story` tag and a missing tag. The partition had zero IDs with conflicting populated types. Shares are null when their denominator is zero. `unique_screenview_content_items` and `unique_video_play_content_items` count distinct valid Presto IDs on screen-view and video-play-click events, respectively. For pre-inference use, end the date window before the inference date.

## 3. `examine_result.ipynb`

### Data and population

The notebook executes `src/sql/price_point_detail_data.sql`, which reads `test_results_zone.ss_test_P3_usages_features` and returns one row per mature subscription. It includes both No Action and Contacted subscriptions and retains null, Saved, and voluntary-Stop outcomes, while excluding `churn_code = 2`.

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

The notebook reads mature rows from `test_results_zone.ss_test_P3_usages_features` and left-joins `test_results_zone.ss_test_P3_revenue_analysis` by original subscription. It analyzes all mature accounts first, then defines:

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

The notebook reads the production P3 usage table and keeps only:

- mature subscriptions;
- Contacted users;
- Regular/Not Gamer users—neither Repeat restarters nor Repeat stop-saves;
- `churn_code` 0 or 1, so every row is classified as Saved or voluntarily Stopped.

It defines `accepted = 1` when `churn_code = 0`. This is explicitly a retention proxy, not a recorded acceptance event. Timing is the day difference between first contact and both the email date and pricing-effective date.

### What it does

The active notebook cells:

- summarize population size, Saved proxy, standardized revenue, CNRC, and timing distribution by treatment and before/on-after-pricing timing;
- construct weekly, 30-day monthly, and business-oriented timing bands spanning email delivery through contacts after pricing;
- calculate acceptance rate with 95% Wilson intervals, revenue, and CNRC in each timing cell;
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

The prediction is made from the inference-date feature snapshot, before the pricing email. The estimand is the probability of contact within a fixed number of days after the email, conditional on receiving the planned price increase. The primary horizon is 90 days: the production timing curve showed substantial contact after day 60, and 90 days aligns with the existing P1 contact window. The notebook still reports the cumulative timing of first contact among older batches so this boundary remains visible.

### Population, label, and features

The training population reads `test_results_zone.ss_test_P3_usages_features` and keeps one row per subscription with `is_two_payment_cycle_ago = 1`, the canonical `start_price_group = '5. <=19.99'`, and complete follow-up for the configured contact horizon. The notebook uses the `start_price_group` field from P3 for training and from unfiltered P2 for the audit. Maturity establishes batch age. The fixed label horizon gives every training row the same opportunity to become a positive case.

The label is 1 when first call-center or online-cancel contact occurs from the email date through the configured horizon and 0 otherwise. A contact after the horizon remains 0 for that fixed-horizon target.

The feature allowlist contains only pre-contact fields: pChurn frequency, breadth, tenure, cost, and model score; RFV bin; trailing-90-day engaged sessions and favorite platform; start price, step-up price, and price-increase amount/percentage; and market attributes. Source risk tier and cohort are retained for diagnostic reporting but are not active predictors. Treatment, stop-save price, IDs, dates, contact channel/count/timing, repeat stop-save/restart behavior, churn outcomes, payments, and revenue are not predictors. Future `churn_code` is not used to define the modeling population; it is loaded only for a descriptive holdout diagnostic.

Feature enrichment is prioritized by expected incremental contact signal relative to likely data-engineering effort: (1) prior contact recency and frequency, (2) low-cost account fields already present in the intervention source such as e-bill, payment method, and product, (3) response to a previous price increase, and (4) pre-existing promotion, discount, and price-tenure context. Historical payment friction, recent account changes, and engagement trends remain optional ranks 5-7 only; they are retained as fallback ideas and are not expected to add much. The first enrichment being drafted is prior price-increase response. Its historical outcome window must end before the current inference date. Existing P1/P2 tables cannot recover repeat-notice history because their account-level uniqueness rules retain only one pricing-notice date, so `src/sql/contact_propensity_prior_price_response_features.sql` reads the underlying consumer events directly. The initial draft links history on the same subscription ID; cross-subscription consumer linkage is a possible later extension if coverage is inadequate. Validation found that all 1,416,021 targeted pricing events have `DATE(event_timestamp)` equal to the event's `notice_date`, so the draft derives the normalized Friday campaign date from `event_timestamp`. Historical voluntary-stop response was dropped: only 2 of 59,941 eligible same-subscription prior-campaign links had a voluntary permanent stop within 90 days, making the feature unusably sparse for this population.

P3 inherits the filtered P2 population, which excludes some rows using post-contact full-target payment and contact/stop conflict fields. The notebook reports an audit against unfiltered P2 so this selection boundary remains visible. A future operational scoring dataset should reuse the same inference-date feature definitions without applying those post-contact filters.

### Modeling and evaluation

The notebook uses scikit-learn implementations rather than project-specific model code: a prevalence baseline, regularized logistic regression as the interpretable primary model, and histogram gradient boosting as a nonlinear challenger. The primary evaluation is a label-stratified random split with 60% of subscriptions for training, 20% for validation, and 20% for the untouched test set, using a fixed random seed. The active model retains the natural contact prevalence.

A sensitivity analysis uses `imbalanced-learn`'s `RandomUnderSampler` on the training partition only, retaining all contacts and three non-contacts per contact. It fits the same selected logistic specification and uses scikit-learn sigmoid calibration on the frozen undersampled model with the natural-prevalence validation set. After the December 4 weekly refresh, calibration brought the mean test prediction from 24.98% to 8.57% against 8.60% observed. Undersampling captured 56 top-decile contacts versus 55 for natural-prevalence logistic, with slightly weaker overall ranking and probability-loss metrics.

A parallel `RandomOverSampler` sensitivity retains all natural training rows and duplicates contacts to approximately the same 1:3 contact-to-non-contact ratio, then applies the same sigmoid calibration design. After the December 4 weekly refresh, calibration brought the mean test prediction from 24.78% to 8.56%. Oversampling slightly improved ranking and probability-loss metrics and captured 59 contacts in its top decile versus 55 for natural-prevalence logistic. The direction has varied across runs. Natural-prevalence training remains the active approach, with oversampling kept as a potential challenger.

Evaluation includes ROC-AUC, PR-AUC, log loss, Brier score, calibration by probability bin, propensity-decile lift, cumulative contact capture, diagnostics by pChurn tier, permutation importance, and logistic coefficients. After the December 4 weekly refresh, natural-prevalence logistic had holdout ROC-AUC of 0.556 and PR-AUC of 0.1029 against 8.60% prevalence. The top decile had an 11.04% contact rate (1.28× average) and captured 12.85% of test contacts. Histogram gradient boosting had better holdout metrics on this split (ROC-AUC 0.575, PR-AUC 0.1083), while logistic led on validation. The ranking signal remains too weak to support an individual-level price-withholding rule.

### Supporting a "not pricing" decision

Contact propensity is a screening tool, not a pricing-policy effect estimate. It identifies users likely to contact if they receive the increase, but it does not show what their churn or revenue would have been without the increase. Candidate selection should therefore combine contact propensity with existing pChurn risk, expected price increase, expected retained revenue, retention-offer cost, and service cost.

If stronger predictors identify a useful candidate segment, a prospective randomized test can compare standard pricing with a no-price, delayed-price, or reduced-price policy in that segment. Measure contact rate, voluntary churn, retained revenue, offer cost, and service cost over a predeclared horizon to estimate whether withholding the increase improves net retained revenue.

## 7. `experiment_event_time_analysis.ipynb`

### Population and follow-up

Set `ANALYSIS_CUTOFF_DATE` to the last complete day for consumer events and paid invoices, covered by the prepared P2 snapshot. `experiment_event_time_panel.sql` reads filtered P2 and left-joins P3 usage and market attributes. Subscriptions with missing enrichment remain in the overall population. The email view uses the same subscriptions at every elapsed day and defaults to batches with 180 days of complete follow-up. The post-contact view defaults to 90 days and holds the set of first contacts fixed across that curve. It includes contacts occurring within the email horizon with sufficient follow-up after contact. The two-payment maturity flag continues to define the separate mature snapshot.

The audit query reads unfiltered P2 and reports the source-quality exclusions for the identical email batches by cohort and treatment. The panel uses that screen from the prepared P2 snapshot at every landmark. Later source evidence can therefore affect which subscriptions appear at early landmarks. These estimates describe the screened population. The volume of excluded records and any concentration by batch or arm belong alongside the results.

### Event and revenue definitions

- Day zero is the P2 email date or the first qualifying contact date, depending on the clock. The panel reconstructs contact dates from P1's call and digital online-cancel sources, counting contacts from the email date through the original subscription's permanent-stop day, inclusive. It uses P1's `perm_stop_date` for stop outcomes and preserves `perm_stop_sys_date` for the qualifying invoice cutoff. The original P2 quality rules and the chronological event rules serve different purposes. For example, a contact recorded only after a stop can satisfy P2's coverage rule and is outside the panel's contact window.
- Voluntary-stop incidence uses all screened subscriptions. Nonconflicting involuntary stops remain in the population and end the opportunity for a future first contact or voluntary stop on the original subscription. Weekly rates use the population at risk at each week's start. The email-day events enter the cumulative curve on day zero. The 80%, 90%, and 95% event milestones describe the timing of events observed through the selected maximum horizon.
- A contacted subscription without a stop through the landmark is classified as retained through that day. For time after contact, all entrants have equal post-contact follow-up and the scorecard shows voluntary stops, retention, offer seeking and CNRC. First-contact timing groups describe observed associations.
- Repeat contact starts with a second distinct contact, including two channels. A lower payment starts with the first qualifying invoice below the offer price. A repeat restarter keeps the 90-day contact and stop windows after notice and the 90-day restart window after stop, and is observed when the restart has occurred. A rejoin can remove someone from the repeat-stop-save state. The mutually exclusive summary gives priority to a qualifying restart, then a lower payment, then a repeat contact without a rejoin by that landmark.
- Original-subscription CNRC accumulates the P2-standardized invoice values by dated payment and divides by subscriptions contacted through the landmark. The corresponding raw measure uses recorded qualifying paid invoice amounts. Restart contract and stop-save rate profiles are based on qualifying dated restart invoices observed by the landmark. The first paid restart contract follows payment order. The P3 repeat-restart revenue scenario remains a separate analysis.

### Outputs and interpretation

The notebook writes aggregate CSVs and charts under `src/notebooks/tables/experiment_event_time/` and `src/notebooks/charts/experiment_event_time/`, in a folder labeled with the environment, cutoff and horizons. It includes cohort-by-treatment curves, weekly denominators, landmark scorecards by price, risk, market, channel and offer-seeking status, post-contact results by first-contact timing, and inference-date feature profiles of users in each landmark state. The profiles track changes in population composition. Measuring changes in engagement itself would require dated post-email usage.

This is a read-only analysis of existing BigQuery inputs. It can use prepared staging tables or read production, and it adds no weekly materialization stage.

## 8. Working rules for future analysis

- Inspect the upstream SQL population and filters before changing a notebook result.
- Use `src/run_prepare_data.py`; do not execute the six workflow SQL files directly for a refresh.
- Default to staging. Production writes require explicit approval and the production confirmation flags.
- Treat `revenue_single_saved` as a standardized scenario metric and `revenue_raw`/P3 paid-invoice value as closer to observed paid value; name the chosen measure in every result.
- Always state whether the denominator is all assigned subscriptions, Contacted subscriptions, or Contacted Regular Users.
- Always state whether the population is mature and remember that maturity is a batch-age cutoff, not an individual retention or two-payment requirement. Maturity establishes a minimum batch age but does not give every mature batch the same observation window; use a fixed outcome horizon when equal follow-up is required for a predictive target.
- Keep treatment comparisons separate by cohort unless there is a justified pooling strategy; Tiered does not exist in the Two-Offer Cohort.
- Do not interpret Gamer, channel, or contact-timing comparisons causally.
- Regenerate tables and charts after the relevant production refresh; existing notebook outputs are evidence of the last execution, not a live result.
- If experiment assignment mechanics, offer definitions, or randomization details are needed, obtain the external design artifact rather than inferring them from treatment labels.
