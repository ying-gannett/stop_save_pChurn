# pChurn-Assisted Stop & Save Project Knowledge Base

Last reviewed against the repository implementation: 2026-12-28.

This document records the agreed reporting definitions and the current implementation. Section 3 describes the analysis workflow (extracts → notebooks → outputs), Section 4 specifies the post-contact readout definitions, Section 6 records the December 18, 2026 readout, and Section 8 describes the segment scan and its pivot workbook. Use executable SQL and notebook cells to determine how each saved output was produced.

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
| Post-contact follow-up | The latest snapshot includes all qualifying contacts through the staging cutoff. A Regular User qualifies for day H once at least H days have elapsed since first contact, with H set to 30, 60, 90, or 180. Each day-H group is a different set of contacts (Section 4). |
| Legacy batch-age flag | For `is_two_payment_cycle_ago = 1`, the latest email batch with a subscription that has two distinct qualifying paid payment dates establishes the cutoff. That batch and earlier batches qualify. The flag is still used by the contact-timing, contact-propensity and exploratory notebooks and by the price-point workbook. Section 4 defines eligibility for post-contact reporting. |
| `revenue_single_saved` | Standardized qualifying paid revenue. Each invoice below the assigned stop-save price is raised to the stop-save price. |
| CNRC | Sum of qualifying standardized revenue through the reporting endpoint divided by all eligible contacted subscriptions in the same cohort, treatment, and Gamer group. Include subscriptions with zero qualifying payments in the denominator. |
| Starting-price group | Derived once in P2 from numeric `start_price`: `<=4.99`, `<=9.99`, `<=14.99`, `<=16.99`, `<=19.99`, and `>19.99 or null`. All downstream analyses consume this `start_price_group` field. |

### How to examine the experiment result

1. Use verified staging facts for the post-contact readout. Set the cutoff to the latest complete day for contacts, stops, restarts, and paid invoices.
2. Report the latest snapshot and the four Regular User landmarks together, with the volume and outcome denominator displayed for each cohort and treatment. Show Gamer outcomes separately in the latest snapshot.
3. Use the same reporting definitions when drilling into starting price, pChurn tier, market, contact channel, contact timing, or other segments.
4. Pull a new extract for the cutoff and rerun the notebooks (Section 3) rather than reusing saved outputs from an earlier cutoff.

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
| 6. Usage features | `src/pipeline/sql/ss_test_P3_usages_features.sql` | `test_results_zone.ss_test_P3_usages_features` | P2 result enriched with market metadata, RFV model score/bin, favorite platform(s), and average engaged sessions per day in the trailing 90 days. Joined into the `subscriptions` analysis extract (Section 3). |

In staging, all mutable outputs above are redirected to `gannett-datascience.stop_save_refactor_staging`. The external intervention table and selected-market reference remain read-only production inputs in both environments.

The price-point Excel workbooks in `src/workbooks/` were fed by a query that rebuilt the Looker Studio "Price point distribution" export (`src/extract/sql/price_point_raw_data.sql`, kept for the legacy chain), refreshed with `src/refresh_price_point_raw_data.py`. That export pools Gamers with Regular Users, keeps every "Contacted both ways" contact rather than call-center-first contacts, and sums revenue over no fixed window, so its numbers do not match the readout definitions. The workbook has since been rebuilt on the analysis extracts as `segment_scan_pivots.xlsx` (Section 8).

For a downstream-only staging refresh, the staging `stop_save_test_Bart` and `ss_test_P1_raw_ga_platform` objects can be views over the existing production inputs, with weekly source and GA coverage verified first. This setup uses the individual `p1`, `p2`, `revenue`, and `features` stages in order.

P2 source-quality screening:

- Under the experiment's business rules, a subscription with a recorded post-notice stop-save contact should pay an offered rate or even less if multi contact points. A subsequent qualifying payment equal to the full step-up price (`paid_target = 1`) indicates a disagreement between the contact and invoice sources.
- A voluntary permanent stop without a recorded contact, an involuntary permanent stop with a recorded contact, or a first contact dated after the original permanent stop is treated as a source disagreement (`conflict_tag = 'Yes'`). P1 exposes `first_contact_after_stop` so the audit can count that reason separately. A missing P1 match leaves the assignment without consumer-event coverage (`conflict_tag IS NULL`).
- The filtered P2 analysis table excludes affected records as potentially inaccurate. The readout uses those existing screens and the prepared P3 usage population. Each reporting view then applies its follow-up rule in Section 4.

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

## 3. Analysis workflow: extracts → notebooks → outputs

### How a refresh works

1. Refresh the staging tables with the prepare-data skill (Section 2).
2. Pull the analysis extracts for a cutoff:

   ```bash
   uv run python -m src.extract --cutoff YYYY-MM-DD --dry-run   # bytes each query would scan
   uv run python -m src.extract --cutoff YYYY-MM-DD
   ```

   The script always dry-runs first and stops if any query would scan more than 1 TB. It reads staging by default (`--environment production` reads production) and writes `data/extracts/<cutoff>/<name>.parquet` plus `manifest.json` (rows, bytes scanned, pull time, query fingerprint). `data/` is not committed. The December 6, 2026 pull scanned about 15 GB, almost all in `voluntary_stops`.
3. Set `CUTOFF` at the top of each notebook and run all cells. Notebooks read only the parquet files; none query BigQuery.
4. Each notebook writes tables and charts to `outputs/<cutoff>/<notebook>/{tables,charts}/` (committed). `deliverables/readout_map.md` maps readout slides to notebook sections and output files.
5. After `06_segment_scan`, rebuild the pivot workbook: `uv run python src/workbooks/build_segment_pivots.py --cutoff YYYY-MM-DD` (Section 8).

### Analysis extracts (`src/extract/`)

The queries are in `src/extract/sql/`; `src/extract/__main__.py` pulls them (`uv run python -m src.extract`).

Each query returns one row per unit with no aggregation, takes `@analysis_cutoff_date`, and is rendered with the workflow table tokens (`src/pipeline/data_processing.load_and_render_sql`).

| Extract | One row per | Source | Notes |
| --- | --- | --- | --- |
| `subscriptions.sql` | assigned subscription, contacted or not (`email_date` ≤ cutoff) | P2 unfiltered + P3 usage features | Not filtered. Flags carry the business rules: `in_p2_filtered` (readout population; P3 features exist only for these rows), `user_group` (Regular User / Gamer), `first_contact_channel` (Call center = called, or called first when both ways; Online; No contact). Event dates are kept as recorded; notebooks censor them at the cutoff. `src_risk_tier` is `-` where missing (Two-Offer). 43 assigned rows have no subscription ID (no P1 match); none are in the readout population. |
| `payments.sql` | subscription × payment date, through the cutoff | P2 `payment_history` | Raw and standardized amounts. Only contacted subscriptions have rows (payments count after first contact, on/after price effective, before the stop was created). |
| `repeat_restart_invoices.sql` | repeat restarter × paid restart invoice | P3 revenue table | Origin-level columns repeat on every invoice row; an origin with no paid invoice has one row with `invoice_order` null. Invoices observed after the cutoff are dropped. |
| `voluntary_stops.sql` | voluntary stop after the pricing notice, through the cutoff | P2 unfiltered + consumer events + invoices | Includes stoppers without a qualifying contact. Restart = first new subscription for the same consumer and site within 90 days; `first_term_days` = service period of the first paid restart bill (365–366 = annual). |

Pipeline draft queries that no notebook runs (`contact_propensity_prior_price_response_features.sql`, `ga_unique_pageviews.sql`) live in `src/pipeline/sql/`. `src/extract/sql/price_point_detail_data.sql` (for `examine_result.ipynb`) and `price_point_raw_data.sql` (for `src/refresh_price_point_raw_data.py`) remain only for the legacy workbook chain (Section 5); `src.extract` does not pull them.

### Shared definitions (`src/analysis/`)

- `populations.py`: `load_extracts(cutoff)`; `qualifying_contacts` (P2-filtered, first contact by the cutoff, `churn_code` 0 or 1; adds `days_followed` and `stop_day`, a stop on the contact date being day 0); `regular_users`; treatment/tier order and colors; the price-path groups used for projections (`PRICE_PATH_GROUPS`, `in_price_path_group`).
- `metrics.py`: outcomes at day H after first contact (`at_day`, `landmarks`), payment days, and `scorecard` (contacts, stops, save rate, CNRC, revenue per retained). The readout rules are written at the top of the file.
- `projection.py`: retention-curve projection of CNRC to a later day, its backtest, and the summary (Section 4).
- `eda_helpers.py`: plotting and profiling helpers for the exploratory and contact-timing notebooks.

### Notebooks (`src/notebooks/`)

| Notebook | Question | Readout slides |
| --- | --- | --- |
| `01_experiment_results` | Who was saved and what they paid, by arm, for Regular Users after first contact: volume, head-to-head CNRC with intervals, channel results, retention durability, same-customer trend, day-30 results by contact month, Gamer snapshot | 2, 4–6, 25, 26, 30 |
| `02_opportunities` | Where the test shows room to beat Control: step-down ladder, time-aware offers, online save flow, repeat offer-seekers, restarts and annual plans, engagement, contact population, payment completeness, opportunity sizes | 2, 7, 8, 17–20, 24, 32, 35–43 |
| `03_pchurn_tiers_and_price_paths` | Results by pChurn tier and price path, low-risk caller profile, projected 180-day CNRC by tier with backtests, same-customer tier trends | 9–16, 27–29, 31, 33, 34 |
| `04_contact_timing` | How first-contact timing relative to email and pricing is associated with the Saved proxy and CNRC (Section 5) | 8 (supporting check) |
| `05_contact_propensity` | Whether pre-email signals rank contact likelihood in start-price group `5. <=19.99` (Section 5) | — |
| `06_segment_scan` | Beyond the readout's two price paths, which segments (cohort × channel × price path × pChurn tier) show Midpoint or Tiered ahead of Control, by how much, and how strongly the lead can be called a win (Section 8) | Extends 13–16 |
| `exploratory/EDA_complete_v3` | Behavioral patterns across No Action, Regular Users and Gamer branches (Section 5) | — |

Each notebook ends with a findings cell generated from its tables, so the stated numbers follow the data when the cutoff changes.

### Output conventions

- Tables in which each day H is a different group of contacts end in `_landmark_groups` and carry an `eligible_group` column naming who is in each row. Do not chart them as a trend.
- Same-customer trends (`*same_customers*`) follow one fixed group across days and are the only over-time charts.
- Projected values always come with the share of revenue that is projected and a backtest table.
- Labels with a dollar sign must escape `$` in matplotlib text (`\$`), or text between two `$` is drawn as math.

## 4. Post-contact reporting specification

### Population and cutoff

Use the prepared staging P3 usage population (`in_p2_filtered`) for qualifying contacts that occurred by the latest complete cutoff. Set the cutoff to the last day jointly covered by the prepared contact, stop, restart, and invoice facts. Take the first qualifying contact as day zero. Keep the existing source-quality and involuntary-stop exclusions. A qualifying contact can occur before pricing takes effect.

Split Regular Users and Gamers using the final P2 labels from the prepared staging snapshot. Use that classification for every view in the run. A subscription classified as a Gamer on the strength of day-75 evidence contributes to the Gamer snapshot and is excluded from the Regular User landmarks, including day 30. Later evidence can change the classification in subsequent runs. Recent contacts have had less time to show Gamer behavior, so report these groups descriptively. Regular contacts are clean single contacts in one channel: a label check found no Regular User with contacts through both channels, a below-offer bill, or a rejoin.

### Latest snapshot and fixed follow-up

| View | Eligible contacts | Outcome endpoint |
| --- | --- | --- |
| Latest snapshot | All qualifying contacts through the cutoff, with varying follow-up. | The common staging cutoff. |
| Day H, for H = 30, 60, 90, 180 | Regular Users whose first contact date plus H calendar days falls on or before the cutoff. Exactly H days qualifies. | First contact date plus H days for each subscription. |

Report all five views together by cohort and treatment for Regular Users, with Gamer outcomes reported separately in the latest snapshot. For each view, show volume, voluntary stops, save rate, standardized revenue, and CNRC. Volume is the count of eligible contacted subscriptions in the group. Save rate is the share retained through the endpoint, and CNRC divides eligible standardized revenue through that endpoint by the same volume. Subscriptions that stop early or have zero qualifying payments remain in the denominator for windows they reach. Channel splits use the first qualifying contact even when a subscriber later uses both channels; days 120 and 150 follow the same rules.

**Landmarks are not a trend.** Each day-H view is a different group: day 30 includes contacts from April to November, while day 180 includes only April to early June contacts. A line through the landmarks mixes time since contact with who was contacted when; because call-center saves fell for contacts from August on (Section 6), the call-center landmark save rate even appears to rise with H, which cannot happen for one group. For change over time, follow one fixed group: Regular Users with 180+ days evaluated at day 0 to 180 (save rate can only stay flat or fall, CNRC can only grow).

### Event and revenue boundaries

- Count voluntary stops from the first contact date through the endpoint, inclusive, using `perm_stop_date`. A same-date contact and stop is a day-zero stop under the prepared data's date-level convention.
- Include qualifying original-subscription payments strictly after first contact and on or after the price-effective date, through the endpoint. Keep the P2 rule that payment must precede `perm_stop_sys_date` when that date exists. A contact before the effective date still enters the denominator once it qualifies for the view.
- Use standardized revenue for CNRC (`paid_amount_standardized`, which floors each qualifying invoice at the assigned offer). Flooring overstates arms with many below-offer payments; for repeat offer-seekers report raw payments alongside (Section 6).
- Restart revenue is not part of CNRC; repeat restarters count $0 after their stop, which understates arms with more restarts.
- Report dated repeat contacts, repeat restarts, below-offer payments, and P3 restart contract and rate evidence in the latest snapshot. The dated indicators can overlap. The final P2 labels define the reporting groups.
- Use email and price-effective dates to describe when customers chose to contact. The outcome windows start at contact.

### Retention-curve projection of CNRC

Used for contacts not yet followed to the target day H (call-center-first Three-Offer Regular contacts with at least 30 days, `src/analysis/projection.py`):

- revenue through each contact's observed days F is kept; a contact that stopped by day F adds nothing more;
- a contact still retained adds the bills still due by day H: remaining monthly bills (from day F, or from the price-effective date if later, to day H; 30.44 days per bill) × monthly amount (latest standardized payment by day F, else the assigned offer price) × (1 + S(H)/S(F)) / 2;
- S(d) is the share still retained at day d among contacts followed at least 180 days, same arm and pChurn tier, all price paths (arm-level curve where a tier has fewer than 30 such contacts). Past day 180 the curve continues at each arm's average daily stop rate after day 180, measured on contacts followed past day 180.

Every projection is reported with the share of revenue projected and a backtest: contacts that already reached day H, projected as if only 60 or 90 days were observed, against their actual CNRC. A group is marked directional when the day-90 backtest misses by more than 15% for any arm or an arm's mature contacts have no revenue. For all price paths the day-90 backtest is within 2% for every arm. A backtest projecting everyone from day 30 is a harder test (misses up to 30% on the $17–$19.99 → $24.99 group); in same-customer trends most contacts have 60+ days of actual data.

Price-path groups (start price in (low, high], step-up in [low, high]): all paths; start above $16.99 up to $19.99 (`5. <=19.99`) with step-up $24.99; scenario B, start $10.00–$16.99 with step-up up to $19.99; scenario A, start $10.00–$14.99 with step-up up to $16.99 (thin; directional). A scenario starting $15.00–$16.99 with step-up up to $19.99 has no data (only one path, $15.00 → $24.99, with 2 contacts).

## 5. Supporting and legacy notebooks

### `04_contact_timing`

**Population.** Mature (`is_two_payment_cycle_ago = 1`), P2-filtered, contacted Regular Users with `churn_code` 0 or 1, cohorts pooled. `accepted = 1` when `churn_code = 0`, so “acceptance” measures retention to date; revenue is standardized payments through the cutoff.

**What it does.** Summarizes population size, Saved proxy, revenue, CNRC and timing distribution by treatment and before/on-after pricing; builds weekly, 30-day and business-oriented timing bands from email delivery through contacts after pricing; shows save rates with 95% Wilson intervals and CNRC per cell, Two-Offer and Three-Offer separately; repeats monthly views by cohort × start-price group and cohort × pChurn tier; marks cells under 30 users as hollow; keeps a before vs on/after pricing summary (Midpoint/Control CNRC 51% before pricing, 70% on/after).

**Question.** Among mature contacted Regular Users, how is first-contact timing relative to the pricing email and effective date associated with the Saved proxy and CNRC, and does the pattern vary by treatment, cohort, start price, or pChurn tier? Timing is chosen by the customer, so this is descriptive association only.

**Archived modeling.** The “Archive” sections keep point-biserial correlations, bootstrap intervals, spline logistic models, a treatment-by-timing likelihood-ratio test, adjusted weekly odds ratios and a headline table as commented-out code. They do not run and produce no outputs unless deliberately re-enabled and reviewed.

### `05_contact_propensity`

**Business question.** Can signals available before the pricing email rank mature subscriptions in starting-price group `5. <=19.99` by their likelihood of contacting after the planned increase, to find possible "sleeping bear" users for a test of no, delayed, or smaller increases? The estimand is the probability of contact within 90 days of the email, conditional on receiving the increase.

**Population, label, features.** Mature, P2-filtered subscriptions in `5. <=19.99` with at least 90 days from email to the data-as-of date, which is the extract cutoff (earlier runs used the P3 table's last-modified date). Label = first call-center or online-cancel contact from the email date through day 90. Rows are sorted by subscription before the label-stratified 60/20/20 split, so the split is repeatable. The P2-filter audit compares the same eligible population before and after the filters. The feature allowlist contains only pre-contact fields: pChurn frequency, breadth, tenure, cost and RFV model score; RFV bin; trailing-90-day engaged sessions and favorite platform; start price, step-up price and price-increase amount/percentage; market attributes. Treatment, stop-save price, IDs, dates, contact behavior, outcomes, payments and revenue are not predictors.

Feature enrichment is prioritized by expected incremental contact signal relative to likely data-engineering effort: (1) prior contact recency and frequency, (2) low-cost account fields already present in the intervention source such as e-bill, payment method, and product, (3) response to a previous price increase, and (4) pre-existing promotion, discount, and price-tenure context. Historical payment friction, recent account changes, and engagement trends remain optional ranks 5-7. The first enrichment being drafted is prior price-increase response (`src/pipeline/sql/contact_propensity_prior_price_response_features.sql`), which reads consumer events directly because P1/P2 keep only one pricing-notice date per account. All 1,416,021 targeted pricing events have `DATE(event_timestamp)` equal to `notice_date`, so the draft derives the normalized Friday campaign date from `event_timestamp`. Historical voluntary-stop response was dropped: only 2 of 59,941 eligible same-subscription prior-campaign links had a voluntary permanent stop within 90 days.

**Modeling and results (December 6 cutoff).** Prevalence baseline, regularized logistic regression (primary) and histogram gradient boosting (challenger). 24,861 subscriptions in 23 inference weeks, 8.6% contact rate. Holdout: logistic ROC-AUC 0.545, PR-AUC 0.098; top decile contact rate 11.6% (1.35× average) capturing 13.6% of test contacts; gradient boosting ROC-AUC 0.542. With the December 15 data-as-of date the population reproduces the earlier run exactly (27,017 subscriptions, 2,298 contacts). Undersampling (1:3, sigmoid-calibrated on validation) and oversampling sensitivities calibrate well (mean prediction 8.57% vs 8.61% observed) but did not improve top-decile capture in this run (12.6% and 10.5% vs 13.6%); their direction has varied across runs. The ranking signal remains too weak for an individual-level price-withholding rule.

**Supporting a "not pricing" decision.** Contact propensity is a screening tool, not a pricing-policy effect estimate: it does not show what churn or revenue would have been without the increase. Candidate selection should combine propensity with pChurn risk, expected price increase, expected retained revenue, retention-offer cost and service cost, then be tested prospectively (standard pricing vs no/delayed/reduced increase in that segment).

### `exploratory/EDA_complete_v3`

**Population.** Mature, P2-filtered subscriptions (No Action and contacted), with repeat-restarter revenue joined by original subscription. Branches: No Action vs Contacted; Gamers vs Regular Users; repeat stop-saves vs repeat restarters; paid lower vs did not; restarts on longer contracts, monthly contracts or a restart stop-save rate; Regular Users Saved vs voluntarily Stopped. Behavior metrics: `frequency`, `breadth`, `tenure`, `tt_cost`, RFV `modelscore`; RFV bin, favorite platform, market flags and market are supporting dimensions.

**What it does.** Population counts and distribution summaries; raw, clipped and median/IQR-standardized boxplots across branches; a Three-Offer start-price-group-5 drill-down; a common behavioral reference on Regular Users; Saved vs Stopped profiles within channel, timing, cohort and tier segments (20+ accounts per cell) and descriptive treatment drill-downs (5+ per cell). Descriptive, not causal.

### Legacy: `examine_result.ipynb` and the price-point workbooks

`examine_result.ipynb` runs `src/extract/sql/price_point_detail_data.sql` (staging P3, legacy batch-age flag, No Action and contacted, Regular Users and Gamers pooled) and computes overall and segment scorecards with `src/examine_result_helpers.py`. Together with `price point analysis*.xlsx` in `src/workbooks/` and `src/refresh_price_point_raw_data.py` (which runs `src/extract/sql/price_point_raw_data.sql`), it forms the old workbook chain. It is not on the readout definitions. Its scanning role is taken over by `06_segment_scan` and `segment_scan_pivots.xlsx` (Section 8); the old chain is kept for reference only.

## 6. December 18, 2026 readout

### Goal and outcome

Final 180-day readout to Digital Pricing (`deliverables/2026-12-18_Stop Save Test_180 Day Final Read Out_opportunities.pptx`, built from the original template; `deliverables/readout_map.md` maps each slide to its notebook output). Control (full rollback) won the head-to-head on day-180 CNRC in both cohorts and stays the default offer; the deck also showed where the test indicates room to earn more than Control, with evidence labelled randomized, directional or observational. Recommendation: keep Control and run three Q1 pilots (step-down ladder in the call center, online save-flow redesign with an annual option, offer-seeker rules).

### Confirmed facts and decisions

- Each arm presented **one fixed price**; there is no agent step-down inside an arm. The step-down ladder scenario depends on this.
- Scorecard figures pool call center and online ("all Regular contacts"); channel splits use the first contact channel. Ladder and call-center slides use call-center-first Regular contacts, because online contacts barely accepted the half rollback (6–10 of 100).
- Step-down ladder (half rollback first, full only on decline): ladder revenue per caller = Midpoint CNRC + (Control save rate − Midpoint save rate) × Control revenue per retained × (1 − share of step-2 saves lost). Assumes callers who accept Midpoint would accept Control and step-2 saves pay like an average Control save. Revenue per retained = standardized revenue ÷ retained at day 180 (includes some revenue from people who paid and later stopped).
- Annualization: test volume over the months from the first email batch (2026-04-03) to the cutoff, rounded to 0.1 (8.1 for December 6), × 12. Sizes are 180-day revenue, illustrative, and overlap, so they are not additive. Online sizing = one quarter of Control's day-180 CNRC gap between online and call center per online-first contact; offer-seeker sizing = Midpoint's raw-payment CNRC lead over Control per offer-seeker contact.
- Offer-seekers (Gamers): standardized CNRC overstated the Midpoint and Tiered leads; the readout uses raw payments (Midpoint +$2.11–$2.47 per contact, Tiered about even).
- Low-risk caller profile: Three-Offer mature batches in the readout population, excluding involuntary stops and online-only contacts; "called" = contacted the call center alone or in both channels.

### Caveats to carry into future readouts

- **August change in the call center (open).** Call-center day-30 saves fell sharply for contacts from August 2026 on (Three-Offer Control 75 → 26 per 100, Midpoint 47 → 18, Tiered 32 → 16), while online stayed flat (43 → 38, 14 → 16, 9 → 12); day-30 revenue per saved call-center customer fell from about $7 to about $3. The cause is not established (process, offer handling, or data). Day-180 results cover April to early June contacts only, before the change; projections and same-customer trends mix both periods.
- Gamer status is observed after assignment and its mix differs by arm (Control: repeat callers, mostly saved; alternatives: restarters, stopped). Excluding Gamers from Regular Users probably understates Control's lead.
- Channel, contact timing and Gamer status are customer-chosen; comparisons across them are associations within randomized arms.
- pChurn tier and price-path cells are small (often 30–120 contacts per arm); later trend points are mostly projected, and day 247 is projected for everyone.
- The segment scan (Section 8) found no segment where Midpoint or Tiered reliably beats Control. The tier leads on slides 13–16 (and the follow-up "% of Control" slide) are among the few leads the scan found, and none clears the bar for a win. Present them as leads to recheck, not results.
- Slide 15's Low-tier Midpoint lead ($43.95 vs $40.43) comes from the few non-$19.99 starting prices in start-price group `5. <=19.99` (about 10 contacts). On $19.99 → $24.99 alone, Midpoint trails Control ($39.96 vs $42.59).
- "% of Control" views (the alternative's CNRC ÷ Control's CNRC for the same contacts at the same day, Control = 100%) rise over time when the alternative earns more per month after day 30; the alternative is ahead in total only above 100%. The ratio is undefined where Control's CNRC is $0.

### Deck errata (rounding)

The deck rounded three sizes the wrong way: step-down ladder $70K–$90K a year (exact $68K–$88K), online save flow $55K–$65K (exact $55K–$67K), offer-seekers ~$20K (exact ~$21K; the Three-Offer Midpoint raw lead is $2.12, the deck subtracted rounded values). Ratios computed from cent-rounded amounts differ by one point in places (e.g. Tiered vs Control in Med-High at day 30: 155% on the slide, 154% unrounded; average increase for low-risk callers +91.8%, shown as +91%).

### Open questions

1. What changed in the call center for contacts from August 2026 on (offer handling, stop dating, payment completeness)?
2. Do the P2 filters (`paid_target = 1`, `conflict_tag`) exclude records unevenly by cohort × arm? Arm-imbalanced exclusions would bias arm comparisons.
3. How many contacts move from Regular User to Gamer by contact month and arm, and with what stop/save mix?
4. *Answered (December 6 extract).* Voluntary stops are future-dated. Among qualifying Regular-User contacts, every stop's request date (`perm_stop_sys_date`) is the contact day (±1), and 97% of effective dates (`perm_stop_date`, used for `stop_day`) fall later: median 20 days, at most 61, and 28% on the pricing effective date. So a customer who cancels at contact counts as retained until the effective date. At day 30, 583 contacts (4.0%) had requested a stop that took effect after day 30: Control 3.3%, Midpoint 4.3%, Tiered 4.7% of contacts. Day-30 save rates are therefore overstated by about 3–5 points, slightly more for the alternatives. Day 90 and day 180 are barely affected, because the gap never exceeds 61 days. Whether day-30 metrics should use the request date is still open.
5. Does standardization change arm rankings for Regular Users, as it did for offer-seekers?

## 7. Working rules for future analysis

- Inspect the upstream SQL population and filters before changing a notebook result.
- Use `src/pipeline/run_prepare_data.py` for preparation; do not execute the six workflow SQL files directly for a refresh. Default to staging; production writes require explicit approval and the production confirmation flags.
- New analysis questions are answered in notebooks from the extracts. Add a column to an extract when a needed field is missing; do not add a query that aggregates for one question.
- Dry-run BigQuery queries first and stop if a query would scan more than 1 TB.
- Use standardized revenue for post-contact reporting (CNRC is standardized revenue per eligible contact) and show raw payments where below-offer payments are common.
- State the denominator and cutoff. Keep Regular User and Gamer reporting separate, and keep treatment comparisons separate by cohort (Tiered does not exist in the Two-Offer Cohort).
- Never chart day-H landmark groups as a trend; use a fixed group of the same customers.
- Report projections with the share projected and a backtest.
- When quoting a number, name the output table it comes from; do not mix sources in one table without saying so.
- Do not interpret Gamer, channel, or contact-timing comparisons causally.
- If experiment assignment mechanics, offer definitions, or randomization details are needed, obtain the external design artifact rather than inferring them from treatment labels.
- When scanning many segments, call a lead a win only if its 95% interval on the gap to Control is above $0 and its q-value is below 0.10; otherwise present it as a lead to recheck. Compare a segment only with 30+ contacts in each arm.
- Call Control, Midpoint and Tiered **treatments** (not "arms") in new tables, charts, column names and workbooks (e.g. `treatment_contacts`, "Contacts (treatment / Control)"). Notebooks 01–05 and earlier sections of this document still say "arm" in places; it means the same thing.
- A large "% of Control" on a tiny base (e.g. $2.74 vs $1.05) overstates a lead; always show the dollar amounts next to it.

## 8. Segment scan and pivot workbook

### Question

Beyond the two price paths in the readout (slides 13–16), do other segments show Midpoint or Tiered ahead of Control, how big is each lead, and how strongly can it be called a win?

### `06_segment_scan` (notebook)

- **Population.** Regular Users with a qualifying first contact and at least 30 days of follow-up. Segment = cohort × first contact channel × price path × pChurn tier, plus an "All tiers" level.
- **Channels.** Call center and online by first contact ("both channels" contacts are all Gamers), plus the two pooled as "Call center + online". Operations can run only one offer experience for both channels (Joseph), so a lead that exists in only one channel is not usable on its own. A lead in both channels is a candidate for a recheck or follow-up test; leads confined to one channel are evidence to take back to the operations team. Pooled projections keep each contact's own channel curve. Single-channel and pooled comparisons get separate q-values.
- **Two price groupings.** Each is scanned on its own (`path_grouping` column).
  - *original*: P2 `start_price_group` → exact step-up price, e.g. "$17–$19.99 → $24.99".
  - *v2*: start prices ≤$4.99, $5–$9.99, $10–$16.99 (groups 3 and 4 merged), $17–$19.99. Step-ups are exact, except that within $10–$16.99 every step-up up to $19.99 is one group, "$10–$16.99 → up to $19.99" (the group on slide 16). That gives six paths: ≤$4.99 → $9.99; $5–$9.99 → $14.99; $5–$9.99 → $19.99; $10–$16.99 → up to $19.99; $10–$16.99 → $24.99; $17–$19.99 → $24.99.
- **Measure.** Projected day-180 CNRC (Section 4), with the retention curve built separately for each cohort × channel. Each segment reports the share projected and the actual day-180 CNRC for contacts that reached day 180.
- **Projection check.** Day-90 → day-180 backtest per segment where 20+ contacts per treatment reached day 180, otherwise pooled across paths (cohort × channel × tier × treatment). Status: *checked*, *pooled check only*, or *directional* (a backtest misses by more than 15%, or mature contacts have no revenue). Pooled backtests at the December 6 cutoff were within 5% for every cohort × channel × treatment.
- **Comparison with Control.** For each alternative treatment vs Control in a segment, the notebook computes:
  - the gap per contact, with a Welch 95% interval on contact-level projected revenue (projection uncertainty not included);
  - a p-value;
  - a Benjamini–Hochberg q-value across the tested comparisons within the grouping.

  A comparison is tested only with 30+ contacts in each treatment.
- **How to read the interval and q-value.** Both measure whether a lead could be luck from small samples.
  - The interval is the range of true gaps consistent with the data. If it includes $0, the treatment could be ahead, level or behind.
  - The q-value is the expected share of false wins if this lead and every lead with a smaller q were called wins. It is needed because scanning about 100 segments at p < 0.05 produces about 5 false wins by chance.
  - Neither covers projection error (see the backtest status).
  - "Not reliable" means the data cannot tell yet; it does not mean there is no difference.
- **Outputs** (`outputs/<cutoff>/06_segment_scan/`):
  - Tables:
    - `price_paths.csv`
    - `segment_results.csv`
    - `backtest_pooled_by_tier.csv` and `backtest_by_segment.csv`
    - `segment_vs_control.csv`: every comparison, with gap, interval, p, q, backtest status and share projected
    - `where_alternatives_win.csv`: tested leads (`channel_view`: single channel or pooled)
    - `leads_by_channel.csv` and `leads_by_channel_<grouping>.png`: for every cohort × path × tier × treatment that leads in any view, the alternative as % of Control in the call center, online and pooled (q where it leads; contacts where a treatment has fewer than 30, untested), and whether it leads in both channels
    - `leads_table_<grouping>.csv/.png`: slide-ready
    - `top_lead_trends.csv`
    - `segment_cube.csv`: feeds the workbook
  - Charts:
    - `heatmap_<cohort>_offer[_v2].png`: alternative as % of Control by path × tier, one column each for call center, online and pooled. White below 100%; green from 100% to 200%+; grey where a treatment has fewer than 30 contacts; "Control $0" where Control earns nothing.
    - `top_lead_trends[_v2].png`: the same customers at day 30, 60, 90, 180 and the longest follow-up, for every lead. Legends show the share projected and titles show q and the projection check. Through day 180 the trend uses the segment table's curve, so day 180 matches the leads table.

### Findings at the December 6, 2026 cutoff

| | Original grouping | v2 grouping |
| --- | --- | --- |
| Single-channel comparisons tested | 106 | 103 |
| Alternative ahead of Control | 5 | 6 |
| Pooled (call center + online) comparisons tested | 78 | 68 |
| Alternative ahead of Control | 7 | 4 |
| Interval above $0 / q < 0.10 (any view) | 0 / 0 | 0 / 0 |

Single-channel leads (all Three-Offer; every interval includes $0):

| Segment | Treatment | n (treatment / Control) | Projected CNRC | % of Control | q | Grouping |
| --- | --- | --- | --- | --- | --- | --- |
| Call center · $10–$14.99 → $16.99 · all tiers | Midpoint | 81 / 97 | $12.75 vs $7.70 | 166% | 0.22 (directional) | original |
| Call center · $17–$19.99 → $24.99 · Low | Midpoint | 64 / 59 | $43.95 vs $40.43 | 109% | 0.77 | both |
| Call center · $10–$14.99 → $19.99 · Medium | Midpoint | 37 / 39 | $12.52 vs $9.10 | 138% | 0.65 | original |
| Call center · $17–$19.99 → $24.99 · Med-Low | Tiered | 83 / 75 | $17.97 vs $15.78 | 114% | 0.77 | both |
| Online · $17–$19.99 → $24.99 · Medium | Tiered | 98 / 101 | $2.74 vs $1.05 | 262% | 0.50 | both |
| Call center · $10–$16.99 → up to $19.99 · Medium | Midpoint | 67 / 69 | $12.18 vs $7.91 | 154% | 0.37 | v2 |
| Call center · $10–$16.99 → up to $19.99 · Med-High | Tiered | 41 / 44 | $15.29 vs $11.74 | 130% | 0.64 | v2 |
| Online · $10–$16.99 → up to $19.99 · Med-High | Tiered | 35 / 35 | $6.72 vs $4.45 | 151% | 0.70 | v2 |

- About as many leads as chance alone would produce, and none is reliable.
- **Both channels.** Only one lead holds in the call center and online: v2 $10–$16.99 → up to $19.99 · Med-High · Tiered (call center 130%, q 0.64; online 151%, q 0.70; pooled 133%, q 0.54; n 41/44 and 35/35). It is the only candidate for a recheck or follow-up test. Every other single-channel lead is behind Control in the other channel (e.g. slide 15's Low Midpoint and Med-Low Tiered leads are 25% and 14% of Control online, 78% and 76% pooled), which supports going back to the operations team.
- **Pooled-only leads** come from cells too small to test per channel. The nearest to the bar is ≤$4.99 → $9.99 · Med-High · Tiered: pooled 133% (q 0.11, interval −$0.74 to +$12.10); call center 183% (n 20/23) and online 102% (n 24/23), both untested. Others are flat or point opposite ways by channel.
- In $10–$14.99 → $16.99 · Med-High, Control earns $0 in both channels (42 contacts pooled), so % of Control is undefined there; online, every treatment on that path earns about $0. Checked against the stop records: all 42 Control contacts and 37 of 38 Midpoint contacts cancelled on the day of contact (stops effective a median 17–19 days later), so none paid; Tiered's pooled "lead" there is one customer ($104.93). The whole path has a high stop rate (Control 92% vs 56% across Three-Offer Control); its most common stop code is 9DE, while 9CA is most common for Control overall.
- Two-Offer Midpoint is behind Control in every tested segment, and online Midpoint is never ahead.
- The v2 grouping reproduces slide 16's day-180 numbers (e.g. Med-Low Midpoint $21.67 vs Control $22.92, 95%, n 68/62). That segment is behind Control, so it is not a lead.

Suggested story order: the question and scan coverage → heat maps (leads are rare) → leads table (size and strength) → trend lines for the leads → takeaway (no segment beats Control reliably; recheck as more contacts reach day 180). Keep the pivot workbook as backup for drill-down.

### `segment_scan_pivots.xlsx` (workbook)

Built by `src/workbooks/build_segment_pivots.py` from `segment_cube.csv`. Written to `outputs/<cutoff>/06_segment_scan/segment_scan_pivots.xlsx` and rebuilt from scratch on each run, so edits made in Excel are lost when it is rebuilt.

- **Data sheet `segment cube`** (Excel table `segment_cube`). The script adds three things to the notebook's cube:
  - a row for every treatment of the cohort in each segment (zeros where a treatment has no contacts there);
  - `ctrl_projection_contacts` and `ctrl_projection_revenue_day_180`, Control's values for the same segment repeated on every treatment's row;
  - the v2 columns `start_price_group_v2`, `step_up_group_v2` and `path_v2`.
- **Sheets.**
  - `By treatment`
  - `Path by treatment`
  - `Path x tier by treatment`
  - `Price x tier by treatment`: start-price group and step-up on rows, treatment (Tiered, Midpoint, Control) × tier on columns, Two-Offer hidden.
  - `Path v2 by treatment`
  - `Path v2 x tier by treatment`

  Each sheet holds two pivots side by side over the same rows and columns. On the left: Contacts at day 180 and Save rate, day 180. On the right: Projected contacts, Projected CNRC (day 180), Projected CNRC as % of Control, and Share projected. The pivots' filters are not linked; each opens filtered to Regular Users. Paths are sorted by start price, then step-up.
- **Measures.** Ratios are pivot calculated fields over summed columns, so they are correct at any grouping.
  - Save rate = retained ÷ contacts at day 180.
  - Projected CNRC = projected revenue ÷ projected contacts (Regular Users with 30+ days, standardized revenue). Its denominator is usually much larger than Contacts at day 180, which is why Projected contacts is shown next to it.
  - Share projected = 1 − observed ÷ projected.
  - % of Control = (projected revenue ÷ projected contacts) ÷ (ctrl projected revenue ÷ ctrl projected contacts). It shows #DIV/0! where Control's Projected CNRC is $0 or the treatment has no projected contacts. The other ratios show 0 where their denominator is 0.
  - Excel's "Show Values As → % Of" is not used. With a calculated field and a $0 base, it returned the raw value (e.g. 946%) in treatment-total cells instead of an error.
- **Color scale.** On % of Control: white below 100%, green from 100% to 200%+. It is a pivot-scoped conditional format (`pivot="1"` on the sheet rule plus `conditionalFormats` in the pivot definition). A plain sheet-range rule was wiped when Excel rebuilt the pivots on open.
- **How the file is built.** The pivots are written directly as pivot XML (cache definition with records, `refreshOnLoad="1"`, calculated fields, page fields, item hiding and sorting), because openpyxl cannot create pivots. Excel recomputes the layout on open; LibreOffice drops calculated fields, so check those in Excel. The script needs only pandas and openpyxl.
- **Pivot totals that pool the treatments** (the grand total column or row) have no meaningful % of Control.

### Possible next steps

- Recheck the leads at each new cutoff as more contacts reach day 180 (rerun `src.extract`, notebook 06, then the workbook script).
- If a lead holds, confirm it with a targeted test rather than the scan.
