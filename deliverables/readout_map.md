# Readout map: December 18, 2026 final readout

Deck: `2026-12-18_Stop Save Test_180 Day Final Read Out_opportunities.pptx` (47 slides), cutoff 2026-12-06.
Every number on the slides below is reproduced by a notebook in `src/notebooks/` from the extracts in
`data/extracts/2026-12-06/`. Output files are under `outputs/2026-12-06/<notebook>/tables/` (charts in `charts/`).
After a new extract and notebook run, the same files under `outputs/<new cutoff>/` carry the refreshed numbers.

Notebooks: **01** `01_experiment_results`, **02** `02_opportunities`, **03** `03_pchurn_tiers_and_price_paths`,
**04** `04_contact_timing`.

## Main story

| Slide | Title | Notebook · section | Output tables (and charts) |
| --- | --- | --- | --- |
| 1 | Title | — | — |
| 2 | Executive Summary | 01 · head-to-head, durability; 02 · all sections; 03 · section 1 | numbers from the files listed for slides 5, 7, 8, 9, 17–20, 26 |
| 3 | Test refresher | — (test design) | — |
| 4 | Did we get enough data? (volume) | 01 · Volume and results by arm | `regular_volume_by_arm.csv` |
| 5 | Head-to-head: Control won on CNRC | 01 · Volume and results by arm; Head-to-head CNRC | `regular_by_arm_landmark_groups.csv` (day 180), `regular_cnrc_head_to_head.csv` |
| 6 | Control saved more, but many saves did not need the full rollback | 01 · Call center vs online | `regular_by_channel_landmark_groups.csv` (day 180, Call center rows) |
| 7 | Step-down offer ladder | 02 · 1 Step-down offer ladder; Opportunity sizes | `step_down_ladder_scenario.csv`, `opportunity_sizes.csv` (`step_down_ladder.png`) |
| 8 | Time-aware offers | 02 · 2 Time-aware offers; 04 · before vs on/after | `midpoint_share_of_control_by_timing.csv`, `regular_by_channel_and_contact_period_landmark_groups.csv` (day 180, On/after step-up), `snapshot_save_rate_gap_by_contact_period.csv`; 04 `before_vs_on_after_acceptance.csv` (`midpoint_share_of_control_by_timing.png`) |
| 9 | Low-risk callers did not accept a smaller discount | 03 · 1 Results by tier; 2 Who the low-risk callers were | `three_offer_day180_by_tier_and_channel.csv` (All channels), `three_offer_caller_profile_by_tier.csv` (`three_offer_day180_save_rate_by_tier.png`) |
| 10 | What this means for pChurn | 03 · 1 Results by tier | `three_offer_day180_by_tier_and_channel.csv` (All channels) |
| 11 | pChurn tier detail (call center): day-180 CNRC | 03 · 1 Results by tier | `three_offer_day180_by_tier_and_channel.csv` (Call center) |
| 12 | Call-center callers: projected day-180 CNRC by tier | 03 · 4 Projected 180-day CNRC | `projected_day180_cnrc_by_tier.csv` and `projected_day180_cnrc_backtest.csv` (group `all_paths`) |
| 13 | Start $17–$19.99 → $24.99: projected day-180 CNRC | 03 · 4 | same files, group `group5_to_2499` |
| 14 | Start $10–$16.99, step-up up to $19.99: projected | 03 · 4 | same files, group `b_start10_1699_to_max1999` |
| 15 | $17–$19.99 → $24.99 callers by tier, day 30–247 | 03 · 5 Same customers by tier | `same_customers_cnrc_trend_by_tier.csv`, `same_customers_share_of_control_by_tier.csv` (group `group5_to_2499`; `same_customers_cnrc_by_tier_group5_to_2499.png`) |
| 16 | $10–$16.99 → ≤$19.99 callers by tier, day 30–247 | 03 · 5 | same files, group `b_start10_1699_to_max1999` (`same_customers_cnrc_by_tier_b_start10_1699_to_max1999.png`) |
| 17 | Repeat offer-seekers | 02 · 4 Repeat offer-seekers | `offer_seekers_raw_vs_standardized_cnrc.csv`, `offer_seeking_behavior_snapshot.csv` |
| 18 | Online save flow | 02 · 3 Online save flow; 01 · Call center vs online | `online_vs_call_center_control_retention.csv`; 01 `regular_by_channel_landmark_groups.csv` (day 180, Online) |
| 19 | Annual plans and winback rules | 02 · 5 Restarts | `restarts_summary.csv`, `restarts_by_arm_and_channel.csv` (`restart_rate_call_center_stoppers.png`) |
| 20 | Where to act first (opportunity map) | 02 · Opportunity sizes | `opportunity_sizes.csv` |
| 21 | Decisions and next steps | — (recommendations) | — |
| 22 | Thank you | — | — |

## Appendix

| Slide | Title | Notebook · section | Output tables (and charts) |
| --- | --- | --- | --- |
| 23 | Divider | — | — |
| 24 | How the opportunity sizes were built | 02 · 1 Step-down ladder; Opportunity sizes | `step_down_ladder_scenario.csv`, `opportunity_sizes.csv` |
| 25 | Same customers over time | 01 · Same customers over time | `regular_same_customers_day0_to_180.csv` (`regular_same_customers_cnrc.png`, `regular_same_customers_save_rate.png`) |
| 26 | Did we actually buy retention with the discount? | 01 · Retention durability | `regular_retention_durability.csv` |
| 27 | Scenario A: start $10–$14.99, step-up up to $16.99 (directional) | 03 · 4 | `projected_day180_cnrc_by_tier.csv`, `projected_day180_cnrc_backtest.csv` (group `a_start10_1499_to_max1699`) |
| 28 | Start $17–$19.99 → $24.99: CNRC day 30 to 247 (all tiers) | 03 · 5 | `same_customers_cnrc_trend_by_tier.csv` (All tiers), `same_customers_cnrc_trend_backtest.csv` |
| 29 | Start $10–$16.99 → up to $19.99: CNRC day 30 to 247 (all tiers) | 03 · 5 | same files, group `b_start10_1699_to_max1999` |
| 30 | Why the projection is lower: call-center saves fell from August on | 01 · Day-30 results by month of first contact | `regular_day30_by_contact_month.csv`, `regular_day30_before_vs_from_august.csv` (`regular_day30_save_rate_by_contact_month.png`) |
| 31 | Online directional read: 3-variant test | 03 · 1 Results by tier | `three_offer_day180_by_tier_and_channel.csv` (Online) |
| 32 | Contact timing: does waiting change price sensitivity? | 02 · 2 Time-aware offers | `regular_by_contact_timing_band_landmark_groups.csv`, `regular_contacted_120d_after_step_up.csv` |
| 33 | Price point economics | 03 · 3 Price points | `regular_day180_exact_price_paths_30_per_arm.csv` |
| 34 | Exact price paths with comparable arm volume | 03 · 3 | `regular_day180_exact_price_paths_30_per_arm.csv` |
| 35 | Why look at online cancellation? | 02 · 3 Online save flow | `online_vs_call_center_control_retention.csv` |
| 36 | Online directional read: 2-variant test | 02 · 2 Time-aware offers | `regular_by_channel_and_contact_period_landmark_groups.csv` (Online) |
| 37 | Call center: 2-variant results | 02 · 2 | `regular_by_channel_and_contact_period_landmark_groups.csv` (Call center) |
| 38 | Lower-price-seeking behavior | 02 · 4 Repeat offer-seekers | `offer_seeking_behavior_snapshot.csv` |
| 39 | How often do voluntary stoppers restart? | 02 · 5 Restarts | `restarts_summary.csv`, `restarts_by_arm_and_channel.csv` |
| 40 | Where were annual restarts concentrated? | 02 · 5 | `restarts_by_start_price.csv`, `restarts_by_price_path.csv` |
| 41 | Differences in engagement behavior | 02 · 6 Engagement | `regular_day180_engagement_profiles.csv` |
| 42 | Who contacted us in the latest snapshot? | 02 · 6 | `contact_population_snapshot.csv`, `offer_seeking_behavior_snapshot.csv` |
| 43 | How to read the staging outcomes | 02 · 6 | `payment_rows_last_14_days.csv` |
| 44–47 | Test design references | — | — |

## Follow-up after the readout

| Topic | Notebook · section | Output (`outputs/2026-12-06/06_segment_scan/`) |
| --- | --- | --- |
| "% of Control" view of slides 15–16 (alternative CNRC ÷ Control CNRC, same contacts, same day) | 03 · 5 | `same_customers_share_of_control_by_tier.csv` in `03_pchurn_tiers_and_price_paths` |
| Segment scan: every channel × price path × pChurn tier vs Control | 06 · 4–7 | `segment_vs_control.csv`, `leads_table_<grouping>.csv/.png`, `heatmap_*_offer[_v2].png`, `top_lead_trends[_v2].png` |
| Pivot workbook for drill-down | 06 · 8 + `src/workbooks/build_segment_pivots.py` | `segment_scan_pivots.xlsx` (from `segment_cube.csv`) |

## Known differences from the deck

- Rounding on the deck: ladder $70K–$90K a year (exact $68K–$88K), online save flow $55K–$65K (exact $55K–$67K),
  offer-seekers ~$20K (exact ~$21K; Three-Offer Midpoint raw lead $2.12, the deck shows $2.11).
- Ratios on slides 15–16 and the +91% average increase on slide 9 were computed from cent-rounded values and can
  differ by one point from the unrounded outputs.
- Restarts: 1,544 in the December 6 extract vs 1,543 on slides 19 and 39 (an event recorded after the earlier pull).
