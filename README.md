# pChurn-Assisted Stop & Save

Analysis of the pChurn-assisted Stop & Save experiment: digital subscribers receiving a price-change notice were
assigned a stop-save strategy (Control full rollback, Midpoint half rollback, pChurn-Tiered) before they contacted the
call center or the online cancellation flow. The repository prepares the experiment data in BigQuery, pulls
unit-level analysis extracts, and analyzes them in notebooks whose outputs support the readouts.

Definitions, data lineage, the reporting specification and the December 18, 2026 readout are documented in
[`PROJECT_KNOWLEDGE_BASE.md`](PROJECT_KNOWLEDGE_BASE.md).

## Setup

This project uses `uv`:

```bash
uv sync
```

BigQuery access to `gannett-datascience` is required for the pipeline and the extract step.

## Workflow

```text
prepare-data skill ──> staging tables ──> src/extract/ ────> data/extracts/<cutoff>/*.parquet
 (src/pipeline/)        (P1, P2, P3)       (sql/ + pull)                │
                                                                         v
                     deliverables/ <── outputs/<cutoff>/<notebook>/ <── src/notebooks/ (+ src/analysis/)
```

1. **Prepare** the weekly staging tables (staging by default; production needs explicit approval):

   ```bash
   uv run python src/pipeline/run_prepare_data.py --run-date YYYY-MM-DD
   ```

2. **Extract** unit-level data for a cutoff (dry-runs first and stops above 1 TB):

   ```bash
   uv run python -m src.extract --cutoff YYYY-MM-DD
   ```

3. **Analyze**: set `CUTOFF` at the top of each notebook and run all cells. Tables and charts are written to
   `outputs/<cutoff>/<notebook>/`.

4. **Pivot workbook** (after `06_segment_scan`):

   ```bash
   uv run python src/workbooks/build_segment_pivots.py --cutoff YYYY-MM-DD
   ```

   Writes `outputs/<cutoff>/06_segment_scan/segment_scan_pivots.xlsx`.

## Project structure

```text
stop_save_pChurn/
├── .agent/skills/prepare-data/     # Agent skill for the weekly preparation workflow (+ pipeline_history.jsonl)
├── src/
│   ├── pipeline/                   # Weekly BigQuery preparation
│   │   ├── sql/                    # stop_save_source, P1 GA/events, P2 results, P3 revenue + usage features, drafts
│   │   ├── run_prepare_data.py     # Ordered, staging-first entry point
│   │   ├── workflow_config.py      # Staging and production table mappings
│   │   ├── data_processing.py      # SQL rendering and execution
│   │   └── data_assessment.py      # Data quality assessment and logging
│   ├── extract/                    # Analysis extracts (`python -m src.extract`)
│   │   ├── sql/                    # subscriptions, payments, repeat_restart_invoices, voluntary_stops (+ legacy price-point queries)
│   │   └── __main__.py             # Pulls the extracts for a cutoff into data/extracts/<cutoff>/
│   ├── analysis/                   # Shared definitions: populations, day-H metrics, projection, EDA helpers
│   ├── notebooks/
│   │   ├── 01_experiment_results.ipynb
│   │   ├── 02_opportunities.ipynb
│   │   ├── 03_pchurn_tiers_and_price_paths.ipynb
│   │   ├── 04_contact_timing.ipynb
│   │   ├── 05_contact_propensity.ipynb
│   │   ├── 06_segment_scan.ipynb
│   │   └── exploratory/EDA_complete_v3.ipynb
│   └── workbooks/                  # build_segment_pivots.py (segment-scan pivot workbook); legacy price-point workbooks
├── data/extracts/<cutoff>/         # Parquet extracts (not committed)
├── outputs/<cutoff>/<notebook>/    # Notebook tables and charts
├── deliverables/                   # Readout deck and readout_map.md (slide -> notebook -> output)
├── tests/                          # Pipeline and helper tests
└── PROJECT_KNOWLEDGE_BASE.md       # Definitions, lineage, reporting rules, readout record
```

## Notebooks

| Notebook | Question |
| --- | --- |
| `01_experiment_results` | Who was saved and what they paid, by arm: volume, head-to-head CNRC, channels, retention durability, same-customer trend, day-30 results by contact month |
| `02_opportunities` | Where the test shows room to beat Control: step-down ladder, time-aware offers, online save flow, repeat offer-seekers, restarts and annual plans, opportunity sizes |
| `03_pchurn_tiers_and_price_paths` | Results by pChurn tier and price path, projected 180-day CNRC with backtests, same-customer tier trends |
| `04_contact_timing` | How first-contact timing relative to email and pricing relates to saves and CNRC |
| `05_contact_propensity` | Whether pre-email signals rank who will contact after the increase |
| `06_segment_scan` | Which segments (channel × price path × pChurn tier) show Midpoint or Tiered ahead of Control, how big the lead is and whether it can be called a win; feeds the pivot workbook |
| `exploratory/EDA_complete_v3` | Behavioral patterns across No Action, Regular Users and Gamers |

## Tests

```bash
uv run python -m unittest tests.test_prepare_data_workflow tests.test_eda_helpers
```

## Contact

For questions or support, please contact Ying Kang.
