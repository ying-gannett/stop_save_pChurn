"""Pull the analysis extracts for one cutoff date into data/extracts/<cutoff>/.

The queries are in src/extract/sql/.

Each query in EXTRACTS returns one row per unit (subscription, payment, invoice, stop),
with no aggregation.
Notebooks read the parquet files; nothing downstream queries BigQuery.

    uv run python -m src.extract --cutoff 2026-12-06 --dry-run   # bytes each query would scan
    uv run python -m src.extract --cutoff 2026-12-06             # pull all extracts
    uv run python -m src.extract --cutoff 2026-12-06 --only payments
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
from pathlib import Path

import pandas as pd
from google.cloud import bigquery

from src.pipeline.data_processing import load_and_render_sql
from src.pipeline.workflow_config import DEFAULT_PROJECT, resolve_workflow_tables

ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = Path(__file__).resolve().parent / "sql"
EXTRACTS = ("subscriptions", "payments", "repeat_restart_invoices", "voluntary_stops")
MAX_BYTES = 1024**4  # stop before any single query scans more than 1 TB


def job_config(cutoff: datetime.date, dry_run: bool = False) -> bigquery.QueryJobConfig:
    return bigquery.QueryJobConfig(
        dry_run=dry_run,
        use_query_cache=not dry_run,
        query_parameters=[bigquery.ScalarQueryParameter("analysis_cutoff_date", "DATE", cutoff)],
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--cutoff", required=True, type=datetime.date.fromisoformat,
                        help="Last date of observed outcomes, YYYY-MM-DD")
    parser.add_argument("--environment", choices=("staging", "production"), default="staging",
                        help="Which prepared tables to read (default: staging)")
    parser.add_argument("--only", choices=EXTRACTS, nargs="+", help="Pull only these extracts")
    parser.add_argument("--dry-run", action="store_true", help="Report bytes scanned and stop")
    args = parser.parse_args()

    tables = resolve_workflow_tables(args.environment)
    client = bigquery.Client(project=DEFAULT_PROJECT)
    names = args.only or EXTRACTS
    queries = {name: load_and_render_sql(SQL_DIR / f"{name}.sql", tables) for name in names}

    sizes = {}
    for name, sql in queries.items():
        dry_run = client.query(sql, job_config=job_config(args.cutoff, dry_run=True))
        sizes[name] = dry_run.total_bytes_processed
        print(f"{name:<26} {sizes[name] / 1024**3:>10,.1f} GB")
    print(f"{'total':<26} {sum(sizes.values()) / 1024**3:>10,.1f} GB")
    too_big = [name for name, size in sizes.items() if size > MAX_BYTES]
    if too_big:
        raise SystemExit(f"Stopped: {', '.join(too_big)} would scan more than 1 TB.")
    if args.dry_run:
        return

    out_dir = ROOT / "data" / "extracts" / args.cutoff.isoformat()
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = out_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else {}
    for name, sql in queries.items():
        frame = client.query(sql, job_config=job_config(args.cutoff)).to_dataframe(
            create_bqstorage_client=False
        )
        dates = frame.select_dtypes("dbdate").columns  # BigQuery DATE -> plain datetime64
        frame[dates] = frame[dates].apply(pd.to_datetime)
        frame.to_parquet(out_dir / f"{name}.parquet", index=False)
        manifest[name] = {
            "rows": len(frame),
            "bytes_processed": sizes[name],
            "pulled_at": datetime.datetime.now().isoformat(timespec="seconds"),
            "environment": args.environment,
            "sql_sha1": hashlib.sha1((SQL_DIR / f"{name}.sql").read_bytes()).hexdigest()[:12],
        }
        print(f"Saved {name}: {len(frame):,} rows")
    manifest_path.write_text(json.dumps({"cutoff": args.cutoff.isoformat(), **manifest}, indent=2))
    print(f"Extracts in {out_dir.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
