"""Capture BBW quotes, export versions, and update the prospective forecast ledger."""

import argparse
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

from dotenv import load_dotenv

from src.ml.baselines.forward_price import VN_TIME


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--score-only", action="store_true", help="Refresh quotes and score the existing ledger only")
    args = parser.parse_args()
    if args.env_file:
        if not args.env_file.is_file():
            parser.error(f"Configuration file not found: {args.env_file}")
        load_dotenv(args.env_file)
    today = datetime.now(VN_TIME).date()
    start = today - timedelta(days=2)
    quotes = "output/ml/bbw_quote_versions.csv"
    ledger = "output/ml/bbw_forward_price.sqlite"
    root = Path(__file__).resolve().parents[3]
    for step in (
        ("src.bronze.ingest_bbw_coffee", "--start-date", str(start), "--end-date", str(today), "--refresh-days", "3"),
        ("src.ml.audit.export_bbw_versions", "--output", quotes),
        ("src.ml.baselines.forward_price", "--quotes", quotes, "--ledger", ledger,
         *(("--score-only",) if args.score_only else ())),
    ):
        subprocess.run([sys.executable, "-u", "-m", *step], cwd=root, check=True)


if __name__ == "__main__":
    main()
