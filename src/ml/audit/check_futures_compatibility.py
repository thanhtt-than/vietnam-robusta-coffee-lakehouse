"""Compare archived Giacaphe contracts to the historical London training series."""

import argparse
import json
import sqlite3
from bisect import bisect_left
from collections import Counter
from contextlib import closing
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from src.ml.exogenous_capture import VN, as_of


def compare_history(futures_path, archive_path):
    historical = {
        date.fromisoformat(row["observation_date"]): Decimal(str(row["value"]))
        for row in json.loads(futures_path.read_text(encoding="utf-8-sig"))
    }
    counts = Counter()
    examples = []
    previous_examples = []
    previous_contracts = Counter()
    trading_days = sorted(historical)
    with archive_path.open(encoding="utf-8-sig") as source:
        for line in source:
            row = json.loads(line)
            day = date.fromisoformat(row["date"])
            quotes = row.get("robusta_london") or []
            if not quotes:
                continue
            variants = {
                item["ky_han"]: Decimal(item["gia_khop_raw"].replace(",", ""))
                for item in quotes if item.get("gia_khop_raw")
            }
            index = bisect_left(trading_days, day)
            if index:
                prior_day = trading_days[index - 1]
                matched = sorted(contract for contract, value in variants.items() if value == historical[prior_day])
                previous_contracts.update(matched)
                previous_examples.append({
                    "reported_day": str(day), "previous_training_day": str(prior_day),
                    "training_value": str(historical[prior_day]), "contracts": matched,
                })
            for offset in (-1, 0, 1):
                old = historical.get(day + timedelta(days=offset))
                if old is None:
                    continue
                counts[f"overlap_{offset}"] += 1
                if old in variants.values():
                    counts[f"exact_any_contract_{offset}"] += 1
                if offset == 0 and len(examples) < 3:
                    examples.append({"reported_day": str(day), "training_last_usd_tonne": str(old),
                                     "giacaphe_last_by_contract": {k: str(v) for k, v in variants.items()}})
    return {
        "offset_definition": "Historical observation date minus Giacaphe reported date, calendar days",
        "comparisons": [{"offset_days": offset, "overlap": counts[f"overlap_{offset}"],
                         "exact_any_contract": counts[f"exact_any_contract_{offset}"]}
                        for offset in (-1, 0, 1)],
        "same_day_examples": examples,
        "previous_trading_day": {
            "comparable_pages": len(previous_examples),
            "exact_matches": sum(bool(row["contracts"]) for row in previous_examples),
            "matched_contract_counts": dict(previous_contracts),
            "by_page": previous_examples,
        },
    }


def check_live_archive(path):
    evidence = []
    with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)) as db:
        rows = db.execute("""
            SELECT source, series, observation_date, first_seen_at_utc
            FROM quote_versions WHERE source='giacaphe' ORDER BY first_seen_at_utc, series
        """).fetchall()
        contracts = {(source, series) for source, series, _, _ in rows}
        for source, series, reported_day, first_seen in rows:
            seen = datetime.fromisoformat(first_seen)
            current = as_of(db, source, series, seen)
            previous = as_of(db, source, series, seen - timedelta(microseconds=1))
            close = datetime.combine(
                date.fromisoformat(reported_day), time(17, 30), tzinfo=ZoneInfo("Europe/London"),
            )
            if not current or current["series"] != series:
                raise ValueError(f"Missing quote on exact received timestamp: {series}")
            if previous and previous["version"] == current["version"]:
                raise ValueError(f"Captured version leaked before receipt: {series}")
            if as_of(db, source, series + "_MISSING", seen) is not None:
                raise ValueError("A missing contract was replaced by another contract")
            evidence.append({
                "series": series, "value": current["value"], "reported_day": reported_day,
                "observed_at_vn": seen.astimezone(VN).isoformat(),
                "regular_close_proxy_vn_if_reported_day_is_session": close.astimezone(VN).isoformat(),
                "seen_before_regular_close_proxy": seen < close,
                "previous_version": previous["version"] if previous else None,
                "quality": current["quality"],
            })
    return {"contracts": len(contracts), "captures": evidence}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--historical", type=Path, required=True)
    parser.add_argument("--giacaphe-archive", type=Path, required=True)
    parser.add_argument("--capture-db", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps({"status": "BLOCKED_UNVERIFIED_TRAIN_LIVE_CONTRACT_AND_PRICE",
                      "training_comparison": compare_history(args.historical, args.giacaphe_archive),
                      "real_as_of": check_live_archive(args.capture_db)}, indent=2))


if __name__ == "__main__":
    main()
