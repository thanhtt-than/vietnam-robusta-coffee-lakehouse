"""List the ML3 origins missing eligible evidence and rank publication research."""

import argparse
import csv
import json
import sys
from collections import defaultdict
from pathlib import Path


def missing_origins(report):
    seasonal = {
        (row["horizon_months"], row["forecast_origin"]): row
        for row in report["seasonal_naive"]["by_forecast_origin"]
    }
    for row in report["scoring_coverage"]["by_forecast_origin"]:
        missing_input = row["input_available_at"] is None
        missing_actual = row["actual_available_at"] is None
        if not (missing_input or missing_actual):
            continue
        yield {
            "horizon_months": row["horizon_months"],
            "forecast_origin": row["forecast_origin"],
            "reference_month": row["reference_month"],
            "target_month": row["target_month"],
            "missing_evidence": "BOTH" if missing_input and missing_actual else "INPUT" if missing_input else "ACTUAL",
            "input_status": seasonal[(row["horizon_months"], row["forecast_origin"])]["status"],
            "actual_available_at": row["actual_available_at"],
        }


def priorities(rows):
    counts = defaultdict(lambda: {"input_gaps": 0, "actual_gaps": 0, "origins_potentially_opened_alone": 0})
    for row in rows:
        missing = row["missing_evidence"]
        for dimension, field in (("INPUT", "reference_month"), ("ACTUAL", "target_month")):
            if missing not in {dimension, "BOTH"}:
                continue
            month = counts[row[field]]
            month[f"{dimension.lower()}_gaps"] += 1
            month["origins_potentially_opened_alone"] += missing != "BOTH"
    return [
        {"report_month": month, **metrics}
        for month, metrics in sorted(
            counts.items(),
            key=lambda item: (-item[1]["origins_potentially_opened_alone"],
                              -item[1]["input_gaps"] - item[1]["actual_gaps"], item[0]),
        )
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--priorities", action="store_true")
    args = parser.parse_args()
    report = json.loads(args.report.read_text(encoding="utf-8-sig"))
    rows = list(missing_origins(report))
    if args.priorities:
        rows = priorities(rows)
    if rows:
        writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
