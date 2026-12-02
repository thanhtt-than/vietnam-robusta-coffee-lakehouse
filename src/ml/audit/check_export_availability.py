"""Report point-in-time release evidence for the existing ML3 forecast origins."""

import argparse
import csv
import hashlib
import json
from collections import Counter
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

VN_TIME = timezone(timedelta(hours=7))
VERIFIED_POST_STATUSES = {
    "VERIFIED_NSO_POST_DATE_FOR_9_MONTH_SNAPSHOT",
    "VERIFIED_NSO_POST_DATE_FOR_ANNUAL_SNAPSHOT",
}
MATCHED = "MATCH_AFTER_ROUNDING"
TARGETS = {"quantity_tonnes", "value_usd_thousand"}
HORIZONS = (1, 3)
COUNTS = ("verified_available", "verified_later", "unverified")


def availability_from_date(post_date):
    return datetime.combine(post_date + timedelta(days=1), time.min, tzinfo=VN_TIME)


def read_catalog(path):
    releases = {}
    publication_dates = set()
    checked_files = {}
    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            if row["market_code"] != "ALL_MARKETS":
                continue
            period = date.fromisoformat(f"{row['report_month']}-01")
            releases.setdefault(period, [])
            if row["matched_publication_date_status"] not in VERIFIED_POST_STATUSES:
                continue
            if row["candidate_attachment_match"] != MATCHED:
                raise ValueError(f"Verified publication has no matching attachment: {period}")
            artifact = path.parent / row["attachment_local_path"]
            if artifact not in checked_files:
                checked_files[artifact] = hashlib.sha256(artifact.read_bytes()).hexdigest()
            if checked_files[artifact] != row["attachment_sha256"]:
                raise ValueError(f"Attachment checksum mismatch: {artifact}")
            post_date = date.fromisoformat(row["matched_publication_date"])
            if period >= post_date.replace(day=1):
                raise ValueError(f"Published data month has not finished: {period}, {post_date}")
            publication_dates.add(post_date)
            releases[period].append(availability_from_date(post_date))
    if not releases:
        raise ValueError("No ALL_MARKETS periods in release catalog")
    return releases, sorted(publication_dates)


def archived_values(path, releases):
    values = {}
    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            if row["market_code"] != "ALL_MARKETS" or row["matched_publication_date_status"] not in VERIFIED_POST_STATUSES:
                continue
            period = date.fromisoformat(f"{row['report_month']}-01")
            stamp = availability_from_date(date.fromisoformat(row["matched_publication_date"]))
            if stamp not in releases.get(period, []):
                raise ValueError(f"Release was not validated: {period}")
            key = (period, stamp)
            entry = (int(row["attachment_quantity_tonnes"]), int(row["attachment_value_usd"]))
            if key in values and values[key] != entry:
                raise ValueError(f"Conflicting releases have the same availability: {period}")
            values[key] = entry
    return values


def read_origins(path):
    origins = {}
    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            if row["entity"] != "VN" or row["target"] not in TARGETS:
                continue
            horizon = int(row["horizon"])
            if horizon not in HORIZONS:
                continue
            origin = datetime.fromisoformat(row["origin"])
            # Legacy ML3 origin dates represent local midnight in Vietnam.
            origin = origin.replace(tzinfo=VN_TIME) if origin.tzinfo is None else origin.astimezone(VN_TIME)
            origins.setdefault((horizon, origin), set()).add(row["target"])
    if {horizon for horizon, _ in origins} != set(HORIZONS):
        raise ValueError("Expected forecast origins for both ML3 horizons")
    if any(targets != TARGETS for targets in origins.values()):
        raise ValueError("Volume and value must share the forecast origins")
    return sorted(origins)


def count_periods(releases, origin):
    cutoff_month = origin.astimezone(VN_TIME).date().replace(day=1)
    counts = dict.fromkeys(COUNTS, 0)
    for period, dates in releases.items():
        if period >= cutoff_month:
            continue
        if not dates:
            counts["unverified"] += 1
        elif min(dates) > origin:
            counts["verified_later"] += 1
        else:
            counts["verified_available"] += 1
    total = sum(counts.values())
    return {"eligible_periods": total, **counts,
            "coverage_pct": round(100 * counts["verified_available"] / total, 4) if total else None}


def shift_month(origin, offset):
    month_index = origin.year * 12 + origin.month - 1 + offset
    year, month = divmod(month_index, 12)
    return date(year, month + 1, 1)


def seasonal_reference(origin, horizon):
    return shift_month(origin, horizon - 12)


def scoring_coverage(releases, origins, as_of, values=None):
    rows = []
    for horizon, origin in origins:
        reference = seasonal_reference(origin, horizon)
        target = shift_month(origin, horizon)
        usable_inputs = [stamp for stamp in releases.get(reference, []) if stamp <= origin]
        scoring_versions = [stamp for stamp in releases.get(target, []) if origin < stamp <= as_of]
        row = {
            "horizon_months": horizon, "forecast_origin": origin.isoformat(),
            "reference_month": reference.strftime("%Y-%m"), "target_month": target.strftime("%Y-%m"),
            "input_available_at": max(usable_inputs).isoformat() if usable_inputs else None,
            "actual_available_at": min(scoring_versions).isoformat() if scoring_versions else None,
            "scorable": bool(usable_inputs and scoring_versions),
        }
        if row["scorable"] and values is not None:
            predicted_quantity, predicted_usd = values[(reference, max(usable_inputs))]
            actual_quantity, actual_usd = values[(target, min(scoring_versions))]
            row.update(
                predicted_tonnes=predicted_quantity, actual_tonnes=actual_quantity,
                abs_error_tonnes=abs(predicted_quantity - actual_quantity),
                predicted_usd=predicted_usd, actual_usd=actual_usd,
                abs_error_usd=abs(predicted_usd - actual_usd),
            )
        rows.append(row)
    summaries = []
    for horizon in HORIZONS:
        group = [row for row in rows if row["horizon_months"] == horizon]
        scored = [row for row in group if "abs_error_tonnes" in row]
        summaries.append({
            "horizon_months": horizon, "origins": len(group),
            "with_input": sum(row["input_available_at"] is not None for row in group),
            "with_actual": sum(row["actual_available_at"] is not None for row in group),
            "scorable": sum(row["scorable"] for row in group),
            "mae_tonnes": sum(row["abs_error_tonnes"] for row in scored) / len(scored) if scored else None,
            "mae_usd_thousand": sum(row["abs_error_usd"] for row in scored) / len(scored) / 1000 if scored else None,
        })
    return {
        "as_of": as_of.isoformat(),
        "actual_version_rule": "Earliest archived, matched ALL_MARKETS release available after the origin and by the audit cutoff. Later revisions are excluded.",
        "by_horizon": summaries,
        "by_forecast_origin": rows,
    }


def compare_cohorts(scoring, frozen):
    key = lambda row: (row["horizon_months"], row["forecast_origin"])
    prior = {key(row): row for row in frozen["origins"]}
    current = [row for row in scoring["by_forecast_origin"] if row["scorable"]]
    if not prior.keys() <= {key(row) for row in current}:
        raise ValueError("A previously scored forecast is missing from the comparison")
    summaries = []
    for horizon in HORIZONS:
        for label in ("previous", "new"):
            rows = [row for row in current if row["horizon_months"] == horizon
                    and (key(row) in prior) == (label == "previous")]
            summaries.append({
                "horizon_months": horizon, "cohort": label, "origins": len(rows),
                "mae_tonnes": sum(row["abs_error_tonnes"] for row in rows) / len(rows) if rows else None,
                "mae_usd_thousand": sum(row["abs_error_usd"] for row in rows) / len(rows) / 1000 if rows else None,
                "frozen_errors_changed": sum(
                    any(row[column] != prior[key(row)][column] for column in ("abs_error_tonnes", "abs_error_usd"))
                    for row in rows if key(row) in prior
                ),
            })
    return {"baseline_as_of": frozen["as_of"], "by_horizon_and_cohort": summaries}


def seasonal_coverage(releases, origins):
    rows = []
    for horizon, origin in origins:
        reference = seasonal_reference(origin, horizon)
        dates = releases.get(reference, [])
        if not dates:
            status = "unverified"
        elif min(dates) > origin:
            status = "verified_later"
        else:
            status = "verified_available"
        rows.append({
            "horizon_months": horizon,
            "forecast_origin": origin.isoformat(),
            "reference_month": reference.strftime("%Y-%m"),
            "first_verified_available_at": min(dates).isoformat() if dates else None,
            "status": status,
        })
    summary = []
    for horizon in HORIZONS:
        counts = Counter(row["status"] for row in rows if row["horizon_months"] == horizon)
        summary.append({
            "horizon_months": horizon, "origins": counts.total(),
            **{status: counts[status] for status in COUNTS},
        })
    missing = Counter(row["reference_month"] for row in rows if row["status"] != "verified_available")
    priorities = sorted(missing.items(), key=lambda item: (-item[1], item[0]))
    return {
        "reference_rule": "Seasonal Naive uses forecast origin month + horizon - 12 months.",
        "by_horizon": summary,
        "by_forecast_origin": rows,
        "reference_research_priority": [
            {"reference_month": month, "blocked_horizon_origin_pairs": count} for month, count in priorities
        ],
    }


def build_report(releases, publication_dates, origins):
    rows = [
        {"horizon_months": horizon, "forecast_origin": origin.isoformat(), **count_periods(releases, origin)}
        for horizon, origin in origins
    ]
    summaries = []
    for horizon in HORIZONS:
        group = [row for row in rows if row["horizon_months"] == horizon]
        totals = {key: sum(row[key] for row in group) for key in ("eligible_periods", *COUNTS)}
        summaries.append({
            "horizon_months": horizon,
            "origins": len(group),
            "first_origin": group[0]["forecast_origin"],
            "last_origin": group[-1]["forecast_origin"],
            "origins_with_verified_available": sum(row["verified_available"] > 0 for row in group),
            "period_origin_pairs": totals,
            "coverage_pct": round(100 * totals["verified_available"] / totals["eligible_periods"], 4)
            if totals["eligible_periods"] else None,
        })

    checks = []
    for post in publication_dates:
        available_at = availability_from_date(post)
        points = (
            ("before_post_date", datetime.combine(post - timedelta(days=1), time.min, tzinfo=VN_TIME)),
            ("on_post_date", available_at - timedelta(seconds=1)),
            ("at_available_at", available_at),
            ("after_available_at", available_at + timedelta(days=1)),
        )
        for name, origin in points:
            checks.append({"case": name, "post_date": post.isoformat(), "forecast_origin": origin.isoformat(),
                           **count_periods(releases, origin)})
    return {
        "availability_convention": "A date-only matched release is available at 00:00 the next day in Vietnam (UTC+07:00).",
        "denominator": "ALL_MARKETS catalog months ending before the forecast origin's local month.",
        "by_horizon": summaries,
        "by_forecast_origin": rows,
        "boundary_checks": checks,
        "seasonal_naive": seasonal_coverage(releases, origins),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, required=True)
    parser.add_argument("--predictions", type=Path, required=True)
    parser.add_argument("--scoring-as-of", type=datetime.fromisoformat, help="ISO-8601 audit cutoff with timezone")
    parser.add_argument("--baseline-cohort", type=Path, help="Compare against a frozen scored-origin manifest")
    args = parser.parse_args()
    releases, dates = read_catalog(args.catalog)
    origins = read_origins(args.predictions)
    report = build_report(releases, dates, origins)
    if args.scoring_as_of:
        if args.scoring_as_of.utcoffset() is None:
            parser.error("--scoring-as-of requires an explicit timezone")
        report["scoring_coverage"] = scoring_coverage(
            releases, origins, args.scoring_as_of.astimezone(VN_TIME), archived_values(args.catalog, releases)
        )
    if args.baseline_cohort:
        if not args.scoring_as_of:
            parser.error("--baseline-cohort requires --scoring-as-of")
        frozen = json.loads(args.baseline_cohort.read_text(encoding="utf-8-sig"))
        report["scoring_coverage"]["cohort_comparison"] = compare_cohorts(report["scoring_coverage"], frozen)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
