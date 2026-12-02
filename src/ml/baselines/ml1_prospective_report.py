"""Report the first 60 prospective BBW observations per province without writing the live ledger."""

import argparse
import csv
import hashlib
import json
import math
import sqlite3
from contextlib import closing
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

from src.ml.exogenous_capture import as_of

VN = timezone(timedelta(hours=7))
PROVINCES = ("DAK_LAK", "DAK_NONG", "GIA_LAI", "LAM_DONG")
LIMIT = 60


def timestamp(raw):
    stamp = datetime.fromisoformat(raw)
    if stamp.utcoffset() is None:
        raise ValueError("Evidence timestamp must be timezone-aware")
    return stamp.astimezone(timezone.utc)


def sqlite_readonly(path):
    connection = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    return closing(connection)


def eligible_dates(path, start, now):
    result = {province: set() for province in PROVINCES}
    with path.open(encoding="utf-8-sig", newline="") as source:
        for row in csv.DictReader(source):
            province = row["province"]
            if (province not in result or row["timestamp_source"] != "API_RESPONSE"
                    or row["series_code"] != f"COFFEE/{province}" or row["currency"] != "VND"
                    or row["unit"] != "VND/KG" or float(row["price_vnd_kg"]) <= 0):
                continue
            day = date.fromisoformat(row["observation_date"])
            # Freeze the calendar after the existing three-day capture window.
            close = datetime.combine(day + timedelta(days=3), time.min, tzinfo=VN)
            if start <= day and close <= now and timestamp(row["first_seen_at_utc"]) < close:
                result[province].add(day.isoformat())
    return {province: sorted(dates)[:LIMIT] for province, dates in result.items()}


def report_active(protocol, ledger, quotes, shadow, exogenous, now):
    start = date.fromisoformat(protocol["start_date"])
    freeze = timestamp(protocol["frozen_at_utc"])
    if freeze.astimezone(VN).date() >= start:
        raise ValueError("The start date must follow the documented freeze date")
    model = Path(protocol["model_artifact"])
    if hashlib.sha256(model.read_bytes()).hexdigest() != protocol["model_sha256"]:
        raise ValueError("Frozen model artifact checksum differs")
    if not protocol["source_qualified"]:
        raise ValueError("Cannot activate: futures source is not qualified")
    dates = eligible_dates(quotes, start, now)
    with sqlite_readonly(ledger) as db:
        baseline = {(r["province"], r["observation_date"]): dict(r)
                    for r in db.execute("SELECT * FROM price_forecasts WHERE horizon=7")}
    candidates = {}
    if shadow and shadow.is_file():
        with shadow.open(encoding="utf-8-sig", newline="") as source:
            for row in csv.DictReader(source):
                key = row["province"], row["observation_date"]
                if key in candidates:
                    raise ValueError(f"Duplicate shadow prediction: {key}")
                candidates[key] = row
    rows = []
    with sqlite_readonly(exogenous) as db:
        for province, days in dates.items():
            for day in days:
                key = province, day
                base, candidate = baseline.get(key), candidates.get(key)
                result = {"province": province, "observation_date": day, "status": "NO_NAIVE",
                          "naive": None, "candidate": None, "actual": None, "target_date": None}
                if base:
                    origin = timestamp(base["issued_at_utc"])
                    local = origin.astimezone(VN)
                    if local.date().isoformat() == day and local.hour * 60 + local.minute in range(1305, 1381):
                        result.update(status="NO_CANDIDATE", naive=base["predicted_vnd_kg"])
                        if base["scored_at_utc"] and timestamp(base["scored_at_utc"]) <= now:
                            result.update(actual=base["actual_vnd_kg"], target_date=base["target_date"])
                        selected = as_of(db, protocol["futures_source"], protocol["futures_series"], origin)
                        if selected is None:
                            result["status"] = "NO_FUTURES"
                        elif (selected["quality"] != protocol["required_futures_quality"]
                              or selected["unit"] != "USD/tonne"):
                            result["status"] = "UNQUALIFIED_FUTURES"
                        elif candidate:
                            recorded = timestamp(candidate["recorded_at_utc"])
                            valid = (
                                origin <= recorded <= min(now, origin + timedelta(minutes=15))
                                and candidate["model_sha256"] == protocol["model_sha256"]
                                and candidate["futures_version"] == selected["version"]
                            )
                            prediction = float(candidate["predicted_vnd_kg"])
                            if not valid or not math.isfinite(prediction) or prediction <= 0:
                                raise ValueError(f"Invalid prospective candidate for {key}")
                            result.update(candidate=prediction, status="PAIRED" if result["actual"] is not None else "PENDING")
                rows.append(result)
    return rows


def summarize(rows):
    result = []
    for province in PROVINCES:
        group = [r for r in rows if r["province"] == province]
        paired = [r for r in group if r["status"] == "PAIRED"]
        candidate_count = sum(r["candidate"] is not None for r in group)
        naive_count = sum(r["naive"] is not None for r in group)
        summary = {
            "province": province, "planned": LIMIT, "observed_slots": len(group),
            "naive_issued": naive_count, "candidate_issued": candidate_count, "paired_scored": len(paired),
            "naive_coverage": naive_count / len(group) if group else None,
            "candidate_coverage": candidate_count / len(group) if group else None,
            "waiting_for_observations": LIMIT - len(group),
            "waiting_for_actual": sum(r["status"] == "PENDING" for r in group),
            "latest_paired_target_date": max((r["target_date"] for r in paired), default=None),
        }
        for name in ("naive", "candidate"):
            errors = [row[name] - row["actual"] for row in paired]
            summary[f"{name}_mae"] = sum(map(abs, errors)) / len(errors) if errors else None
            summary[f"{name}_rmse"] = math.sqrt(sum(x * x for x in errors) / len(errors)) if errors else None
        result.append(summary)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("protocol", "ledger", "quotes", "exogenous", "shadow"):
        parser.add_argument(f"--{name}", type=Path, required=name != "shadow")
    parser.add_argument("--as-of", type=timestamp)
    args = parser.parse_args()
    protocol = json.loads(args.protocol.read_text(encoding="utf-8-sig"))
    now = args.as_of or datetime.now(timezone.utc)
    if protocol["state"] == "ACTIVE":
        rows = report_active(protocol, args.ledger, args.quotes, args.shadow, args.exogenous, now)
    else:
        rows = []
    print(json.dumps({"state": protocol["state"], "start_date": protocol["start_date"],
                      "as_of_utc": now.isoformat(), "by_province": summarize(rows), "slots": rows}, indent=2))


if __name__ == "__main__":
    main()
