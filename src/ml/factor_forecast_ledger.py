"""Prospective ledger for src.ml.factor_forecast: record each run's forecasts, score them later.

Issue: every forecast of the latest run whose origin quote is at most MAX_ORIGIN_AGE_DAYS old
(Vietnam time) and is still the newest captured BBW quote for that province. A run on stale
input issues nothing.
Score: the target is the h-th BBW quote date after the origin. Its price is the first capture
of that date. A forecast whose target was already captured before it was issued is marked
void, never scored. Naive (origin price) is scored on the same rows.

Run after src.ml.factor_forecast and src.ml.audit.export_bbw_versions:
    python -m src.ml.factor_forecast_ledger --runs output/ml/factor_forecast \\
        --quotes output/ml/bbw_quote_versions.csv --ledger output/ml/factor_forecast_ledger.sqlite
"""
import argparse
import json
import sqlite3
from contextlib import closing
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd

from src.ml.baselines.forward_price import VN_TIME, read_quotes

MAX_ORIGIN_AGE_DAYS = 2
SCHEMA = """
CREATE TABLE IF NOT EXISTS factor_forecasts (
    province TEXT NOT NULL,
    origin_date TEXT NOT NULL,
    horizon INTEGER NOT NULL CHECK (horizon IN (1, 5, 20)),
    run_id TEXT NOT NULL,
    model TEXT NOT NULL,
    issued_at_utc TEXT NOT NULL,
    origin_price_vnd_kg REAL NOT NULL,
    london_trade_date TEXT,
    predicted_vnd_kg REAL NOT NULL,
    lo80_vnd_kg REAL NOT NULL,
    hi80_vnd_kg REAL NOT NULL,
    p_drop5 REAL,
    target_date TEXT,
    actual_vnd_kg REAL,
    actual_seen_at_utc TEXT,
    actual_version TEXT,
    scored_at_utc TEXT,
    void_reason TEXT,
    abs_error_vnd_kg REAL GENERATED ALWAYS AS (ABS(actual_vnd_kg - predicted_vnd_kg)) VIRTUAL,
    naive_abs_error_vnd_kg REAL GENERATED ALWAYS AS (ABS(actual_vnd_kg - origin_price_vnd_kg)) VIRTUAL,
    inside_80 INTEGER GENERATED ALWAYS AS (actual_vnd_kg BETWEEN lo80_vnd_kg AND hi80_vnd_kg) VIRTUAL,
    PRIMARY KEY (province, origin_date, horizon)
)"""
SUMMARY = """
SELECT horizon, COUNT(*), COUNT(actual_vnd_kg), COUNT(void_reason),
       AVG(abs_error_vnd_kg), AVG(naive_abs_error_vnd_kg), AVG(inside_80)
FROM factor_forecasts GROUP BY horizon ORDER BY horizon"""


def province_quotes(quotes, province):
    return quotes.loc[quotes.province.eq(province) & quotes.series_code.eq("COFFEE/" + province)]


def forecast_rows(run_dir):
    """(province, origin_date, horizon, model, point, lo80, hi80, p_drop5, origin price, London date)."""
    latest = pd.read_csv(run_dir / "latest_forecast.csv")
    for r in latest.itertuples():
        base = (r.province, str(r.last_quote_date)[:10])
        tail = (float(r.last_price_vnd_kg), None if pd.isna(r.london_trade_date) else str(r.london_trade_date)[:10])
        yield (*base, 1, "london_passthrough", r.next_vnd_kg, r.next_lo80_vnd_kg, r.next_hi80_vnd_kg, None, *tail)
        for h in (5, 20):
            yield (*base, h, getattr(r, f"h{h}_model"), getattr(r, f"h{h}_q50_vnd_kg"),
                   getattr(r, f"h{h}_q10_vnd_kg"), getattr(r, f"h{h}_q90_vnd_kg"), getattr(r, f"h{h}_p_drop5"), *tail)


def score(connection, quotes, now):
    scored = voided = 0
    pending = connection.execute("""
        SELECT province, origin_date, horizon, issued_at_utc FROM factor_forecasts
        WHERE scored_at_utc IS NULL""").fetchall()
    for province, origin, horizon, issued_at in pending:
        later = province_quotes(quotes, province)
        later = later.loc[later.date.gt(date.fromisoformat(origin))]
        dates = sorted(later.date.unique())
        if len(dates) < horizon:
            continue
        target = later.loc[later.date.eq(dates[horizon - 1])]
        first = target.loc[target.seen_at.eq(target.seen_at.min())]
        if first.price.nunique() != 1:
            continue  # conflicting first captures: leave pending for review
        actual = first.iloc[0]
        key = (province, origin, horizon)
        if actual.seen_at <= pd.Timestamp(issued_at):
            connection.execute("""
                UPDATE factor_forecasts SET target_date = ?, void_reason = 'target_known_before_issue',
                    scored_at_utc = ? WHERE province = ? AND origin_date = ? AND horizon = ?""",
                (actual.date.isoformat(), now.isoformat(), *key))
            voided += 1
            continue
        connection.execute("""
            UPDATE factor_forecasts SET target_date = ?, actual_vnd_kg = ?, actual_seen_at_utc = ?,
                actual_version = ?, scored_at_utc = ?
            WHERE province = ? AND origin_date = ? AND horizon = ?""",
            (actual.date.isoformat(), float(actual.price), actual.seen_at.isoformat(),
             actual.version_sha256, now.isoformat(), *key))
        scored += 1
    return scored, voided


def issue(connection, run_dir, quotes, now):
    run_id = json.loads((run_dir / "run.json").read_text(encoding="utf-8"))["run_id"]
    today = now.astimezone(VN_TIME).date()
    issued = skipped = 0
    for row in forecast_rows(run_dir):
        province, origin = row[0], date.fromisoformat(row[1])
        newer = province_quotes(quotes, province).date.gt(origin).any()
        if (today - origin).days > MAX_ORIGIN_AGE_DAYS or newer:
            skipped += 1  # stale input: the forecast would not be for the next unknown quote
            continue
        issued += connection.execute("""
            INSERT INTO factor_forecasts (province, origin_date, horizon, model, predicted_vnd_kg,
                lo80_vnd_kg, hi80_vnd_kg, p_drop5, origin_price_vnd_kg, london_trade_date,
                run_id, issued_at_utc)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (province, origin_date, horizon) DO NOTHING""",
            (*row, run_id, now.isoformat())).rowcount
    return issued, skipped


def update(connection, run_dir, quotes, now):
    """Score pending rows first, then issue the run's forecasts; one transaction."""
    connection.execute(SCHEMA)
    with connection:
        scored, voided = score(connection, quotes, now)
        issued, skipped = issue(connection, run_dir, quotes, now) if run_dir else (0, 0)
    return dict(issued=issued, skipped=skipped, scored=scored, voided=voided)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--runs", type=Path, required=True, help="factor_forecast output folder with latest.txt")
    parser.add_argument("--quotes", type=Path, required=True, help="CSV from src.ml.audit.export_bbw_versions")
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--score-only", action="store_true")
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    run_dir = None if args.score_only else args.runs / (args.runs / "latest.txt").read_text(encoding="utf-8").strip()
    quotes = read_quotes(args.quotes, now)
    args.ledger.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(args.ledger)) as connection:
        counts = update(connection, run_dir, quotes, now)
        summary = connection.execute(SUMMARY).fetchall()
    print("LEDGER", counts)
    for h, total, scored, void, mae, naive, cover in summary:
        print(f"+{h}: issued {total}, scored {scored}, void {void}, MAE {mae}, naive MAE {naive}, inside 80% {cover}")


if __name__ == "__main__":
    main()
