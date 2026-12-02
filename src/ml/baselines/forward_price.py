"""Issue and score prospective BBW price baselines using captured API snapshots."""

import argparse
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

VN_TIME = timezone(timedelta(hours=7))
PROVINCES = {"DAK_LAK", "DAK_NONG", "GIA_LAI", "LAM_DONG"}


def read_quotes(path, now):
    quotes = pd.read_csv(path)
    if not {"series_code", "currency", "unit"}.issubset(quotes.columns):
        raise ValueError("Re-export BBW versions to include series_code, currency, and unit.")
    quotes = quotes.loc[quotes.timestamp_source.eq("API_RESPONSE")].copy()
    quotes["seen_at"] = pd.to_datetime(quotes.first_seen_at_utc, utc=True)
    quotes["date"] = pd.to_datetime(quotes.observation_date, format="%Y-%m-%d").dt.date
    quotes["price"] = pd.to_numeric(quotes.price_vnd_kg)
    quotes = quotes.loc[
        quotes.province.isin(PROVINCES) & quotes.price.gt(0)
        & quotes.series_code.notna() & quotes.currency.eq("VND") & quotes.unit.eq("VND/KG")
        & quotes.seen_at.le(now) & quotes.date.le(now.astimezone(VN_TIME).date())
    ]
    return quotes.sort_values(["seen_at", "version_sha256"])


def update_ledger(connection, quotes, now, *, issue_new=True):
    connection.execute("""
        CREATE TABLE IF NOT EXISTS price_forecasts (
            province TEXT NOT NULL,
            observation_date TEXT NOT NULL,
            horizon INTEGER NOT NULL CHECK (horizon IN (1, 7)),
            issued_at_utc TEXT NOT NULL,
            input_seen_at_utc TEXT NOT NULL,
            input_version TEXT NOT NULL,
            predicted_vnd_kg REAL NOT NULL,
            target_date TEXT,
            actual_seen_at_utc TEXT,
            actual_version TEXT,
            actual_vnd_kg REAL,
            scored_at_utc TEXT,
            PRIMARY KEY (province, observation_date, horizon)
        )
    """)
    issued = scored = 0
    with connection:
        connection.execute("BEGIN IMMEDIATE")
        columns = {column[1] for column in connection.execute("PRAGMA table_xinfo(price_forecasts)")}
        if "series_code" not in columns:
            connection.execute("ALTER TABLE price_forecasts ADD COLUMN series_code TEXT")
        if "status" not in columns:
            connection.execute("""
                ALTER TABLE price_forecasts ADD COLUMN status TEXT GENERATED ALWAYS AS (
                    CASE WHEN scored_at_utc IS NULL THEN 'PENDING' ELSE 'SCORED' END
                ) VIRTUAL
            """)
        if "abs_error_vnd_kg" not in columns:
            connection.execute("""
                ALTER TABLE price_forecasts ADD COLUMN abs_error_vnd_kg REAL GENERATED ALWAYS AS (
                    ABS(actual_vnd_kg - predicted_vnd_kg)
                ) VIRTUAL
            """)
        input_series = quotes.set_index("version_sha256").series_code.to_dict()
        pending = connection.execute("""
            SELECT province, observation_date, horizon, issued_at_utc, input_version, series_code
            FROM price_forecasts WHERE status = 'PENDING'
        """).fetchall()
        for province, origin, horizon, issued_at, input_version, series in pending:
            series = series or input_series.get(input_version)
            if not series:
                continue
            connection.execute("""
                UPDATE price_forecasts SET series_code = ?
                WHERE province = ? AND observation_date = ? AND horizon = ? AND series_code IS NULL
            """, (series, province, origin, horizon))
            local_date = pd.Timestamp(issued_at).tz_convert(VN_TIME).date()
            matching = quotes.loc[
                quotes.province.eq(province)
                & quotes.series_code.eq(series)
                & quotes.date.gt(datetime.fromisoformat(origin).date())
                & quotes.date.ge(local_date)
            ]
            known_dates = matching.loc[matching.seen_at.le(pd.Timestamp(issued_at)), "date"]
            subsequent = matching.loc[~matching.date.isin(known_dates)]
            target_dates = sorted(subsequent.date.unique())
            if len(target_dates) < horizon:
                continue
            target = subsequent.loc[subsequent.date.eq(target_dates[horizon - 1])]
            first_capture = target.loc[target.seen_at.eq(target.seen_at.min())]
            if first_capture.price.nunique() != 1:
                continue
            actual = first_capture.iloc[0]
            connection.execute("""
                UPDATE price_forecasts
                SET target_date = ?, actual_seen_at_utc = ?, actual_version = ?,
                    actual_vnd_kg = ?, scored_at_utc = ?
                WHERE province = ? AND observation_date = ? AND horizon = ? AND status = 'PENDING'
            """, (
                actual.date.isoformat(), actual.seen_at.isoformat(), actual.version_sha256,
                float(actual.price), now.isoformat(), province, origin, horizon,
            ))
            scored += 1

        today = now.astimezone(VN_TIME).date()
        # Only issue from a same-day quote. Older captures still support scoring.
        latest = quotes.loc[
            quotes.date.eq(today) & quotes.series_code.eq("COFFEE/" + quotes.province)
        ].drop_duplicates("province", keep="last")
        for quote in latest.itertuples() if issue_new else ():
            for horizon in (1, 7):
                result = connection.execute("""
                    INSERT INTO price_forecasts (
                        province, observation_date, horizon, issued_at_utc,
                        input_seen_at_utc, input_version, predicted_vnd_kg, series_code
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (province, observation_date, horizon) DO NOTHING
                """, (
                    quote.province, quote.date.isoformat(), horizon, now.isoformat(),
                    quote.seen_at.isoformat(), quote.version_sha256, float(quote.price), quote.series_code,
                ))
                issued += result.rowcount
    return issued, scored


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quotes", type=Path, required=True)
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--score-only", action="store_true", help="Score existing forecasts without issuing new ones")
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    quotes = read_quotes(args.quotes, now)
    args.ledger.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(args.ledger)) as connection:
        issued, scored = update_ledger(connection, quotes, now, issue_new=not args.score_only)
        total, pending = connection.execute("""
            SELECT COUNT(*), COUNT(*) - COUNT(scored_at_utc) FROM price_forecasts
        """).fetchone()
        by_horizon = connection.execute("""
            SELECT horizon, COUNT(abs_error_vnd_kg), COUNT(*), AVG(abs_error_vnd_kg)
            FROM price_forecasts GROUP BY horizon ORDER BY horizon
        """).fetchall()
    print(f"Issued: {issued}, scored: {scored}, pending: {pending}, total: {total}")
    for horizon, count, issued_count, mae in by_horizon:
        formatted_mae = f"{mae:.2f} VND/kg" if mae is not None else "N/A"
        print(f"+{horizon}: scored {count}/{issued_count}, MAE {formatted_mae}")


if __name__ == "__main__":
    main()
