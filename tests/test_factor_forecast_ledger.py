"""Issue and scoring checks for src.ml.factor_forecast_ledger.

Run from the repo root: python -m pytest tests   (without pytest: PYTHONPATH=. python tests/test_factor_forecast_ledger.py)
"""
import json
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.ml.factor_forecast_ledger import update

ISSUE_AT = datetime(2026, 9, 6, 19, 0, tzinfo=timezone.utc)   # 02:00 on 07/09 Vietnam time


def run_dir(folder, origins):
    folder.mkdir()
    (folder / "run.json").write_text(json.dumps({"run_id": "r1"}), encoding="utf-8")
    rows = [{"province": p, "last_quote_date": d, "last_price_vnd_kg": 100.0, "london_trade_date": d,
             "next_vnd_kg": 101.0, "next_lo80_vnd_kg": 99.0, "next_hi80_vnd_kg": 103.0,
             **{f"h{h}_{k}": v for h in (5, 20) for k, v in
                (("model", "vol_scaled_quantiles"), ("q50_vnd_kg", 102.0), ("q10_vnd_kg", 90.0),
                 ("q90_vnd_kg", 110.0), ("p_drop5", 0.1))}} for p, d in origins.items()]
    pd.DataFrame(rows).to_csv(folder / "latest_forecast.csv", index=False)
    return folder


def quotes(rows):
    """rows: (province, quote date, price, first seen at UTC)."""
    frame = pd.DataFrame(rows, columns=["province", "date", "price", "seen_at"])
    frame["date"] = pd.to_datetime(frame.date).dt.date
    frame["seen_at"] = pd.to_datetime(frame.seen_at, utc=True)
    frame["series_code"] = "COFFEE/" + frame.province
    frame["version_sha256"] = [f"v{i}" for i in range(len(frame))]
    return frame


def test_issue_then_score_only_from_quotes_captured_after_issue():
    with tempfile.TemporaryDirectory() as tmp, sqlite3.connect(":memory:") as db:
        run = run_dir(Path(tmp) / "run", {"DAK_LAK": "2026-09-06", "GIA_LAI": "2026-09-06", "LAM_DONG": "2026-08-01"})
        known = quotes([("DAK_LAK", "2026-09-06", 100, "2026-09-06 03:00"),
                        ("GIA_LAI", "2026-09-06", 100, "2026-09-06 03:00"),
                        ("GIA_LAI", "2026-09-07", 104, "2026-09-06 18:00")])   # already captured before issue
        counts = update(db, run, known, ISSUE_AT)
        assert counts["issued"] == 3                    # DAK_LAK only: Gia Lai has a newer quote, Lam Dong is stale
        assert counts["skipped"] == 6
        assert update(db, run, known, ISSUE_AT)["issued"] == 0     # rerun does not duplicate

        later = pd.concat([known, quotes([("DAK_LAK", "2026-09-07", 102, "2026-09-07 02:00"),
                                          ("DAK_LAK", "2026-09-07", 999, "2026-09-07 09:00")])])
        counts = update(db, None, later, datetime(2026, 9, 8, tzinfo=timezone.utc))
        assert counts["scored"] == 1 and counts["voided"] == 0
        row = db.execute("""SELECT target_date, actual_vnd_kg, abs_error_vnd_kg, naive_abs_error_vnd_kg, inside_80
                            FROM factor_forecasts WHERE horizon = 1""").fetchone()
        assert row == ("2026-09-07", 102.0, 1.0, 2.0, 1)          # first capture wins over the 999 revision
        assert db.execute("SELECT COUNT(*) FROM factor_forecasts WHERE scored_at_utc IS NULL").fetchone()[0] == 2


def test_target_captured_before_issue_is_void():
    with tempfile.TemporaryDirectory() as tmp, sqlite3.connect(":memory:") as db:
        run = run_dir(Path(tmp) / "run", {"DAK_LAK": "2026-09-06"})
        update(db, run, quotes([("DAK_LAK", "2026-09-06", 100, "2026-09-06 03:00")]), ISSUE_AT)
        db.execute("UPDATE factor_forecasts SET issued_at_utc = '2026-09-07T05:00:00+00:00'")   # a late issue
        late = quotes([("DAK_LAK", "2026-09-07", 102, "2026-09-07 02:00")])
        assert update(db, None, late, datetime(2026, 9, 8, tzinfo=timezone.utc))["voided"] == 1
        assert db.execute("SELECT actual_vnd_kg, void_reason FROM factor_forecasts WHERE horizon = 1"
                          ).fetchone() == (None, "target_known_before_issue")


if __name__ == "__main__":
    for name, test in list(globals().items()):
        if name.startswith("test_"):
            test()
            print("PASS", name)
