"""Splice and as-of checks for the forecast input mart, on a local Spark session.

Run from the repo root: python -m pytest tests   (without pytest: PYTHONPATH=. python tests/test_forecast_input_mart.py)
"""
from datetime import date, timedelta

import pandas as pd
from pyspark.sql import SparkSession

from src.gold.marts.build_mart_robusta_forecast_input_daily import build

DAYS = [date(2024, 1, 1) + timedelta(days=i) for i in range(14)]   # Monday 1 to Sunday 14


def run_build():
    # Arrow keeps the test data on the JVM side: Python workers crash on some Windows setups.
    spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "false").getOrCreate())
    frame = lambda rows, cols: spark.createDataFrame(pd.DataFrame(rows, columns=cols).astype(  # noqa: E731
        {c: "datetime64[ns]" for c in cols if c.endswith("date")}))
    coffee = ([("enriched_csv", "DAK_LAK", d, 100.0) for d in DAYS]
              + [("bbw_coffee", "DAK_LAK", d, 200.0) for d in DAYS[7:] if d != DAYS[10]]
              + [("legacy_api_json", "DAK_LAK", d, 300.0) for d in DAYS[7:9]]
              + [("enriched_csv", "GIA_LAI", d, 50.0) for d in DAYS[:3]])
    london = [(d, float(i + 1)) for i, d in enumerate(d for d in DAYS if d.weekday() < 5)]
    fx = [(d, 25_000.0) for d in DAYS[:5]]
    mart = build(frame(coffee, ["source_family", "province", "quote_date", "price_vnd_kg"]),
                 frame(london, ["trade_date", "last_price"]), frame(fx, ["observation_date", "rate_vnd"]))
    return {(r.province, r.market_date): r for r in mart.collect()}


def test_mart_splices_sources_and_never_looks_ahead():
    rows = run_build()
    lak = {d: r for (p, d), r in rows.items() if p == "DAK_LAK"}
    assert all(lak[d].coffee_source == "mendeley" and lak[d].coffee_price_vnd_kg == 100 for d in DAYS[:7])
    assert all(lak[d].coffee_source == "bbw" and lak[d].coffee_price_vnd_kg == 200 for d in DAYS[7:] if d != DAYS[10])
    assert DAYS[10] not in lak                                      # a BBW gap is not filled from Mendeley
    assert lak[date(2024, 1, 13)].london_price_usd_ton == 10.0      # Saturday gets Friday's close
    assert lak[DAYS[4]].usd_vnd_rate == 25_000.0
    assert lak[DAYS[11]].usd_vnd_rate is None                       # FX older than 5 days is dropped
    assert len([1 for p, _ in rows if p == "GIA_LAI"]) == 3         # provinces without BBW keep Mendeley


if __name__ == "__main__":
    test_mart_splices_sources_and_never_looks_ahead()
    print("PASS test_mart_splices_sources_and_never_looks_ahead")
