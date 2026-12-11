#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Export Gold Data Marts from Iceberg to local Parquet files for Streamlit.

This script is read-only with respect to Iceberg: it reads Gold tables and
overwrites only the dashboard/data/<mart_name> Parquet export directories.
"""

import sys
from pathlib import Path
from pyspark.sql import SparkSession

MARTS = [
    # Existing dashboard marts
    "mart_coffee_market_daily",
    "mart_coffee_price_trends",
    "mart_futures_domestic_spread",
    "mart_coffee_production_annual",
    "mart_coffee_export_annual",
    "mart_weather_price_impact",
    "mart_fuel_price_impact",
    # Final deep-analysis marts
    "mart_coffee_supply_demand",              # DM11
    "mart_robusta_fx_price_transmission",     # DM15
    "mart_robusta_ml_features_daily",         # DM16
    "mart_robusta_forecast_input_daily",      # input of src/ml/factor_forecast.py
]

OUTPUT = Path("/workspace/dashboard/data")


def export_mart(spark, frame, destination, name):
    expected = frame.count()
    if expected == 0:
        raise RuntimeError(f"Empty source: {name}")
    frame.write.mode("overwrite").parquet(str(destination))
    exported = spark.read.parquet(str(destination))
    actual = exported.count()
    if actual != expected:
        raise RuntimeError(f"Export mismatch: {name}, expected={expected}, actual={actual}")
    print(f"EXPORT_PASSED: {name} | ROWS: {actual}", flush=True)
    return exported


def main():
    spark = (
        SparkSession.builder
        .appName("Export-Gold-Marts-For-Streamlit")
        .config(
            "spark.sql.catalog.lakehouse",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config(
            "spark.sql.catalog.lakehouse.uri",
            "http://nessie:19120/iceberg/main/",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        OUTPUT.mkdir(parents=True, exist_ok=True)

        names = sys.argv[1:] or MARTS  # pass mart names to export only those
        unknown = set(names) - set(MARTS)
        if unknown:
            raise SystemExit(f"Unknown marts: {sorted(unknown)}")
        for name in names:
            table = f"lakehouse.gold.{name}"
            destination = str(OUTPUT / name)

            print(f"EXPORT_START: {name}", flush=True)
            export_mart(spark, spark.table(table), destination, name)

        print(f"ALL_{len(names)}_DASHBOARD_EXPORTS_PASSED", flush=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
