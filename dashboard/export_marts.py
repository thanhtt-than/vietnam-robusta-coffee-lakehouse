#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Export Gold Data Marts from Iceberg to local Parquet files for Streamlit.

This script is read-only with respect to Iceberg: it reads Gold tables and
overwrites only the dashboard/data/<mart_name> Parquet export directories.
"""

import argparse
from pathlib import Path
from pyspark.sql import SparkSession

from data_marts import GOLD_MARTS

RESEARCH_MART = "mart_robusta_ml_features_daily"  # DM16
FORECAST_INPUT = "mart_robusta_forecast_input_daily"  # input of src/ml/factor_forecast.py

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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--include-ml-features",
        action="store_true",
        help="Also export the legacy DM16 research table.",
    )
    parser.add_argument("names", nargs="*", help="Export only these marts.")
    args = parser.parse_args()
    unknown = set(args.names) - {*GOLD_MARTS, RESEARCH_MART, FORECAST_INPUT}
    if unknown:
        parser.error(f"unknown marts: {sorted(unknown)}")
    marts = args.names or ((*GOLD_MARTS, RESEARCH_MART) if args.include_ml_features else GOLD_MARTS)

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

        frames = {name: spark.table(f"lakehouse.gold.{name}") for name in marts}
        for name, frame in frames.items():
            print(f"EXPORT_START: {name}", flush=True)
            export_mart(spark, frame, OUTPUT / name, name)

        print(f"ALL_{len(marts)}_DASHBOARD_EXPORTS_PASSED", flush=True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
