"""Open-Meteo revisions vs real conflicts in Silver weather, on a local Spark session."""
from datetime import date

import pandas as pd
from pyspark.sql import SparkSession

from src.iceberg.silver_weather_daily import NUMERICS, canonicalize


def rows(spark, records):
    base = {"source_series_id": "s", "source": "open_meteo_archive_dak_lak", "province": "DAK_LAK",
            "observation_date": date(2026, 12, 6), "latitude": 12.7, "longitude": 108.0, "elevation_m": 500.0,
            "source_timezone": "Asia/Bangkok", "weather_code": 51, "record_position": 0,
            **{k: 1.0 for k in NUMERICS}}
    frame = pd.DataFrame([{**base, **r} for r in records])
    return {r.observation_date: r for r in canonicalize(spark.createDataFrame(frame)).collect()}


def test_refresh_revision_passes_with_latest_value():
    spark = (SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "false").getOrCreate())
    json = "open_meteo_json_daily"
    out = rows(spark, [
        {"record_id": "a", "record_type": json, "rain_sum": 0.7,
         "object_key": "w/ingestion_date=2026-12-06/batch_id=20261206t062001z/raw/x.json"},
        {"record_id": "b", "record_type": json, "rain_sum": 1.4,
         "object_key": "w/ingestion_date=2026-12-08/batch_id=20261208t032115z/raw/x.json"},
        {"record_id": "c", "record_type": json, "rain_sum": 1.4, "observation_date": date(2026, 12, 7),
         "object_key": "w/ingestion_date=2026-12-07/batch_id=20261207t045129z/raw/x.json"},
        {"record_id": "d", "record_type": "open_meteo_csv_daily", "rain_sum": 9.0, "observation_date": date(2026, 12, 7),
         "object_key": "w/ingestion_date=2026-12-01/batch_id=20261201t000000z/raw/x.csv"},
    ])
    revised = out[pd.Timestamp("2026-12-06").date()]
    assert revised.quality_status == "PASS" and revised.rain_sum == 1.4 and revised.distinct_measurement_count == 2
    assert out[pd.Timestamp("2026-12-07").date()].quality_status == "MEASUREMENT_CONFLICT_REVIEW"  # CSV vs JSON
