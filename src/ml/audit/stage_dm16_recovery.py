"""Restore the verified DM16 Parquet to a separate Iceberg staging table."""

import argparse
import hashlib
from pathlib import Path

TABLE = "lakehouse.ml.mart_futures_domestic_spread_recovery_staging"
SHA256 = "ec87573ed4725a7d5e19046a15d69761b3062d121788ab14e90294ca163e5418"
KEY = ("market_date", "province", "price_series_key")
COLUMNS = (
    *KEY, "source_family", "domestic_price_vnd_kg", "domestic_quality_status",
    "domestic_change_pct", "futures_avg_last_price", "futures_avg_change_pct",
    "futures_observation_count", "futures_valid_price_count", "futures_ohlc_review_count",
    "change_gap_percentage_points",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("parquet", type=Path)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if hashlib.sha256(args.parquet.read_bytes()).hexdigest() != SHA256:
        raise ValueError("Input Parquet checksum differs from the verified DM16 export")
    from pyspark.sql import SparkSession, functions as F

    spark = (
        SparkSession.builder.appName("Robusta-DM16-Recovery-Staging")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", "http://nessie:19120/iceberg/main/")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        source = spark.read.parquet(str(args.parquet)).cache()
        expected = source.count()
        if tuple(source.columns) != COLUMNS or expected != 8124:
            raise ValueError("Source schema or row count differs from the verified export")
        if source.where(F.col(KEY[0]).isNull() | F.col(KEY[1]).isNull() | F.col(KEY[2]).isNull()).take(1):
            raise ValueError("Null DM16 grain")
        if source.select(*KEY).distinct().count() != expected:
            raise ValueError("Duplicate DM16 grain")
        print(f"DM16_SOURCE_VERIFIED rows={expected}, columns={len(source.columns)}, sha256={SHA256}", flush=True)
        if args.apply:
            source.createOrReplaceTempView("verified_dm16_export")
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {TABLE} USING iceberg
                TBLPROPERTIES ('robusta.recovery.source-sha256' = '{SHA256}')
                AS SELECT * FROM verified_dm16_export
            """)
            table = spark.table(TABLE)
            count = table.count()
            if table.dtypes != source.dtypes or count != expected:
                raise ValueError("Staging schema or row count differs from source")
            if source.exceptAll(table).take(1) or table.exceptAll(source).take(1):
                raise ValueError("Staging contents differ from source")
            snapshot = spark.sql(f"SELECT snapshot_id FROM {TABLE}.history ORDER BY made_current_at DESC LIMIT 1").first()
            print(f"DM16_STAGING_VERIFIED {TABLE} rows={count}, snapshot={snapshot.snapshot_id}, differences=0", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
