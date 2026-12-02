"""Exercise the Dashboard exporter against a pinned spread snapshot and Parquet rollback."""

import argparse
import hashlib
from pathlib import Path

TABLE = "lakehouse.ml.mart_futures_domestic_spread_recovery_staging"
SNAPSHOT = "945896601925421569"
REFERENCE_SHA = "ec87573ed4725a7d5e19046a15d69761b3062d121788ab14e90294ca163e5418"
KEY = ["market_date", "province", "price_series_key"]


def check_equal(left, right):
    if left.schema != right.schema:
        raise ValueError(f"Export schemas differ: {left.schema} vs {right.schema}")
    for name, frame in (("snapshot", left), ("parquet", right)):
        count = frame.count()
        if count != 8124 or frame.dropna(subset=KEY).count() != count or frame.select(*KEY).distinct().count() != count:
            raise ValueError(f"Unexpected count or grain in {name} export")
    left_only = left.exceptAll(right).count()
    right_only = right.exceptAll(left).count()
    if left_only or right_only:
        raise ValueError(f"Export values differ: snapshot_only={left_only}, parquet_only={right_only}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog-ref", required=True, help="Pinned Nessie main@hash ref")
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if hashlib.sha256(args.reference.read_bytes()).hexdigest() != REFERENCE_SHA:
        raise ValueError("Unexpected DM16 reference checksum")

    from pyspark.sql import SparkSession
    from export_marts import export_mart

    spark = (
        SparkSession.builder.appName("Robusta-DM16-Consumer-Test")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", f"http://nessie:19120/iceberg/{args.catalog_ref}/")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        reference = spark.read.parquet(str(args.reference))
        snapshot = spark.read.option("snapshot-id", SNAPSHOT).table(TABLE)
        compare = args.output / "verified-reference"
        consumer_output = args.output / "consumer"
        expected = export_mart(spark, reference, compare, "dm16_parquet_reference")
        actual = export_mart(spark, snapshot, consumer_output, "dm16_pinned_snapshot")
        check_equal(actual, expected)
        print(f"DM16_CONSUMER_PASSED ref={args.catalog_ref} snapshot={SNAPSHOT} rows=8124 columns=13 differences=0", flush=True)
        reverted = export_mart(spark, reference, consumer_output, "dm16_rollback_to_parquet")
        check_equal(reverted, expected)
        print("DM16_ROLLBACK_PASSED rows=8124 columns=13 differences=0", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
