"""Reproduce price features/labels, joining only the recovered spread staging table."""

import argparse
from pathlib import Path

SPREAD = "lakehouse.ml.mart_futures_domestic_spread_recovery_staging"
TARGET = "lakehouse.ml.mart_robusta_ml_features_daily_trial"
SPREAD_COLUMNS = (
    "futures_avg_last_price", "futures_avg_change_pct", "futures_observation_count",
    "futures_valid_price_count", "futures_ohlc_review_count", "change_gap_percentage_points",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("price_snapshot", type=Path)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    from pyspark.sql import SparkSession, Window, functions as F

    spark = (
        SparkSession.builder.appName("Robusta-DM16-Trial")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", "http://nessie:19120/iceberg/main/")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        schema = """
            observation_date DATE, province_code STRING, province STRING, price_vnd_kg DOUBLE,
            lag_1 DOUBLE, lag_7 DOUBLE, rolling_mean_7 DOUBLE, rolling_std_7 DOUBLE,
            target_h1 DOUBLE, target_h7 DOUBLE, target_date_h1 DATE, target_date_h7 DATE
        """
        reference = spark.read.schema(schema).option("header", True).option("mode", "FAILFAST").csv(
            str(args.price_snapshot)
        ).cache()
        key = ["province_code", "observation_date"]
        series = spark.table(SPREAD).where("source_family = 'bbw_coffee'").select(
            F.col("province").alias("province_code"), "price_series_key",
            F.col("market_date").alias("observation_date"), *SPREAD_COLUMNS,
        ).cache()
        mapping = series.select("province_code", "price_series_key").distinct()
        if mapping.groupBy("province_code").count().where("count <> 1").take(1):
            raise ValueError("BBW staging has multiple series per province")
        if series.groupBy(*key).count().where("count <> 1").take(1):
            raise ValueError("BBW staging has duplicate date/province")
        prices = reference.select(*key, "province", "price_vnd_kg")
        trial = prices.join(mapping, "province_code", "left")
        grain = [*key, "price_series_key"]
        null_keys = trial.where(F.col(grain[0]).isNull() | F.col(grain[1]).isNull() | F.col(grain[2]).isNull()).count()
        total = trial.count()
        duplicates = total - trial.select(*grain).distinct().count()
        if total != 2403 or null_keys or duplicates:
            raise ValueError(f"Unexpected trial grain: rows={total}, null_keys={null_keys}, duplicates={duplicates}")

        window = Window.partitionBy("province_code", "price_series_key").orderBy("observation_date")
        history = window.rowsBetween(-7, -1)
        trial = (
            trial.withColumn("lag_1", F.lag("price_vnd_kg", 1).over(window))
            .withColumn("lag_7", F.lag("price_vnd_kg", 7).over(window))
            .withColumn("rolling_mean_7", F.avg("price_vnd_kg").over(history))
            .withColumn("rolling_std_7", F.stddev_samp("price_vnd_kg").over(history))
            .withColumn("target_h1", F.lead("price_vnd_kg", 1).over(window))
            .withColumn("target_h7", F.lead("price_vnd_kg", 7).over(window))
            .withColumn("target_date_h1", F.lead("observation_date", 1).over(window))
            .withColumn("target_date_h7", F.lead("observation_date", 7).over(window))
            .join(series, grain, "left")
            .withColumn("data_quality_status", F.lit("SENSITIVITY_ONLY_NO_SPREAD_AVAILABLE_AT"))
            .cache()
        )
        joined = trial.alias("trial").join(reference.alias("reference"), key)
        comparisons = {}
        for column in reference.columns:
            if column in key:
                continue
            left, right = F.col(f"trial.{column}"), F.col(f"reference.{column}")
            match = left.eqNullSafe(right)
            if column == "rolling_std_7":
                match = match | F.coalesce(F.abs(left - right) <= 1e-8, F.lit(False))
            comparisons[column] = (~match).cast("int")
        mismatches = joined.agg(*(F.sum(value).alias(column) for column, value in comparisons.items())).first()
        print("TRIAL_SCHEMA", trial.schema.simpleString(), flush=True)
        print("TRIAL_GRAIN", total, "null_keys", null_keys, "duplicate_rows", duplicates, flush=True)
        print("TRIAL_V1_MISMATCHES", mismatches.asDict(), flush=True)
        if any(mismatches.asDict().values()) or joined.count() != total or trial.count() != total:
            raise ValueError("Trial failed previous price dry-run reconciliation")
        coverage = trial.groupBy("province_code", "price_series_key").agg(
            F.count("*").alias("rows"),
            F.min("observation_date").alias("first_date"), F.max("observation_date").alias("last_date"),
            F.count("futures_avg_last_price").alias("with_spread"),
            F.count("target_h1").alias("labels_h1"), F.count("target_h7").alias("labels_h7"),
        ).orderBy("province_code")
        print("TRIAL_COVERAGE", [r.asDict() for r in coverage.collect()], flush=True)
        if args.apply:
            trial.createOrReplaceTempView("verified_dm16_trial")
            spark.sql(f"CREATE TABLE IF NOT EXISTS {TARGET} USING iceberg AS SELECT * FROM verified_dm16_trial")
            stored = spark.table(TARGET)
            if stored.dtypes != trial.dtypes or stored.count() != total:
                raise ValueError("Trial staging schema or row count differs")
            if trial.exceptAll(stored).take(1) or stored.exceptAll(trial).take(1):
                raise ValueError("Trial staging rows differ")
            snapshot_id = spark.sql(
                f"SELECT snapshot_id FROM {TARGET}.history ORDER BY made_current_at DESC LIMIT 1"
            ).first().snapshot_id
            print("TRIAL_STAGING_VERIFIED", TARGET, "snapshot", snapshot_id, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
