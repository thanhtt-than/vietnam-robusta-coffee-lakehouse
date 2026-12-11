"""Build the input mart for src.ml.factor_forecast.

Grain: one row per province and domestic quote date.

Domestic price: the Mendeley CSV (source_family enriched_csv) until BBW starts
for that province, then BBW only (bbw_coffee, else legacy_api_json for the same
day). Mendeley quotes are not aligned to the same session in every quarter and
BBW is, so a day BBW lacks is left out instead of filled from Mendeley.
London close and USD/VND: the last value on or before the quote date, at most
MAX_FACTOR_AGE_DAYS old; never a later observation.

Sources:
    lakehouse.silver.coffee_prices_daily
    lakehouse.silver.london_futures_daily
    lakehouse.gold.fact_exchange_rate   (USD/VND DAILY CLOSE, usd_vnd_csv, as DM15)
Target:
    lakehouse.gold.mart_robusta_forecast_input_daily

Default is a dry run. --write replaces the target: it is derived data only.
"""
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

COFFEE_TABLE = "lakehouse.silver.coffee_prices_daily"
LONDON_TABLE = "lakehouse.silver.london_futures_daily"
FX_TABLE = "lakehouse.gold.fact_exchange_rate"
TARGET = "lakehouse.gold.mart_robusta_forecast_input_daily"
BBW_PRIORITY = {"bbw_coffee": 1, "legacy_api_json": 2}
MENDELEY = "enriched_csv"
MAX_FACTOR_AGE_DAYS = 5
COLUMNS = ["market_date", "province", "coffee_price_vnd_kg", "coffee_source",
           "london_trade_date", "london_price_usd_ton", "fx_observation_date", "usd_vnd_rate"]


def as_of(left, right, right_date, value, out_value, out_date):
    """Latest right row on or before market_date, dropped when older than the limit."""
    joined = left.join(F.broadcast(right.select(F.col(right_date).cast("date").alias("_d"), F.col(value).alias("_v"))),
                       (F.col("_d") <= F.col("market_date"))
                       & (F.col("_d") >= F.date_sub("market_date", MAX_FACTOR_AGE_DAYS)), "left")
    latest = Window.partitionBy("market_date", "province").orderBy(F.col("_d").desc_nulls_last())
    return (joined.withColumn("_rank", F.row_number().over(latest)).filter("_rank = 1")
            .withColumnRenamed("_d", out_date).withColumn(out_value, F.col("_v").cast("double"))
            .drop("_v", "_rank"))


def build(coffee, london, fx):
    priority = F.create_map(*[F.lit(x) for pair in BBW_PRIORITY.items() for x in pair])
    bbw = (coffee.filter(F.col("source_family").isin(*BBW_PRIORITY))
           .withColumn("_p", priority[F.col("source_family")])
           .withColumn("_rank", F.row_number().over(
               Window.partitionBy("province", "quote_date").orderBy("_p")))
           .filter("_rank = 1").drop("_p", "_rank")
           .withColumn("coffee_source", F.lit("bbw")))
    starts = bbw.groupBy("province").agg(F.min("quote_date").alias("_bbw_start"))
    mendeley = (coffee.filter(F.col("source_family") == MENDELEY).join(starts, "province", "left")
                .filter(F.col("_bbw_start").isNull() | (F.col("quote_date") < F.col("_bbw_start")))
                .drop("_bbw_start").withColumn("coffee_source", F.lit("mendeley")))
    domestic = (bbw.unionByName(mendeley, allowMissingColumns=True)
                .filter(F.col("price_vnd_kg") > 0)
                .select(F.col("quote_date").cast("date").alias("market_date"), "province",
                        F.col("price_vnd_kg").cast("double").alias("coffee_price_vnd_kg"), "coffee_source"))
    mart = as_of(domestic, london.filter(F.col("last_price") > 0), "trade_date", "last_price",
                 "london_price_usd_ton", "london_trade_date")
    mart = as_of(mart, fx.filter(F.col("rate_vnd") > 0), "observation_date", "rate_vnd",
                 "usd_vnd_rate", "fx_observation_date")
    return mart.select(*COLUMNS)


def check(mart):
    duplicates = mart.groupBy("market_date", "province").count().filter("count > 1").count()
    future = mart.filter((F.col("london_trade_date") > F.col("market_date"))
                         | (F.col("fx_observation_date") > F.col("market_date"))).count()
    if duplicates or future:
        raise RuntimeError(f"duplicate keys={duplicates}, future factor rows={future}")
    mart.groupBy("province", "coffee_source").agg(
        F.min("market_date").alias("first"), F.max("market_date").alias("last"), F.count("*").alias("rows"),
        F.sum(F.col("london_price_usd_ton").isNull().cast("int")).alias("no_london"),
        F.sum(F.col("usd_vnd_rate").isNull().cast("int")).alias("no_fx"),
    ).orderBy("province", "first").show(truncate=False)


def main():
    write = "--write" in sys.argv[1:]
    spark = (SparkSession.builder.appName("TLCN-Build-Mart-Robusta-Forecast-Input")
             .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lakehouse.type", "rest")
             .config("spark.sql.catalog.lakehouse.uri", "http://nessie:19120/iceberg/main/")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        fx = (spark.table(FX_TABLE)
              .filter((F.col("currency_pair") == "USD/VND") & (F.col("frequency") == "DAILY")
                      & (F.col("rate_type") == "CLOSE") & (F.col("source") == "usd_vnd_csv"))
              .select(F.col("observation_date").cast("date").alias("observation_date"), "rate_vnd"))
        mart = build(spark.table(COFFEE_TABLE), spark.table(LONDON_TABLE), fx).cache()
        check(mart)
        if write:
            mart.writeTo(TARGET).using("iceberg").createOrReplace()
            print("WRITTEN:", TARGET, spark.table(TARGET).count(), "rows", flush=True)
        else:
            print("DRY RUN:", mart.count(), "rows; pass --write to replace", TARGET, flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
