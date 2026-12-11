"""Build, reconcile, and optionally publish the three consolidated Gold marts."""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from build_mart_coffee_price_trends import build_price_base, calculate_price_kpis
from build_mart_coffee_price_trends import load_sources, validate_price_trends
from build_mart_coffee_supply_demand_snapshot import build_supply_demand_snapshot
from build_mart_futures_domestic_spread import build_futures_domestic_spread
from build_mart_robusta_fx_price_transmission import build_fx_price_transmission, historical_futures
from build_mart_weather_price_impact import build_weather_price_impact

GOLD = "lakehouse.gold"
PRICE_KEYS = ["market_date", "province", "price_series_key"]
PSD_KEYS = ["country_code", "commodity_code", "market_year"]
TARGETS = {
    "price": f"{GOLD}.mart_coffee_price_weather_candidate",
    "international": f"{GOLD}.mart_robusta_international_candidate",
    "supply": f"{GOLD}.mart_coffee_supply_demand_snapshot_candidate",
}
PUBLISHED_TARGETS = {
    "price": f"{GOLD}.mart_coffee_price_weather",
    "international": f"{GOLD}.mart_robusta_international",
    "supply": f"{GOLD}.mart_coffee_supply_demand_snapshot",
}
WEATHER_ALIASES = {
    "price_change_pct": "weather_price_change_pct",
    "price_quality_status": "quality_status",
}
SPREAD_ALIASES = {"futures_avg_last_price": "futures_price_usd_per_tonne"}


def compare_rows(candidate, reference, label, aliases=None, *, strict=True):
    """Compare all columns of a reference frame, with optional candidate aliases."""
    aliases = aliases or {}
    projection = candidate.select(*[F.col(aliases.get(c, c)).alias(c) for c in reference.columns])
    only_candidate = projection.exceptAll(reference).count()
    only_reference = reference.exceptAll(projection).count()
    print(f"COMPARE {label}: candidate_only={only_candidate}, reference_only={only_reference}", flush=True)
    if strict and (only_candidate or only_reference):
        raise RuntimeError(f"Data differs from {label}; review the flagged output before cutover.")


def require_unique(frame, keys, label):
    rows = frame.count()
    nulls = frame.filter(F.greatest(*[F.col(k).isNull().cast("int") for k in keys]) == 1).count()
    duplicates = rows - frame.select(*keys).distinct().count()
    print(f"KEYS {label}: rows={rows}, null_keys={nulls}, duplicates={duplicates}", flush=True)
    if not rows or nulls or duplicates:
        raise RuntimeError(f"Invalid grain in {label}")
    return rows


def combine_price_weather(trends, weather):
    comparable = [*PRICE_KEYS, "price_fact_key", "source_family", "coffee_price_vnd_kg", "quality_status"]
    compare_rows(
        trends,
        weather.select(*[
            F.col("price_quality_status").alias(c) if c == "quality_status" else F.col(c)
            for c in comparable
        ]),
        "price/weather grain and underlying Gold prices",
    )
    # The historical weather mart computes a separate return without the trend gap reset.
    weather_columns = [c for c in weather.columns if c not in comparable and c not in WEATHER_ALIASES]
    return trends.join(
        weather.select(
            *PRICE_KEYS, *weather_columns, F.col("price_change_pct").alias("weather_price_change_pct")
        ),
        PRICE_KEYS,
        "left",
    )


def price_candidate(spark):
    sources = load_sources(spark)
    if sources is None:
        raise RuntimeError("Missing source tables for price trends.")
    base = build_price_base(sources)
    trends = calculate_price_kpis(base)
    validate_price_trends(base, trends)
    weather, _ = build_weather_price_impact(spark)
    combined = combine_price_weather(trends, weather)
    print("WEATHER_AVAILABLE_ROWS:", combined.filter(F.col("weather_station_count") > 0).count(), flush=True)
    return combined


def international_candidate(spark):
    futures = historical_futures(spark)
    spread, _ = build_futures_domestic_spread(spark, futures=futures)
    fx, _ = build_fx_price_transmission(spark, spread, futures=futures)
    combined = fx.join(spread.select(*PRICE_KEYS, "change_gap_percentage_points"), PRICE_KEYS, "inner")
    compare_rows(combined, spread, "fresh domestic/London spread", SPREAD_ALIASES)
    print("INTERNATIONAL_ROWS_WITHOUT_FX_VALUE:", combined.filter(F.col("fx_rate_vnd_per_usd").isNull()).count(),
          flush=True)
    return combined


def compare_legacy(spark, name, candidate):
    references = {
        "price": [
            ("mart_coffee_price_trends", {}),
            ("mart_weather_price_impact", WEATHER_ALIASES),
        ],
        "international": [
            ("mart_futures_domestic_spread", SPREAD_ALIASES),
            ("mart_robusta_fx_price_transmission", {}),
        ],
        "supply": [("mart_coffee_supply_demand_snapshot", {})],
    }
    for table, aliases in references[name]:
        # Legacy materializations can predate today's Facts. Report drift separately from internal validations.
        compare_rows(candidate, spark.table(f"{GOLD}.{table}"), table, aliases, strict=False)


def publish_mart(spark, frame, target):
    writer = frame.writeTo(target)
    if spark.catalog.tableExists(target):
        # Commit an Iceberg snapshot while preserving the existing table.
        writer.overwrite(F.lit(True))
    else:
        writer.using("iceberg").tableProperty("format-version", "2").create()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", choices=tuple(TARGETS), help="Build just one mart.")
    write_mode = parser.add_mutually_exclusive_group()
    write_mode.add_argument("--write", action="store_true", help="Create candidate tables in Gold.")
    write_mode.add_argument("--publish", action="store_true", help="Refresh the official Gold tables.")
    parser.add_argument("--compare-legacy", action="store_true", help="Report row differences against prior marts.")
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("TLCN-Gold-Mart-Consolidation")
             .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lakehouse.type", "rest")
             .config("spark.sql.catalog.lakehouse.uri", "http://nessie:19120/iceberg/main/")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    builders = {
        "price": price_candidate,
        "international": international_candidate,
        "supply": lambda session: build_supply_demand_snapshot(session, latest_reporting_period=True)[0],
    }
    names = [args.only] if args.only else list(TARGETS)
    targets = PUBLISHED_TARGETS if args.publish else TARGETS
    try:
        if args.write:
            existing = [TARGETS[n] for n in names if spark.catalog.tableExists(TARGETS[n])]
            if existing:
                raise RuntimeError(f"Candidate tables already exist: {', '.join(existing)}")
        for name in names:
            target = targets[name]
            candidate = builders[name](spark).persist()
            try:
                keys = PSD_KEYS if name == "supply" else PRICE_KEYS
                require_unique(candidate, keys, target)
                if args.compare_legacy:
                    compare_legacy(spark, name, candidate)
                if args.write:
                    candidate.writeTo(target).using("iceberg").tableProperty("format-version", "2").create()
                if args.publish:
                    publish_mart(spark, candidate, target)
                if args.write or args.publish:
                    compare_rows(spark.table(target), candidate, f"{target} persisted content")
                status = "MART_PUBLISHED" if args.publish else "MART_CANDIDATE_PASSED"
                print(f"{status}: {target}", flush=True)
            finally:
                candidate.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
