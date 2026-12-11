"""Preview or unregister superseded marts from the Gold Iceberg catalog."""

import argparse

from pyspark.sql import SparkSession

GOLD = "lakehouse.gold"
OFFICIAL = frozenset((
    "mart_coffee_price_weather",
    "mart_robusta_international",
    "mart_coffee_supply_demand_snapshot",
))
CANDIDATES = (
    "mart_coffee_price_weather_candidate",
    "mart_robusta_international_candidate",
    "mart_coffee_supply_demand_snapshot_candidate",
)
LEGACY = (
    "mart_coffee_market_daily",
    "mart_coffee_price_trends",
    "mart_weather_price_impact",
    "mart_robusta_fx_price_transmission",
    "mart_futures_domestic_spread",
    "mart_coffee_supply_demand",
    "mart_coffee_production_annual",
    "mart_coffee_export_annual",
    "mart_coffee_trade_monthly",
    "mart_fuel_price_impact",
    "mart_robusta_stock_analysis",
)


def list_tables(spark):
    return {row.tableName for row in spark.sql(f"SHOW TABLES IN {GOLD}").collect()}


def retire_marts(spark, group, apply_changes):
    scopes = {"candidates": CANDIDATES, "legacy": LEGACY, "all": CANDIDATES + LEGACY}
    targets = scopes[group]
    before = list_tables(spark)

    missing = OFFICIAL - before
    if missing:
        raise RuntimeError(f"Missing official marts: {', '.join(sorted(missing))}")
    for name in sorted(OFFICIAL):
        if not spark.table(f"{GOLD}.{name}").limit(1).collect():
            raise RuntimeError(f"Official mart is empty: {GOLD}.{name}")
        print(f"OFFICIAL_MART_READY: {name}", flush=True)

    for name in sorted(before):
        if name.startswith("mart_") and name not in OFFICIAL and name not in targets:
            print(f"OUTSIDE_CLEANUP_SCOPE: {name}", flush=True)
    planned = [name for name in targets if name in before]
    for name in planned:
        print(f"PLANNED_DROP: {name}", flush=True)
    print(f"PLANNED_DROP_COUNT: {len(planned)}", flush=True)

    if not apply_changes:
        print("GOLD_MART_CLEANUP_PREVIEW_PASSED", flush=True)
        return

    for name in planned:
        spark.sql(f"DROP TABLE IF EXISTS {GOLD}.{name}").collect()
        print(f"UNREGISTERED: {name}", flush=True)

    after = list_tables(spark)
    remaining_targets = set(targets) & after
    unexpected_missing = (before - set(planned)) - after
    if remaining_targets or unexpected_missing:
        raise RuntimeError(
            f"Unexpected catalog state. Targets still present: {sorted(remaining_targets)}. "
            f"Other tables missing: {sorted(unexpected_missing)}."
        )
    remaining_marts = sorted(name for name in after if name.startswith("mart_"))
    print(f"GOLD_MARTS_REMAINING: {','.join(remaining_marts)}", flush=True)
    print("GOLD_MART_CLEANUP_PASSED", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", choices=("candidates", "legacy", "all"), default="all")
    parser.add_argument("--apply", action="store_true", help="Unregister the planned tables.")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("TLCN-Retire-Gold-Marts")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", "http://nessie:19120/iceberg/main/")
        .getOrCreate()
    )
    try:
        retire_marts(spark, args.group, args.apply)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
