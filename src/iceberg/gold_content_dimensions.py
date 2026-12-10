"""Gold destination and HS product dimensions from annual Silver trade; dry-run unless --write.

Dimension row counts are derived from current source data, not historical
fixed baselines. Primary/natural keys and source coverage checks remain enforced.
"""
import sys
from pyspark.sql import SparkSession, functions as F

WRITE = "--write" in sys.argv[1:]

spark = (
    SparkSession.builder
    .appName("TLCN-Gold-Content-Dimensions")
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    )
    .config(
        "spark.sql.catalog.lakehouse",
        "org.apache.iceberg.spark.SparkCatalog"
    )
    .config("spark.sql.catalog.lakehouse.type", "rest")
    .config(
        "spark.sql.catalog.lakehouse.uri",
        "http://nessie:19120/iceberg/main/"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


def hash_key(column):
    return F.expr(
        "CAST(CONV(SUBSTR(SHA2("
        + column +
        ", 256), 1, 15), 16, 10) AS BIGINT)"
    )


def verify(name, df, pk, natural_key):
    total = df.count()
    unique_pk = df.select(pk).distinct().count()
    unique_natural = df.select(natural_key).distinct().count()

    null_keys = df.filter(
        F.col(pk).isNull()
        | F.col(natural_key).isNull()
    ).count()

    print("DIMENSION:", name, flush=True)
    print("ROWS:", total, flush=True)
    print("UNIQUE_KEYS:", unique_pk, flush=True)
    print("UNIQUE_NATURAL_KEYS:", unique_natural, flush=True)
    print("NULL_KEYS:", null_keys, flush=True)

    if total <= 0:
        raise RuntimeError(f"{name}: dimension is empty")
    if total != unique_pk or total != unique_natural:
        raise RuntimeError(
            f"{name}: duplicate primary/natural keys "
            f"(rows={total}, unique_pk={unique_pk}, "
            f"unique_natural={unique_natural})"
        )
    if null_keys:
        raise RuntimeError(f"{name}: found {null_keys} null dimension keys")

    return total


try:
    trade = spark.table(
        "lakehouse.silver.coffee_trade_annual"
    )

    # Destination: one record per partner code.
    destination = (
        trade.select(
            "partner_code",
            "partner_name",
            "is_world_aggregate"
        )
        .distinct()
        .withColumn(
            "destination_key",
            hash_key("partner_code")
        )
        .select(
            "destination_key",
            "partner_code",
            "partner_name",
            "is_world_aggregate"
        )
    )

    # HS product: keep leading zeros in code.
    hs_product = (
        trade.select(
            "product_code",
            "product_name"
        )
        .distinct()
        .withColumn(
            "hs_product_key",
            hash_key("product_code")
        )
        .select(
            "hs_product_key",
            "product_code",
            "product_name"
        )
    )

    dimensions = {
        "dim_destination": (
            destination,
            "destination_key",
            "partner_code",
            """
            destination_key BIGINT,
            partner_code STRING,
            partner_name STRING,
            is_world_aggregate BOOLEAN
            """
        ),
        "dim_hs_product": (
            hs_product,
            "hs_product_key",
            "product_code",
            """
            hs_product_key BIGINT,
            product_code STRING,
            product_name STRING
            """
        ),
    }

    counts = {}

    for name, (df, pk, natural, ddl) in dimensions.items():
        counts[name] = verify(
            name, df, pk, natural
        )

    world = destination.filter(
        F.col("partner_code") == "000"
    )

    if world.count() != 1:
        raise RuntimeError("Expected exactly one world aggregate destination")
    if world.first()["is_world_aggregate"] is not True:
        raise RuntimeError("World aggregate partner code 000 is not flagged correctly")

    print(
        "WORLD_AGGREGATE_VERIFIED",
        flush=True
    )

    print("DESTINATION_EXAMPLES:", flush=True)
    destination.orderBy("partner_code").show(
        10, truncate=False
    )

    print(
        "GOLD_CONTENT_DIMENSIONS_VALIDATED",
        flush=True
    )

    if WRITE:
        spark.sql(
            "CREATE NAMESPACE IF NOT EXISTS lakehouse.gold"
        )

        for name, (df, pk, natural, ddl) in dimensions.items():
            target = "lakehouse.gold." + name
            stage = "stage_" + name

            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {target} "
                f"({ddl}) USING iceberg"
            )

            if spark.table(target).columns != df.columns:
                raise RuntimeError(
                    "Schema mismatch: " + target
                )

            df.createOrReplaceTempView(stage)

            spark.sql(f"""
                MERGE INTO {target} t
                USING {stage} s
                ON t.{natural} = s.{natural}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
            """)

            stored = spark.table(target)
            actual = stored.count()
            unique_pk = stored.select(pk).distinct().count()
            unique_natural = stored.select(natural).distinct().count()
            null_keys = stored.filter(
                F.col(pk).isNull() | F.col(natural).isNull()
            ).count()

            # Dimensions are maintained as durable lookup tables. A natural key
            # that disappears from today's Silver snapshot may still be referenced
            # by historical Gold facts, so do not delete it just to force row-count
            # equality. Instead, require every current source key to exist in Gold.
            source_keys = df.select(natural).distinct()
            stored_keys = stored.select(natural).distinct()

            missing_source_keys = (
                source_keys.join(
                    stored_keys,
                    on=natural,
                    how="left_anti"
                ).count()
            )

            retained_historical_keys = (
                stored_keys.join(
                    source_keys,
                    on=natural,
                    how="left_anti"
                )
            )

            retained_historical_count = retained_historical_keys.count()

            print(name.upper() + "_ICEBERG_TOTAL:", actual, flush=True)
            print(name.upper() + "_ICEBERG_SOURCE_TOTAL:", counts[name], flush=True)
            print(name.upper() + "_ICEBERG_UNIQUE_PK:", unique_pk, flush=True)
            print(name.upper() + "_ICEBERG_UNIQUE_NATURAL:", unique_natural, flush=True)
            print(name.upper() + "_ICEBERG_NULL_KEYS:", null_keys, flush=True)
            print(
                name.upper() + "_ICEBERG_MISSING_SOURCE_KEYS:",
                missing_source_keys,
                flush=True
            )
            print(
                name.upper() + "_ICEBERG_RETAINED_HISTORICAL_KEYS:",
                retained_historical_count,
                flush=True
            )

            if retained_historical_count:
                print(
                    name.upper() + "_HISTORICAL_KEYS_RETAINED_SAMPLE:",
                    flush=True
                )
                retained_historical_keys.orderBy(natural).show(
                    20, truncate=False
                )

            if missing_source_keys:
                raise RuntimeError(
                    f"{target}: {missing_source_keys} current source keys "
                    "are missing from Gold after MERGE"
                )
            if actual != unique_pk or actual != unique_natural or null_keys:
                raise RuntimeError(
                    f"{target}: Iceberg key integrity check failed"
                )
            if actual < counts[name]:
                raise RuntimeError(
                    f"{target}: Gold has fewer rows ({actual}) than the "
                    f"current source ({counts[name]})"
                )

            print(
                name.upper() + "_ICEBERG_PASSED",
                flush=True
            )

        print(
            "GOLD_CONTENT_DIMENSIONS_ICEBERG_PASSED",
            flush=True
        )
    else:
        print(
            "GOLD_CONTENT_DIMENSIONS_DRY_RUN_PASSED",
            flush=True
        )
        print(
            "NO_GOLD_TABLE_WRITTEN",
            flush=True
        )

finally:
    spark.stop()
