from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ML-Dataset-V1")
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
    .config("spark.sql.defaultCatalog", "lakehouse")
    .getOrCreate()
)

try:
    spark.sparkContext.setLogLevel("WARN")

    prices = spark.sql("""
        SELECT
            d.full_date AS observation_date,
            g.geography_code AS province_code,
            g.geography_name AS province,
            CAST(f.price_vnd_kg AS DOUBLE) AS price_vnd_kg
        FROM lakehouse.gold.fact_domestic_price f
        JOIN lakehouse.gold.dim_date d
            ON f.date_key = d.date_key
        JOIN lakehouse.gold.dim_geography g
            ON f.geography_key = g.geography_key
        JOIN lakehouse.gold.dim_price_series s
            ON f.price_series_key = s.price_series_key
        WHERE s.source_family = 'bbw_coffee'
          AND f.quality_status = 'PASS'
          AND f.price_vnd_kg > 0
          AND g.geography_code IN (
              'DAK_LAK', 'DAK_NONG', 'GIA_LAI', 'LAM_DONG'
          )
    """)

    print("=== ML PRICE DATASET V1 ===", flush=True)

    prices.groupBy("province_code").count() \
        .orderBy("province_code").show(truncate=False)

    print("TOTAL_ROWS:", prices.count(), flush=True)
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    w = Window.partitionBy("province_code") \
              .orderBy("observation_date")

    history7 = w.rowsBetween(-7, -1)

    features = (
        prices
        .withColumn("lag_1", F.lag("price_vnd_kg", 1).over(w))
        .withColumn("lag_7", F.lag("price_vnd_kg", 7).over(w))
        .withColumn(
            "rolling_mean_7",
            F.avg("price_vnd_kg").over(history7)
        )
        .withColumn(
            "rolling_std_7",
            F.stddev_samp("price_vnd_kg").over(history7)
        )
        .withColumn(
            "target_h1",
            F.lead("price_vnd_kg", 1).over(w)
        )
        .withColumn(
            "target_h7",
            F.lead("price_vnd_kg", 7).over(w)
        )
        .withColumn(
            "target_date_h1",
            F.lead("observation_date", 1).over(w)
        )
        .withColumn(
            "target_date_h7",
            F.lead("observation_date", 7).over(w)
        )
    )

    print("=== ML FEATURES SAMPLE ===", flush=True)

    features.orderBy("province_code", "observation_date") \
        .show(15, truncate=False)

    print("=== ML TRAINING ELIGIBILITY ===", flush=True)

    features.createOrReplaceTempView("ml_price_features")

    spark.sql("""
        SELECT
            province_code,
            COUNT(*) AS total_rows,
            SUM(CASE WHEN lag_7 IS NOT NULL
                      AND rolling_mean_7 IS NOT NULL
                      AND rolling_std_7 IS NOT NULL
                     THEN 1 ELSE 0 END) AS feature_ready_rows,
            SUM(CASE WHEN target_h1 IS NOT NULL
                     THEN 1 ELSE 0 END) AS h1_label_rows,
            SUM(CASE WHEN target_h7 IS NOT NULL
                     THEN 1 ELSE 0 END) AS h7_label_rows,
            SUM(CASE WHEN lag_7 IS NOT NULL
                      AND rolling_mean_7 IS NOT NULL
                      AND rolling_std_7 IS NOT NULL
                      AND target_h1 IS NOT NULL
                      AND target_h7 IS NOT NULL
                     THEN 1 ELSE 0 END) AS train_ready_rows
        FROM ml_price_features
        GROUP BY province_code
        ORDER BY province_code
    """).show(truncate=False)

    print("=== ML TRAINING DATE COVERAGE ===", flush=True)

    ready = features.filter(
        F.col("lag_7").isNotNull()
        & F.col("rolling_mean_7").isNotNull()
        & F.col("rolling_std_7").isNotNull()
        & F.col("target_h1").isNotNull()
        & F.col("target_h7").isNotNull()
    )

    ready.groupBy(
        "province_code",
        F.year("observation_date").alias("year")
    ).agg(
        F.count("*").alias("rows"),
        F.min("observation_date").alias("first_date"),
        F.max("observation_date").alias("last_date")
    ).orderBy("province_code", "year").show(100, False)

    print("=== ML TEMPORAL SPLIT AUDIT ===", flush=True)

    split_data = (
        ready
        .withColumn(
            "split",
            F.when(
                F.col("observation_date") < F.lit("2026-01-01"),
                "train_candidate"
            )
            .when(
                F.col("observation_date") < F.lit("2026-07-01"),
                "validation"
            )
            .otherwise("test")
        )
    )

    split_data.groupBy("province_code", "split").agg(
        F.count("*").alias("rows"),
        F.min("observation_date").alias("first_date"),
        F.max("observation_date").alias("last_date"),
        F.sum(
            F.when(
                (F.col("split") == "train_candidate")
                & (F.col("target_date_h1") >= F.lit("2026-01-01")),
                1
            ).otherwise(0)
        ).alias("h1_unavailable_at_validation_start"),
        F.sum(
            F.when(
                (F.col("split") == "train_candidate")
                & (F.col("target_date_h7") >= F.lit("2026-01-01")),
                1
            ).otherwise(0)
        ).alias("h7_unavailable_at_validation_start")
    ).orderBy("province_code", "split").show(100, False)

    print("=== ML LEAKAGE SAFE TRAIN COUNTS ===", flush=True)

    train_candidates = ready.filter(
        F.col("observation_date") < F.lit("2026-01-01")
    )

    train_candidates.groupBy("province_code").agg(
        F.count("*").alias("train_candidates"),
        F.sum(
            F.when(
                F.col("target_date_h1") < F.lit("2026-01-01"),
                1
            ).otherwise(0)
        ).alias("safe_h1_train_rows"),
        F.sum(
            F.when(
                F.col("target_date_h7") < F.lit("2026-01-01"),
                1
            ).otherwise(0)
        ).alias("safe_h7_train_rows")
    ).orderBy("province_code").show(truncate=False)

    print("=== ML DATASET EXPORT V1 ===", flush=True)

    export_path = "/tmp/ml_price_dataset_v1_export"

    export_columns = [
        "observation_date",
        "province_code",
        "province",
        "price_vnd_kg",
        "lag_1",
        "lag_7",
        "rolling_mean_7",
        "rolling_std_7",
        "target_h1",
        "target_h7",
        "target_date_h1",
        "target_date_h7"
    ]

    export_df = features.select(*export_columns)

    (
        export_df
        .orderBy("province_code", "observation_date")
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(export_path)
    )

    print("EXPORT_PATH:", export_path, flush=True)
    print("EXPORT_ROWS:", export_df.count(), flush=True)
    print("ML_DATASET_EXPORT_V1_PASSED", flush=True)

finally:
    spark.stop()
