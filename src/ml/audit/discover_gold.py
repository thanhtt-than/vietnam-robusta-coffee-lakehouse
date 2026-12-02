from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ML-Gold-Discovery")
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
    print("=== GOLD TABLES ===", flush=True)
    spark.sql("SHOW TABLES IN lakehouse.gold").show(100, False)
    tables = [
        "fact_domestic_price",
        "fact_coffee_trade_monthly",
        "fact_exchange_rate",
        "fact_futures_price",
    ]

    for table in tables:
        print(f"=== SCHEMA: lakehouse.gold.{table} ===", flush=True)
        spark.table(f"lakehouse.gold.{table}").printSchema()

    print("=== GOLD ROW COUNTS ===", flush=True)

    audit_tables = [
        "dim_date",
        "dim_geography",
        "dim_price_series",
        "fact_domestic_price",
        "fact_coffee_trade_monthly",
        "fact_exchange_rate",
        "fact_futures_price",
        "fact_weather_daily",
    ]

    for table in audit_tables:
        count = spark.table(f"lakehouse.gold.{table}").count()
        print(f"ROW_COUNT | {table} | {count}", flush=True)

    print("=== DIMENSION SCHEMAS ===", flush=True)

    for table in [
        "dim_date",
        "dim_geography",
        "dim_price_series",
    ]:
        print(f"=== {table} ===", flush=True)
        spark.table(f"lakehouse.gold.{table}").printSchema()

    print("=== DOMESTIC PRICE COVERAGE ===", flush=True)

    spark.sql("""
        SELECT
            g.geography_name AS province,
            g.geography_code AS province_code,
            s.series_code,
            s.source_family,
            s.quote_type,
            COUNT(*) AS row_count,
            COUNT(DISTINCT d.full_date) AS observed_days,
            MIN(d.full_date) AS first_date,
            MAX(d.full_date) AS last_date,
            SUM(CASE WHEN f.price_vnd_kg IS NULL
                     THEN 1 ELSE 0 END) AS null_prices,
            SUM(CASE WHEN f.price_vnd_kg <= 0
                     THEN 1 ELSE 0 END) AS nonpositive_prices
        FROM lakehouse.gold.fact_domestic_price f
        LEFT JOIN lakehouse.gold.dim_date d
            ON f.date_key = d.date_key
        LEFT JOIN lakehouse.gold.dim_geography g
            ON f.geography_key = g.geography_key
        LEFT JOIN lakehouse.gold.dim_price_series s
            ON f.price_series_key = s.price_series_key
        GROUP BY
            g.geography_name,
            g.geography_code,
            s.series_code,
            s.source_family,
            s.quote_type
        ORDER BY
            g.geography_name,
            row_count DESC
    """).show(100, truncate=False)

    print("=== PRICE QUALITY BY SOURCE ===", flush=True)

    spark.sql("""
        SELECT
            g.geography_name AS province,
            s.source_family,
            f.quality_status,
            COUNT(*) AS row_count,
            COUNT(DISTINCT f.date_key) AS observed_days,
            SUM(CASE WHEN f.raw_observation_count > 1
                     THEN 1 ELSE 0 END) AS multiple_raw_observations,
            SUM(CASE WHEN f.distinct_price_count > 1
                     THEN 1 ELSE 0 END) AS conflicting_prices
        FROM lakehouse.gold.fact_domestic_price f
        LEFT JOIN lakehouse.gold.dim_geography g
            ON f.geography_key = g.geography_key
        LEFT JOIN lakehouse.gold.dim_price_series s
            ON f.price_series_key = s.price_series_key
        GROUP BY
            g.geography_name,
            s.source_family,
            f.quality_status
        ORDER BY
            g.geography_name,
            s.source_family,
            f.quality_status
    """).show(100, truncate=False)

    print("=== PRICE OBSERVATION GAPS ===", flush=True)

    spark.sql("""
        WITH observations AS (
            SELECT
                g.geography_name AS province,
                s.source_family,
                d.full_date AS observation_date
            FROM lakehouse.gold.fact_domestic_price f
            JOIN lakehouse.gold.dim_date d
                ON f.date_key = d.date_key
            JOIN lakehouse.gold.dim_geography g
                ON f.geography_key = g.geography_key
            JOIN lakehouse.gold.dim_price_series s
                ON f.price_series_key = s.price_series_key
            WHERE f.quality_status = 'PASS'
              AND f.price_vnd_kg > 0
        ),
        intervals AS (
            SELECT
                province,
                source_family,
                observation_date,
                DATEDIFF(
                    observation_date,
                    LAG(observation_date) OVER (
                        PARTITION BY province, source_family
                        ORDER BY observation_date
                    )
                ) AS gap_days
            FROM observations
        )
        SELECT
            province,
            source_family,
            COUNT(*) AS valid_observations,
            MIN(observation_date) AS first_date,
            MAX(observation_date) AS last_date,
            MAX(gap_days) AS max_gap_days,
            SUM(CASE WHEN gap_days > 3
                     THEN 1 ELSE 0 END) AS gaps_over_3_days,
            SUM(CASE WHEN gap_days > 7
                     THEN 1 ELSE 0 END) AS gaps_over_7_days,
            SUM(CASE WHEN gap_days > 30
                     THEN 1 ELSE 0 END) AS gaps_over_30_days
        FROM intervals
        GROUP BY province, source_family
        ORDER BY province, source_family
    """).show(100, truncate=False)

    print("=== CROSS-SOURCE PRICE CONSISTENCY ===", flush=True)

    spark.sql("""
        WITH prices AS (
            SELECT
                g.geography_name AS province,
                d.full_date AS observation_date,
                s.source_family,
                CAST(f.price_vnd_kg AS DOUBLE) AS price
            FROM lakehouse.gold.fact_domestic_price f
            JOIN lakehouse.gold.dim_date d
                ON f.date_key = d.date_key
            JOIN lakehouse.gold.dim_geography g
                ON f.geography_key = g.geography_key
            JOIN lakehouse.gold.dim_price_series s
                ON f.price_series_key = s.price_series_key
            WHERE f.quality_status = 'PASS'
              AND f.price_vnd_kg > 0
              AND s.source_family IN (
                  'bbw_coffee', 'legacy_api_json'
              )
        ),
        paired AS (
            SELECT
                a.province,
                a.observation_date,
                a.price AS bbw_price,
                b.price AS legacy_price,
                ABS(a.price - b.price) AS abs_difference
            FROM prices a
            JOIN prices b
                ON a.province = b.province
               AND a.observation_date = b.observation_date
            WHERE a.source_family = 'bbw_coffee'
              AND b.source_family = 'legacy_api_json'
        )
        SELECT
            province,
            COUNT(*) AS matched_days,
            ROUND(AVG(abs_difference), 2) AS mean_abs_difference,
            ROUND(MAX(abs_difference), 2) AS max_abs_difference,
            SUM(CASE WHEN abs_difference = 0
                     THEN 1 ELSE 0 END) AS identical_days,
            SUM(CASE WHEN abs_difference > 1000
                     THEN 1 ELSE 0 END) AS differences_over_1000
        FROM paired
        GROUP BY province
        ORDER BY province
    """).show(100, truncate=False)

    print("=== PRICE DUPLICATE KEY AUDIT ===", flush=True)

    spark.sql("""
        WITH grouped AS (
            SELECT
                g.geography_name AS province,
                d.full_date AS observation_date,
                s.source_family,
                COUNT(*) AS record_count,
                COUNT(DISTINCT f.price_vnd_kg) AS distinct_prices
            FROM lakehouse.gold.fact_domestic_price f
            JOIN lakehouse.gold.dim_date d
                ON f.date_key = d.date_key
            JOIN lakehouse.gold.dim_geography g
                ON f.geography_key = g.geography_key
            JOIN lakehouse.gold.dim_price_series s
                ON f.price_series_key = s.price_series_key
            WHERE f.quality_status = 'PASS'
              AND f.price_vnd_kg > 0
            GROUP BY
                g.geography_name,
                d.full_date,
                s.source_family
        )
        SELECT
            province,
            source_family,
            COUNT(*) AS unique_province_date_keys,
            SUM(CASE WHEN record_count > 1
                     THEN 1 ELSE 0 END) AS duplicate_keys,
            MAX(record_count) AS max_records_per_key,
            SUM(CASE WHEN distinct_prices > 1
                     THEN 1 ELSE 0 END) AS conflicting_keys
        FROM grouped
        GROUP BY province, source_family
        ORDER BY province, source_family
    """).show(100, truncate=False)

    print("=== COFFEE EXPORT DATA AUDIT ===", flush=True)

    spark.sql("""
        SELECT
            market_code,
            market_type,
            COUNT(*) AS row_count,
            COUNT(DISTINCT
                CONCAT(
                    CAST(year AS STRING), '-',
                    LPAD(CAST(month AS STRING), 2, '0')
                )
            ) AS distinct_months,
            MIN(CONCAT(
                CAST(year AS STRING), '-',
                LPAD(CAST(month AS STRING), 2, '0')
            )) AS first_month,
            MAX(CONCAT(
                CAST(year AS STRING), '-',
                LPAD(CAST(month AS STRING), 2, '0')
            )) AS last_month,
            SUM(CASE WHEN quantity_tonnes IS NULL
                     THEN 1 ELSE 0 END) AS null_quantities,
            SUM(CASE WHEN value_usd_thousand IS NULL
                     THEN 1 ELSE 0 END) AS null_values,
            SUM(CASE WHEN quantity_tonnes < 0
                       OR value_usd_thousand < 0
                     THEN 1 ELSE 0 END) AS negative_values
        FROM lakehouse.gold.fact_coffee_trade_monthly
        GROUP BY market_code, market_type
        ORDER BY row_count DESC, market_code
    """).show(100, truncate=False)

    print("=== ML3 NATIONAL EXPORT QUALITY ===", flush=True)

    spark.sql("""
        WITH monthly AS (
            SELECT
                MAKE_DATE(year, month, 1) AS observation_month,
                quantity_tonnes,
                value_usd_thousand,
                quality_status
            FROM lakehouse.gold.fact_coffee_trade_monthly
            WHERE market_code = 'ALL_MARKETS'
              AND market_type = 'national_total'
        ),
        grouped AS (
            SELECT
                observation_month,
                COUNT(*) AS records_per_month
            FROM monthly
            GROUP BY observation_month
        ),
        gaps AS (
            SELECT
                observation_month,
                records_per_month,
                MONTHS_BETWEEN(
                    observation_month,
                    LAG(observation_month) OVER (
                        ORDER BY observation_month
                    )
                ) AS gap_months
            FROM grouped
        )
        SELECT
            COUNT(*) AS distinct_months,
            MIN(observation_month) AS first_month,
            MAX(observation_month) AS last_month,
            SUM(CASE WHEN records_per_month > 1
                     THEN 1 ELSE 0 END) AS duplicate_months,
            SUM(CASE WHEN gap_months > 1
                     THEN 1 ELSE 0 END) AS missing_month_gaps,
            MAX(gap_months) AS max_gap_months
        FROM gaps
    """).show(truncate=False)

    print("=== ML3 QUALITY STATUS ===", flush=True)

    spark.sql("""
        SELECT
            quality_status,
            COUNT(*) AS row_count,
            MIN(MAKE_DATE(year, month, 1)) AS first_month,
            MAX(MAKE_DATE(year, month, 1)) AS last_month
        FROM lakehouse.gold.fact_coffee_trade_monthly
        WHERE market_code = 'ALL_MARKETS'
          AND market_type = 'national_total'
        GROUP BY quality_status
        ORDER BY quality_status
    """).show(truncate=False)

    print("=== FX DATA COVERAGE ===", flush=True)

    spark.sql("""
        SELECT
            currency_pair,
            frequency,
            rate_type,
            source,
            COUNT(*) AS row_count,
            COUNT(DISTINCT observation_date) AS observed_days,
            MIN(observation_date) AS first_date,
            MAX(observation_date) AS last_date,
            SUM(CASE WHEN rate_vnd IS NULL OR rate_vnd <= 0
                     THEN 1 ELSE 0 END) AS invalid_rates
        FROM lakehouse.gold.fact_exchange_rate
        GROUP BY currency_pair, frequency, rate_type, source
        ORDER BY row_count DESC
    """).show(100, truncate=False)

    print("=== FUTURES DATA COVERAGE ===", flush=True)

    spark.sql("""
        SELECT
            COUNT(*) AS row_count,
            COUNT(DISTINCT trade_date_key) AS observed_days,
            MIN(trade_date_key) AS first_date_key,
            MAX(trade_date_key) AS last_date_key,
            SUM(CASE WHEN last_price IS NULL OR last_price <= 0
                     THEN 1 ELSE 0 END) AS invalid_prices,
            SUM(CASE WHEN quality_status <> 'PASS'
                       OR quality_status IS NULL
                     THEN 1 ELSE 0 END) AS non_pass_rows
        FROM lakehouse.gold.fact_futures_price
    """).show(truncate=False)

    print("=== FUTURES QUALITY DETAILS ===", flush=True)

    spark.sql("""
        SELECT
            quality_status,
            COUNT(*) AS row_count,
            SUM(CASE WHEN ohlc_review THEN 1 ELSE 0 END) AS ohlc_review_rows,
            SUM(CASE WHEN volume_missing THEN 1 ELSE 0 END) AS missing_volume,
            SUM(CASE WHEN change_missing THEN 1 ELSE 0 END) AS missing_change,
            SUM(CASE WHEN raw_version_conflict THEN 1 ELSE 0 END) AS raw_conflicts
        FROM lakehouse.gold.fact_futures_price
        GROUP BY quality_status
        ORDER BY row_count DESC
    """).show(100, truncate=False)

    print("=== POINT IN TIME SOURCE SCHEMAS ===", flush=True)

    spark.sql("SHOW TABLES IN lakehouse.silver").show(100, False)

    for table in [
        "exchange_rate_observations",
        "london_futures_daily",
    ]:
        full_name = f"lakehouse.silver.{table}"
        if spark.catalog.tableExists(full_name):
            print(f"=== SCHEMA: {full_name} ===", flush=True)
            spark.table(full_name).printSchema()
        else:
            print(f"TABLE_NOT_FOUND: {full_name}", flush=True)

    print("=== DOMESTIC PRICE SILVER SCHEMA ===", flush=True)

    spark.table(
        "lakehouse.silver.coffee_prices_daily"
    ).printSchema()

    print("=== BRONZE TABLE DISCOVERY ===", flush=True)

    spark.sql(
        "SHOW TABLES IN lakehouse.bronze"
    ).show(100, truncate=False)

    print("=== BRONZE SOURCE SCHEMAS ===", flush=True)

    for table in [
        "exchange_rate_raw",
        "coffee_trade_monthly_raw",
    ]:
        print(f"=== SCHEMA: {table} ===", flush=True)
        spark.table(f"lakehouse.bronze.{table}").printSchema()

    print("=== BRONZE JSON FIELD NAMES ===", flush=True)

    for table in [
        "exchange_rate_raw",
        "coffee_trade_monthly_raw",
    ]:
        print(f"=== JSON FIELDS: {table} ===", flush=True)

        spark.sql(f"""
            SELECT
                source,
                JSON_OBJECT_KEYS(raw_record_json) AS json_fields
            FROM lakehouse.bronze.{table}
            WHERE raw_record_json IS NOT NULL
            LIMIT 10
        """).show(10, truncate=False)

    print("ML_BRONZE_JSON_AUDIT_PASSED", flush=True)
finally:
    spark.stop()
