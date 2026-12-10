"""Read-only export of Gold inputs for direct Robusta price regression."""
import argparse
import csv
from pathlib import Path

from pyspark.sql import SparkSession

CAT = "lakehouse.gold"
QUERIES = {
    "prices": f"""
        SELECT d.full_date AS date, p.province_code AS province,
               CAST(f.price_vnd_kg AS DOUBLE) AS price
        FROM {CAT}.fact_domestic_price f
        JOIN {CAT}.dim_date d ON f.date_key = d.date_key
        JOIN {CAT}.dim_price_series p ON f.price_series_key = p.price_series_key
        WHERE p.source_family = 'bbw_coffee' AND f.quality_status = 'PASS'
          AND p.province_code IN ('DAK_LAK','DAK_NONG','GIA_LAI','LAM_DONG')
          AND f.price_vnd_kg > 0
    """,
    "weather": f"""
        WITH candidates AS (
            SELECT d.full_date AS date, w.province_code AS province,
                   f.temperature_2m_mean AS temperature, f.rain_sum AS rain,
                   ROW_NUMBER() OVER (
                     PARTITION BY d.full_date, w.province_code
                     ORDER BY CASE WHEN w.source = 'open_meteo' THEN 1 ELSE 0 END,
                              w.source_series_id, f.weather_fact_key
                   ) AS priority
            FROM {CAT}.fact_weather_daily f
            JOIN {CAT}.dim_date d ON f.date_key = d.date_key
            JOIN {CAT}.dim_weather_location w
              ON f.weather_location_key = w.weather_location_key
            WHERE f.quality_status = 'PASS'
              AND f.temperature_2m_mean IS NOT NULL AND f.rain_sum >= 0
              AND (
                (w.province_code = 'DAK_LAK' AND w.source IN ('open_meteo_archive_dak_lak','open_meteo'))
                OR (w.province_code = 'DAK_NONG' AND w.source IN ('open_meteo_archive_dak_nong','open_meteo'))
                OR (w.province_code = 'GIA_LAI' AND w.source = 'open_meteo_archive_gia_lai_corrected_v2')
                OR (w.province_code = 'LAM_DONG' AND w.source = 'open_meteo_archive_lam_dong_corrected_v2')
              )
        )
        SELECT date, province, temperature, rain FROM candidates WHERE priority = 1
    """,
    "fuel": f"""
        SELECT d.full_date AS date, s.series_code AS series,
               CAST(f.price_vnd_per_unit AS DOUBLE) AS fuel_price,
               f.selected_quoted_at AS quoted_at_utc
        FROM {CAT}.fact_fuel_price f
        JOIN {CAT}.dim_date d ON f.date_key = d.date_key
        JOIN {CAT}.dim_fuel_series s ON f.fuel_series_key = s.fuel_series_key
        WHERE s.source_family = 'bbw_fuel' AND f.quality_status = 'PASS'
          AND s.unit IN ('VND/L', 'VND/LITER', 'VND/LITRE')
          AND s.series_code IN ('FUEL/DO_0_05S_II_V1','FUEL/XANG_E5_RON_92_II_V1')
          AND f.price_vnd_per_unit > 0
    """,
}
KEYS = {"prices": ["date", "province"], "weather": ["date", "province"], "fuel": ["date", "series"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("/workspace/output/ml/gold_inputs"))
    args = parser.parse_args()
    spark = (SparkSession.builder.appName("RobustaGoldForecastInputs")
             .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
             .config("spark.sql.catalog.lakehouse.type", "rest")
             .config("spark.sql.catalog.lakehouse.uri", "http://nessie:19120/iceberg/main/")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        args.output.mkdir(parents=True, exist_ok=False)
        for name, sql in QUERIES.items():
            frame = spark.sql(sql)
            if frame.groupBy(*KEYS[name]).count().where("count > 1").limit(1).count():
                raise ValueError(f"Nonunique Gold keys for {name}: {KEYS[name]}")
            with (args.output / f"{name}.csv").open("w", encoding="utf-8", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(frame.columns)
                rows = 0
                # Return timestamps as Spark UTC strings instead of local Python datetimes.
                if name == "fuel":
                    frame = frame.selectExpr("date", "series", "fuel_price",
                                             "CAST(quoted_at_utc AS STRING) AS quoted_at_utc")
                for row in frame.orderBy(*KEYS[name]).toLocalIterator():
                    writer.writerow(row)
                    rows += 1
            if not rows:
                raise ValueError(f"Gold export is empty for {name}; verify source and quality filters.")
            print(f"GOLD_EXPORT: {name} | ROWS: {rows}", flush=True)
        (args.output / "_SUCCESS").touch()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
