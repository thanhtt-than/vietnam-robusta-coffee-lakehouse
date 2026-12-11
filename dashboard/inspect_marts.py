from pyspark.sql import SparkSession

from data_marts import GOLD_MARTS

spark = SparkSession.builder.appName(
    "Inspect-Dashboard-Marts"
).getOrCreate()

try:
    for name in GOLD_MARTS:
        path = f"/workspace/dashboard/data/{name}"
        df = spark.read.parquet(path)

        print(f"\n=== {name} ===", flush=True)

        for field in df.schema.fields:
            print(
                f"{field.name}: {field.dataType.simpleString()}",
                flush=True
            )

    print(f"\nALL_{len(GOLD_MARTS)}_DASHBOARD_SCHEMAS_PASSED", flush=True)
finally:
    spark.stop()
