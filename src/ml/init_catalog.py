"""Initialize ML metadata tables. Feature and target tables require Gate 1."""

import argparse
import json
from pathlib import Path

NAMESPACE = "lakehouse.ml"
TABLES = {
    "model_registry": """
        model_id STRING, model_version STRING, task_type STRING, target_name STRING,
        horizon INT, algorithm STRING, training_window STRING, parameters_json STRING,
        dataset_version STRING, feature_schema_hash STRING, artifact_uri STRING,
        code_commit_sha STRING, status STRING
    """,
    "model_experiments": """
        experiment_id STRING, model_id STRING, task_type STRING, dataset_version STRING,
        split_id STRING, config_json STRING, seed INT, code_commit_sha STRING,
        artifact_uri STRING, status STRING, created_at TIMESTAMP
    """,
    "model_metrics": """
        model_id STRING, backtest_id STRING, fold_id STRING, metric_name STRING,
        metric_value DOUBLE, segment STRING, province STRING, horizon INT,
        evaluation_period STRING, baseline_model_id STRING, relative_improvement_pct DOUBLE
    """,
    "predictions": """
        prediction_id STRING, model_id STRING, task_type STRING, target_name STRING,
        entity_code STRING, forecast_origin TIMESTAMP, target_date DATE, horizon INT,
        horizon_unit STRING, predicted_value DOUBLE, lower_bound DOUBLE, upper_bound DOUBLE,
        unit STRING, prediction_mode STRING, dataset_version STRING, quality_status STRING,
        created_at TIMESTAMP
    """,
    "market_scenarios": """
        scenario_run_id STRING, scenario_id STRING, assumption_json STRING,
        model_id STRING, prediction_id STRING, scenario_quality STRING, created_at TIMESTAMP
    """,
    "ml_pipeline_runs": """
        run_id STRING, task_name STRING, started_at TIMESTAMP, finished_at TIMESTAMP,
        status STRING, rows_read BIGINT, rows_written BIGINT, error_message STRING, code_commit_sha STRING
    """,
}


def register_research_models(spark, path):
    manifest = json.loads(path.read_text(encoding="utf-8-sig"))
    models = manifest["models"]
    ids = {model["model_id"] for model in models}
    if len(ids) != len(models) or any(model["official_inference"] is not False for model in models):
        raise ValueError("Registry bootstrap requires unique model IDs and research or pilot status")
    identifier = f"{NAMESPACE}.model_registry"
    schema = spark.table(identifier).schema
    rows = [{
        "model_id": model["model_id"],
        "model_version": model["model_id"].rsplit("-", 1)[-1],
        "task_type": model["task"],
        "algorithm": model["algorithm"],
        "training_window": model.get("split"),
        "parameters_json": json.dumps({
            **model, "base_commit": manifest["base_commit"],
            "code_revision_status": manifest["code_revision_status"],
        }, sort_keys=True),
        "artifact_uri": model["artifact"],
        "status": model["status"],
    } for model in models]
    incoming = spark.createDataFrame(rows, schema=schema)
    registry = spark.table(identifier)
    existing = registry.where(registry.model_id.isin(sorted(ids)))
    if existing.select("model_id").distinct().count() != existing.count() or existing.exceptAll(incoming).count():
        raise ValueError("Registry contains duplicate or conflicting model IDs")
    incoming.createOrReplaceTempView("robusta_ml_research_models")
    spark.sql(f"""
        MERGE INTO {identifier} AS target USING robusta_ml_research_models AS source
        ON target.model_id = source.model_id
        WHEN NOT MATCHED THEN INSERT *
    """)
    registry = spark.table(identifier)
    if registry.where(registry.model_id.isin(sorted(ids))).count() != len(ids):
        raise ValueError("Registry write did not preserve one row per model ID")
    print(f"ML_RESEARCH_MODELS_VERIFIED {len(ids)}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="Create missing tables in lakehouse.ml")
    parser.add_argument("--registry", type=Path, help="Optional research/pilot manifest to insert by model ID")
    args = parser.parse_args()
    if not args.apply:
        print(f"DRY RUN {NAMESPACE}: {', '.join(TABLES)}")
        return

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("Robusta-ML-Metadata")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "rest")
        .config("spark.sql.catalog.lakehouse.uri", "http://nessie:19120/iceberg/main/")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
        for table, columns in TABLES.items():
            identifier = f"{NAMESPACE}.{table}"
            spark.sql(f"CREATE TABLE IF NOT EXISTS {identifier} ({columns}) USING iceberg")
            expected = dict(column.lower().split() for column in columns.split(","))
            actual = dict(spark.table(identifier).dtypes)
            if any(actual.get(name) != kind for name, kind in expected.items()):
                raise ValueError(f"Existing schema differs: {identifier}")
            print(f"ML_TABLE_VERIFIED {identifier}", flush=True)
        if args.registry:
            register_research_models(spark, args.registry)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
