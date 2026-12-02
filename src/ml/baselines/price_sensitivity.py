"""Compare ML1 baselines under assumed delays for the historical BBW snapshot."""

import argparse
import hashlib
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

FEATURES = ["price_vnd_kg", "lag_1", "lag_7", "rolling_mean_7", "rolling_std_7"]
VALIDATION_START = pd.Timestamp("2026-01-01")
TEST_START = pd.Timestamp("2026-07-01")
END = pd.Timestamp("2026-10-07")


def evaluate(data, lag_days):
    """Use a fixed monthly training cutoff and the same rows for both models."""
    delay = pd.Timedelta(days=lag_days)
    results = []
    for province, history in data.groupby("province_code"):
        for horizon in (1, 7):
            target = f"target_h{horizon}"
            target_date = f"target_date_h{horizon}"
            usable = history.dropna(subset=[target, target_date])
            origins = usable.loc[usable.observation_date.between(VALIDATION_START, END)]
            for month, fold in origins.groupby(origins.observation_date.dt.to_period("M")):
                cutoff = month.start_time
                train = usable.loc[
                    (usable.observation_date + delay < cutoff)
                    & (usable[target_date] + delay < cutoff)
                ]
                if len(train) < 30:
                    raise ValueError(f"Insufficient training rows: {province}, +{horizon}, {month}")
                model = make_pipeline(StandardScaler(), Ridge(alpha=10))
                model.fit(train[FEATURES], train[target])
                results.append(pd.DataFrame({
                    "province": province,
                    "horizon": horizon,
                    "observation_date": fold.observation_date,
                    "forecast_origin": fold.observation_date + delay,
                    "target_observation_date": fold[target_date],
                    "target_assumed_available": fold[target_date] + delay,
                    "assumed_delay_days": lag_days,
                    "training_cutoff": cutoff,
                    "last_training_label_available": (train[target_date] + delay).max(),
                    "split": "validation" if cutoff < TEST_START else "test",
                    "actual": fold[target],
                    "naive": fold.price_vnd_kg,
                    "ridge": model.predict(fold[FEATURES]),
                }))
    return pd.concat(results, ignore_index=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    data = pd.read_csv(args.dataset, parse_dates=["observation_date", "target_date_h1", "target_date_h7"])
    if data.duplicated(["province_code", "observation_date"]).any():
        raise ValueError("Duplicate province/date in input dataset")
    predictions = pd.concat([evaluate(data.dropna(subset=FEATURES), lag) for lag in (0, 1, 2)])
    predictions["dataset_sha256"] = hashlib.sha256(args.dataset.read_bytes()).hexdigest()
    predictions["evaluation_status"] = "SENSITIVITY_ONLY"
    long = predictions.melt(
        id_vars=["assumed_delay_days", "horizon", "split", "province", "training_cutoff", "actual"],
        value_vars=["naive", "ridge"], var_name="model", value_name="predicted",
    )
    long["abs_error"] = (long.actual - long.predicted).abs()
    long["squared_error"] = (long.actual - long.predicted) ** 2
    metrics = long.groupby(
        ["assumed_delay_days", "horizon", "split", "province", "training_cutoff", "model"],
        as_index=False,
    ).agg(rows=("actual", "size"), mae_vnd_kg=("abs_error", "mean"), mse=("squared_error", "mean"))
    metrics["rmse_vnd_kg"] = np.sqrt(metrics.pop("mse"))
    args.output.mkdir(parents=True, exist_ok=True)
    predictions.to_csv(args.output / "predictions.csv", index=False)
    metrics.to_csv(args.output / "metrics_by_fold.csv", index=False)
    print(long.groupby(["assumed_delay_days", "horizon", "split", "model"]).abs_error.mean().round(2))


if __name__ == "__main__":
    main()
