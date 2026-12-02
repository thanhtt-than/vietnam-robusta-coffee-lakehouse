"""Compare ML1 models and calibrated intervals on historical validation only."""

import argparse
import hashlib
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.ml.baselines.price_sensitivity import FEATURES, TEST_START, VALIDATION_START

DELAY = pd.Timedelta(days=1)
COVERAGE = 0.90
SEED = 42


def evaluate(data, make_booster):
    results = []
    for horizon in (1, 7):
        usable = data.dropna(subset=[f"target_h{horizon}", f"target_date_h{horizon}"]).copy()
        usable["actual"] = usable[f"target_h{horizon}"]
        usable["available"] = usable[f"target_date_h{horizon}"] + DELAY
        validation = usable.loc[(usable.observation_date >= VALIDATION_START) & (usable.available < TEST_START)]
        for month, evaluation in validation.groupby(validation.observation_date.dt.to_period("M")):
            cutoff = month.start_time
            calibration_start = cutoff - pd.Timedelta(days=60)
            for scope, groups in (("pooled", [evaluation]), ("province", evaluation.groupby("province_code"))):
                cohorts = groups if scope == "pooled" else [group for _, group in groups]
                for fold in cohorts:
                    history = usable.loc[usable.province_code.isin(fold.province_code)]
                    train = history.loc[history.available < calibration_start]
                    calibrate = history.loc[history.observation_date.ge(calibration_start)
                                            & history.available.lt(cutoff)]
                    if len(train) < 30 or calibrate.empty:
                        raise ValueError(f"Insufficient prior history for {scope}, {month}, +{horizon}")
                    features = FEATURES if scope == "province" else [
                        *FEATURES, *[col for col in data.columns if col.startswith("province_ind_")],
                    ]
                    models = {
                        "Last-value Naive": None,
                        "Ridge": make_pipeline(StandardScaler(), Ridge(alpha=10)),
                        "LightGBM": make_booster(),
                    }
                    for name, model in models.items():
                        if model is None:
                            fitted, prediction = calibrate.price_vnd_kg, fold.price_vnd_kg
                        else:
                            model.fit(train[features], train.actual)
                            fitted = model.predict(calibrate[features])
                            prediction = model.predict(fold[features])
                        residuals = (calibrate.actual - fitted).abs()
                        for province, subset in fold.assign(prediction=prediction).groupby("province_code"):
                            errors = np.sort(residuals[calibrate.province_code.eq(province)])
                            rank = int(np.ceil((len(errors) + 1) * COVERAGE))
                            if not 1 <= rank <= len(errors):
                                raise ValueError(f"Insufficient calibration rows for {province}, {month}")
                            width = errors[rank - 1]
                            results.append(subset.assign(
                                model=name, scope=scope, horizon=horizon, cutoff=cutoff,
                                calibration_start=calibration_start,
                                last_fit_label_available=train.available.max(),
                                last_calibration_label_available=calibrate.available.max(),
                                lower=subset.prediction - width, upper=subset.prediction + width,
                            ))
    return pd.concat(results, ignore_index=True)


def main():
    from lightgbm import LGBMRegressor

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    data = pd.read_csv(args.dataset, parse_dates=["observation_date", "target_date_h1", "target_date_h7"])
    if data.duplicated(["province_code", "observation_date"]).any():
        raise ValueError("Duplicate province/date in input")
    data = data.dropna(subset=FEATURES)
    encoded = pd.get_dummies(data.province_code, prefix="province_ind", dtype=int)
    results = evaluate(pd.concat([data, encoded], axis=1), lambda: LGBMRegressor(
        n_estimators=100, num_leaves=15, random_state=SEED, verbosity=-1, n_jobs=1,
    ))
    if not (results.last_fit_label_available < results.calibration_start).all():
        raise ValueError("Fit consumed a label from the calibration period")
    if not (results.last_calibration_label_available < results.cutoff).all():
        raise ValueError("Calibration consumed a label unavailable at cutoff")
    results = results[[
        "province_code", "observation_date", "available", "horizon", "scope", "model",
        "cutoff", "calibration_start", "last_fit_label_available", "last_calibration_label_available",
        "actual", "prediction", "lower", "upper",
    ]].copy()
    results["dataset_sha256"] = hashlib.sha256(args.dataset.read_bytes()).hexdigest()
    results["status"] = "VALIDATION_SENSITIVITY_ONLY"
    results["abs_error"] = (results.actual - results.prediction).abs()
    results["squared_error"] = (results.actual - results.prediction) ** 2
    results["covered"] = results.actual.between(results.lower, results.upper)
    results["interval_width"] = results.upper - results.lower
    metrics = results.groupby(["province_code", "horizon", "scope", "model", "cutoff"], as_index=False).agg(
        rows=("actual", "size"), mae=("abs_error", "mean"), mse=("squared_error", "mean"),
        coverage=("covered", "mean"), mean_interval_width=("interval_width", "mean"),
    )
    metrics["rmse"] = np.sqrt(metrics.pop("mse"))
    args.output.mkdir(parents=True, exist_ok=True)
    results.to_csv(args.output / "predictions.csv", index=False)
    metrics.to_csv(args.output / "metrics_by_fold.csv", index=False)
    print(results.groupby(["horizon", "scope", "model"])[["abs_error", "covered", "interval_width"]].mean().round(3))


if __name__ == "__main__":
    main()
