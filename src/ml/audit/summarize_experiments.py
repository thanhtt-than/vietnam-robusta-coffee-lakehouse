"""Calculate additional diagnostics from existing sensitivity predictions."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, brier_score_loss, precision_recall_curve

from src.ml.baselines.additional_sensitivity import EXPORT_HOLDOUT_START, PRICE_HOLDOUT_START


def risk_metrics(validation, holdout, column):
    actual, probability = validation.actual, validation[column]
    result = {"validation_events": int(actual.sum()), "holdout_events": int(holdout.actual.sum())}
    if actual.nunique() == 2:
        precision, recall, thresholds = precision_recall_curve(actual, probability)
        f1 = 2 * precision[:-1] * recall[:-1] / np.maximum(precision[:-1] + recall[:-1], 1e-12)
        threshold = float(thresholds[np.flatnonzero(f1 == f1.max())[-1]])
        alerts = holdout[column] >= threshold
        hits = int((alerts & holdout.actual.eq(1)).sum())
        result.update(
            threshold=float(threshold), alerts=int(alerts.sum()),
            precision=hits / int(alerts.sum()) if alerts.any() else None,
            recall=hits / result["holdout_events"] if result["holdout_events"] else None,
        )
    result["brier"] = float(brier_score_loss(holdout.actual, holdout[column]))
    result["average_precision"] = (
        float(average_precision_score(holdout.actual, holdout[column])) if holdout.actual.nunique() == 2 else None
    )
    bands = pd.cut(holdout[column], np.linspace(0, 1, 6), include_lowest=True)
    result["calibration_bins"] = [
        {"band": str(band), "rows": len(group), "mean_probability": float(group[column].mean()),
         "observed_rate": float(group.actual.mean())}
        for band, group in holdout.groupby(bands, observed=True)
    ]
    return result


def regression_metrics(group, column):
    error = group[column] - group.actual
    denominator = group.actual.abs().sum()
    return {
        "mae": float(error.abs().mean()),
        "rmse": float(np.sqrt(error.pow(2).mean())),
        "bias_prediction_minus_actual": float(error.mean()),
        "wape_pct": float(100 * error.abs().sum() / denominator) if denominator else None,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--predictions", type=Path, required=True)
    args = parser.parse_args()
    data = pd.read_csv(args.predictions, parse_dates=["origin", "target_available", "cutoff", "last_train_label_available"])
    if data.duplicated(["entity", "target", "horizon", "origin"]).any():
        raise ValueError("Duplicate prediction key")
    if not (data.last_train_label_available < data.cutoff).all():
        raise ValueError("Training label available at or after fold cutoff")
    result = []
    for (entity, target, horizon), group in data.groupby(["entity", "target", "horizon"]):
        boundary = EXPORT_HOLDOUT_START if entity == "VN" else PRICE_HOLDOUT_START
        validation = group.loc[(group.origin < boundary) & (group.target_available < boundary)]
        holdout = group.loc[group.origin >= boundary]
        for model in ("baseline", "candidate"):
            metrics = (
                risk_metrics(validation, holdout, model) if target in {"direction_up", "downside"}
                else regression_metrics(holdout, model)
            )
            result.append({"entity": entity, "target": target, "horizon": int(horizon),
                           "model": model, "rows": len(holdout), **metrics})
    print(json.dumps({
        "status": "RETROSPECTIVE_SENSITIVITY_DIAGNOSTICS",
        "predictions_sha256": hashlib.sha256(args.predictions.read_bytes()).hexdigest(),
        "threshold_selection": "Highest validation F1, ties use the higher threshold. Existing holdout was previously viewed.",
        "groups": result,
    }, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
