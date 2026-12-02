"""Rebuild the ML1 dataset and report only from user-supplied BBW archive files."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd

from src.ml.baselines.price_sensitivity import FEATURES, TEST_START, evaluate

PROVINCES = {"DAK_LAK": "Đắk Lắk", "DAK_NONG": "Đắk Nông", "GIA_LAI": "Gia Lai", "LAM_DONG": "Lâm Đồng"}
KEY = ["province_code", "observation_date"]


def read_archive(folder):
    records, inputs = [], []
    for path in sorted(folder.glob("req_*.json")):
        raw = path.read_bytes()
        source_rows = json.loads(raw.decode("utf-8-sig"))["data"]
        selected = []
        for row in source_rows:
            province = row["region"]
            if (province in PROVINCES and row["product"] == "COFFEE"
                    and row["series_code"] == f"COFFEE/{province}" and row["currency"] == "VND"
                    and row["unit"] == "VND/KG" and float(row["price"]) > 0):
                selected.append((province, row["quote_date_vn"], float(row["price"])))
        if not selected:
            raise ValueError(f"No eligible BBW observations in {path}")
        inputs.append({"path": path.as_posix(), "sha256": hashlib.sha256(raw).hexdigest(),
                       "source_rows": len(source_rows),
                       "selected_rows": len(selected), "first_date": min(r[1] for r in selected),
                       "last_date": max(r[1] for r in selected)})
        records.extend(selected)
    if not records:
        raise ValueError("No archive input files found")
    raw = pd.DataFrame(records, columns=[*KEY, "price_vnd_kg"])
    raw["observation_date"] = pd.to_datetime(raw.observation_date, format="%Y-%m-%d")
    # Repeated observations with conflicting prices have no verified vintage order.
    duplicates = raw.drop_duplicates()
    conflict = duplicates.duplicated(KEY, keep=False)
    clean = duplicates.loc[~conflict].sort_values(KEY).copy()
    if set(clean.province_code) != set(PROVINCES) or clean.duplicated(KEY).any():
        raise ValueError("Unexpected BBW grain or missing province")
    return clean, inputs, len(raw), int(conflict.sum()), int(duplicates.loc[conflict, KEY].drop_duplicates().shape[0])


def build_features(prices):
    result = []
    for province, frame in prices.groupby("province_code"):
        frame = frame.copy()
        price = frame.price_vnd_kg
        history = price.shift(1).rolling(7, min_periods=1)
        frame = frame.assign(province=PROVINCES[province], lag_1=price.shift(1), lag_7=price.shift(7),
                             rolling_mean_7=history.mean(), rolling_std_7=history.std())
        dates = frame.observation_date.tolist()
        values = frame.price_vnd_kg.tolist()
        for horizon in (1, 7):
            frame[f"target_h{horizon}"] = price.shift(-horizon)
            frame[f"target_date_h{horizon}"] = frame.observation_date.shift(-horizon)
            expected = list(zip(dates[horizon:], values[horizon:]))
            actual = list(zip(frame[f"target_date_h{horizon}"].iloc[:-horizon],
                              frame[f"target_h{horizon}"].iloc[:-horizon]))
            if actual != expected or not frame[f"target_date_h{horizon}"].iloc[-horizon:].isna().all():
                raise ValueError("BBW label does not follow the observed series calendar")
        result.append(frame)
    return pd.concat(result, ignore_index=True)


def evaluate_and_summarize(dataset):
    predictions = pd.concat([evaluate(dataset.dropna(subset=FEATURES), lag) for lag in (0, 1, 2)],
                            ignore_index=True)
    # Validation must not use outcomes that were still unavailable at the test boundary.
    predictions = predictions.loc[
        predictions.split.eq("test") | predictions.target_assumed_available.lt(TEST_START)
    ].copy()
    if not predictions.last_training_label_available.lt(predictions.training_cutoff).all():
        raise ValueError("Training includes an unavailable label")
    if not predictions.forecast_origin.lt(predictions.target_assumed_available).all():
        raise ValueError("A target is not in the future")
    keys = ["assumed_delay_days", "province", "horizon", "split"]
    if predictions.duplicated([*keys, "observation_date"]).any():
        raise ValueError("Duplicate forecast origin")
    long = predictions.melt(id_vars=[*keys, "actual", "training_cutoff"], value_vars=["naive", "ridge"],
                           var_name="model", value_name="prediction")
    error = long.prediction - long.actual
    long = long.assign(absolute_error=error.abs(), squared_error=error.pow(2))

    def metrics(dimensions):
        grouped = long.groupby([*dimensions, "model"], as_index=False).agg(
            rows=("actual", "size"), mae_vnd_kg=("absolute_error", "mean"), mse=("squared_error", "mean"),
        )
        grouped["rmse_vnd_kg"] = np.sqrt(grouped.pop("mse"))
        return grouped

    summary = metrics(keys)
    selected = (summary.loc[summary.split.eq("validation")].sort_values(["mae_vnd_kg", "model"])
                .drop_duplicates(keys[:-1])[[*keys[:-1], "model"]].rename(columns={"model": "selected_on_validation"}))
    summary = summary.merge(selected, on=keys[:-1], validate="many_to_one")
    return predictions, summary, metrics([*keys, "training_cutoff"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    prices, inputs, raw_rows, conflict_rows, conflict_keys = read_archive(args.archive)
    dataset = build_features(prices)
    predictions, summary, folds = evaluate_and_summarize(dataset)
    args.output.mkdir(parents=True, exist_ok=True)
    for name, frame in {"dataset": dataset, "predictions": predictions, "metrics": summary,
                        "metrics_by_fold": folds, "input_manifest": pd.DataFrame(inputs)}.items():
        frame.to_csv(args.output / f"{name}.csv", index=False)
    report = {
        "evaluation_status": "OFFLINE_RETROSPECTIVE",
        "input_files": len(inputs), "raw_selected_rows": raw_rows, "conflicting_distinct_price_rows": conflict_rows,
        "conflicting_keys_excluded": conflict_keys, "clean_rows": len(dataset),
        "first_date": dataset.observation_date.min().date().isoformat(),
        "last_date": dataset.observation_date.max().date().isoformat(),
        "dataset_sha256": hashlib.sha256((args.output / "dataset.csv").read_bytes()).hexdigest(),
        "prediction_rows": len(predictions),
        "availability": "Observation and label available at local midnight D+0/D+1/D+2, assumed.",
    }
    (args.output / "audit.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
