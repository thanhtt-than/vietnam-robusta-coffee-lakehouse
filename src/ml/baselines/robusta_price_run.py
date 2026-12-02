"""Compare domestic Robusta price forecasts on verified, offline BBW data."""

import argparse
import hashlib
import json
import platform
from datetime import datetime, timedelta, timezone
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

import numpy as np
import pandas as pd
from lightgbm import LGBMRegressor
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.ml.baselines.ml1_offline_report import build_features, read_archive
from src.ml.baselines.price_sensitivity import FEATURES, TEST_START, VALIDATION_START

SEED = 42
VN = timezone(timedelta(hours=7))
DELAY = pd.Timedelta(days=1)
FEATURE_COLUMNS = [*FEATURES, "change_1"]
MODELS = ("naive", "ridge", "lightgbm")
GRID = {"ridge": [{"alpha": a} for a in (1, 10, 100, 1000)],
        "lightgbm": [{"num_leaves": leaves, "n_estimators": rounds}
                     for leaves in (7, 15) for rounds in (40, 80)]}
LGB_FIXED = dict(max_depth=4, min_child_samples=25, learning_rate=.05, random_state=SEED,
                 n_jobs=1, verbosity=-1, deterministic=True, force_col_wise=True)


def fit(model, params, train):
    if model == "ridge":
        result = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(), Ridge(**params))
    else:
        result = LGBMRegressor(**LGB_FIXED, **params)
    result.fit(train[FEATURE_COLUMNS], train.actual)
    return result


def predict(train, target, model, params, rounds=None):
    if model == "naive":
        return target.price_vnd_kg.to_numpy()
    values = np.empty(len(target))
    for province, rows in target.groupby("province_code"):
        sample = train.loc[train.province_code.eq(province)]
        if len(sample) < 30:
            raise ValueError(f"Too few training rows for {province}")
        fitted = fit(model, params, sample)
        if rounds is not None and model == 'lightgbm':
            rounds[str(province)] = int(fitted.n_estimators_)
        values[target.index.get_indexer(rows.index)] = fitted.predict(rows[FEATURE_COLUMNS])
    if not np.isfinite(values).all():
        raise ValueError(f"Nonfinite predictions for {model}")
    return values


def data_for_horizon(dataset, h):
    target = dataset.rename(columns={f"target_h{h}": "actual", f"target_date_h{h}": "target_date"}).copy()
    target = target.dropna(subset=["actual", "target_date"])
    target["label_available"] = target.target_date + DELAY
    target["forecast_origin"] = target.observation_date + DELAY
    assert target.forecast_origin.lt(target.label_available).all()
    return target


def evaluate(dataset):
    frames, selections, tuning, coverage = [], [], [], []
    for h in (1, 7):
        target = data_for_horizon(dataset, h)
        validation = target.loc[target.forecast_origin.ge(VALIDATION_START)
                                & target.forecast_origin.lt(TEST_START) & target.label_available.lt(TEST_START)]
        test = target.loc[target.forecast_origin.ge(TEST_START)]
        train = target.loc[target.label_available.lt(VALIDATION_START)]
        refit = target.loc[target.label_available.lt(TEST_START)]
        assert len(validation) and len(test) and train.forecast_origin.lt(VALIDATION_START).all()
        assert refit.forecast_origin.lt(TEST_START).all()
        validation_scores, parameters, actual_rounds = {}, {"naive": {}}, {}
        for model in MODELS:
            scored = []
            for params in GRID.get(model, [{}]):
                rounds = {}
                estimate = predict(train, validation, model, params, rounds=rounds)
                mae = float(np.abs(estimate - validation.actual).mean())
                scored.append((mae, params, estimate, rounds))
                tuning.append(dict(horizon=h, model=model, parameters=json.dumps(params), validation_mae=mae))
            loss, params, estimate, validation_rounds = min(scored, key=lambda item: item[0])
            test_rounds = {}
            test_estimate = predict(refit, test, model, params, rounds=test_rounds)
            if model == "lightgbm":
                actual_rounds = {"validation_fit": validation_rounds, "test_refit": test_rounds}
            validation_scores[model] = loss
            parameters[model] = params
            for split, rows, values, training, cutoff in (
                ("validation", validation, estimate, train, VALIDATION_START),
                ("test", test, test_estimate, refit, TEST_START),
            ):
                keys = ["province_code", "series_code", "observation_date", "forecast_origin", "target_date",
                        "label_available", "actual"]
                frames.append(rows[keys].assign(horizon=h, split=split, model=model, prediction=values,
                                               training_cutoff=cutoff, last_training_label=training.label_available.max()))
        winner = min(MODELS, key=validation_scores.get)
        selections.append(dict(horizon=h, model=winner, validation_mae=validation_scores[winner],
                               naive_mae=validation_scores["naive"], parameters=parameters[winner],
                               configurations=parameters, lightgbm_actual_rounds=actual_rounds))
        for split, rows in (("validation", validation), ("test", test)):
            coverage.extend(dict(horizon=h, split=split, province_code=province, eligible_rows=len(group))
                            for province, group in rows.groupby("province_code"))
    predictions = pd.concat(frames, ignore_index=True)
    predictions["error"] = predictions.prediction - predictions.actual
    key = ["series_code", "forecast_origin", "horizon", "split"]
    assert not predictions.duplicated([*key, "model"]).any()
    assert predictions.groupby(key).model.nunique().eq(len(MODELS)).all()
    assert predictions.last_training_label.lt(predictions.training_cutoff).all()
    all_rows = predictions.assign(province_code="ALL")
    metrics = pd.concat([predictions, all_rows]).groupby(
        ["province_code", "horizon", "split", "model"], as_index=False
    ).agg(rows=("error", "size"), mae=("error", lambda x: x.abs().mean()),
          rmse=("error", lambda x: np.sqrt(x.pow(2).mean())), bias=("error", "mean"))
    dimensions = ["province_code", "horizon", "split"]
    naive = metrics.loc[metrics.model.eq("naive"), [*dimensions, "mae"]].rename(columns={"mae": "naive_mae"})
    metrics = metrics.merge(naive, on=dimensions, validate="many_to_one")
    metrics["improvement_pct"] = 100 * (metrics.naive_mae - metrics.mae) / metrics.naive_mae.where(metrics.naive_mae.gt(0))
    eligible = pd.DataFrame(coverage)
    eligible = pd.concat([eligible, eligible.groupby(["horizon", "split"], as_index=False).eligible_rows.sum()
                          .assign(province_code="ALL")], ignore_index=True)
    metrics = metrics.merge(eligible, on=dimensions, validate="many_to_one")
    metrics["common_rows"] = metrics.eligible_rows
    metrics["coverage_pct"] = 100 * metrics.rows / metrics.eligible_rows
    return predictions, metrics, selections, pd.DataFrame(tuning)


def dry_run(dataset, decisions, run_id):
    latest = dataset.groupby("province_code").tail(1).copy()
    records = []
    for decision in decisions:
        h, model = decision["horizon"], decision["model"]
        labels = data_for_horizon(dataset, h)
        for _, row in latest.iterrows():
            origin = row.observation_date + DELAY
            train = labels.loc[labels.label_available.lt(origin)]
            one = row.to_frame().T
            one[FEATURE_COLUMNS] = one[FEATURE_COLUMNS].astype(float)
            value = predict(train, one, model, decision["parameters"])[0]
            records.append(dict(run_id=run_id, status="Dự báo chạy thử", province_code=row.province_code,
                                series_code=row.series_code, horizon=h, model=model, prediction=float(value),
                                observation_date=str(row.observation_date.date()),
                                simulated_origin=str(origin.date()), target_date=None))
    return pd.DataFrame(records)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--reference-manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    now = datetime.now(VN)
    run_id = f"{now:%Y%m%dT%H%M%S}-{uuid4().hex[:8]}"
    prices, inputs, raw_rows, conflicts, conflict_keys = read_archive(args.archive)
    reference = pd.read_csv(args.reference_manifest)
    manifest = pd.DataFrame(inputs)
    cols = ["sha256", "source_rows", "selected_rows", "first_date", "last_date"]
    pd.testing.assert_frame_equal(manifest[cols], reference[cols])
    dataset = build_features(prices)
    dataset["series_code"] = "COFFEE/" + dataset.province_code
    dataset["change_1"] = dataset.price_vnd_kg - dataset.lag_1
    assert not dataset.duplicated(["series_code", "observation_date"]).any()
    predictions, metrics, decisions, tuning = evaluate(dataset)
    for row in decisions:
        row["run_id"] = run_id
    metadata = dict(run_id=run_id, run_at_vn=now.isoformat(timespec="seconds"),
                    report_as_of_vn="2026-11-25", source="31 BBW JSON, COFFEE/<tỉnh>, VND/KG",
                    verified_date_min=str(dataset.observation_date.min().date()),
                    verified_date_max=str(dataset.observation_date.max().date()),
                    provinces=dataset.groupby("province_code").size().to_dict(), source_rows=int(manifest.source_rows.sum()),
                    eligible_raw_rows=raw_rows, clean_rows=len(dataset),
                    exact_duplicates=raw_rows - len(dataset) - conflicts,
                    conflicting_price_rows=conflicts, conflicting_keys=conflict_keys,
                    invalid_date_rows=0, excluded_by_source_filter=int(manifest.source_rows.sum())-raw_rows,
                    availability="D+1 lúc 00:00 giờ Việt Nam, giả định cho báo giá và nhãn",
                    horizons="1 và 7 quan sát của cùng chuỗi, không cộng ngày lịch",
                    validation_start=str(VALIDATION_START.date()), test_start=str(TEST_START.date()), retrospective=True,
                    features=FEATURE_COLUMNS, ridge_missing="Điền median fit riêng theo tập train và tỉnh",
                    lightgbm_missing="Xử lý thiếu giá trị nguyên bản của LightGBM",
                    tie_break="Naive, Ridge, LightGBM; cấu hình cùng MAE chọn mục đầu trong grid",
                    seed=SEED, lightgbm_fixed=LGB_FIXED, grid=GRID, selections=decisions,
                    versions={"python":platform.python_version(), **{k:version(k) for k in
                              ("pandas","numpy","scikit-learn","lightgbm")}})
    out = args.output / run_id
    out.mkdir(parents=True)
    manifest.to_csv(out / "input_manifest.csv", index=False)
    dataset.to_csv(out / "dataset.csv", index=False)
    predictions.assign(run_id=run_id).to_csv(out / "predictions.csv", index=False)
    metrics.assign(run_id=run_id).to_csv(out / "metrics.csv", index=False)
    tuning.to_csv(out / "validation_grid.csv", index=False)
    dry_run(dataset, decisions, run_id).to_csv(out / "trial_forecasts.csv", index=False)
    (out / "run.json").write_text(json.dumps(metadata, ensure_ascii=False, indent=2), encoding="utf-8")
    pointer = args.output / f".{run_id}.tmp"
    pointer.write_text(run_id + "\n", encoding="utf-8")
    pointer.replace(args.output / "latest.txt")
    print(f"RUN {run_id}")
    print(metrics.loc[metrics.province_code.eq("ALL")].to_string(index=False))


if __name__ == "__main__":
    main()
