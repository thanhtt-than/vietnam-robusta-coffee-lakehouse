"""Evaluate ML2 and ML4 on the verified offline ML1 observation calendar."""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression, Ridge
from sklearn.metrics import average_precision_score, brier_score_loss
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.ml.baselines.ml1_offline_report import build_features, read_archive
from src.ml.baselines.price_sensitivity import FEATURES, TEST_START

START = pd.Timestamp("2026-01-01")
DELAY = pd.Timedelta(days=1)
HORIZON = 7
TASKS = ("direction_up", "downside", "volatility")
MODEL_FEATURES = [*FEATURES, "historical_volatility"]


def label_series(frame):
    frame = frame.copy()
    price = frame.price_vnd_kg
    log_return = np.log(price).diff()
    returns = pd.concat([log_return.shift(-step) for step in range(1, HORIZON + 1)], axis=1)
    frame["volatility"] = returns.std(axis=1, skipna=False, ddof=1)
    frame["historical_volatility"] = log_return.rolling(HORIZON).std(ddof=1)
    windows = np.lib.stride_tricks.sliding_window_view(price.to_numpy(), HORIZON + 1)
    expected = np.diff(np.log(windows), axis=1).std(axis=1, ddof=1)
    np.testing.assert_allclose(frame.volatility.iloc[:-HORIZON], expected, rtol=0, atol=1e-14)
    if not frame.volatility.iloc[-HORIZON:].isna().all():
        raise ValueError("Incomplete future window was labeled")
    frame["direction_up"] = frame.target_h7.gt(price)
    # Compare integer VND/kg prices by cross multiplication to include exactly -5%.
    frame["downside"] = frame.target_h7.mul(100).le(price.mul(95))
    frame["flat"] = frame.target_h7.eq(price)
    frame["origin"] = frame.observation_date + DELAY
    frame["target_available"] = frame.target_date_h7 + DELAY
    frame["exclusion"] = np.select(
        [frame.target_date_h7.isna(), frame[MODEL_FEATURES].isna().any(axis=1),
         frame.origin.lt(START), frame.origin.lt(TEST_START) & frame.target_available.ge(TEST_START)],
        ["incomplete_future", "incomplete_history", "training_history", "validation_boundary"],
        default="evaluated",
    )
    return frame


def plan_folds(dataset):
    plans, counts = [], []
    for entity, frame in dataset.groupby("province_code"):
        eligible = frame.loc[frame.exclusion.eq("evaluated")]
        for month, fold in eligible.groupby(eligible.origin.dt.to_period("M")):
            cutoff = month.start_time
            train = frame.loc[(frame.origin < cutoff) & (frame.target_available < cutoff)].dropna(subset=MODEL_FEATURES)
            if train.empty or not fold.origin.lt(fold.target_available).all():
                raise ValueError(f"Invalid time split for {entity} {month}")
            split = "validation" if cutoff < TEST_START else "test"
            for task in TASKS:
                binary = task != "volatility"
                counts.append(dict(entity=entity, target=task, split=split, cutoff=cutoff,
                                   train_rows=len(train), rows=len(fold),
                                   train_events=int(train[task].sum()) if binary else None,
                                   events=int(fold[task].sum()) if binary else None,
                                   train_flat=int(train.flat.sum()), flat=int(fold.flat.sum()),
                                   last_train_label_available=train.target_available.max()))
                plans.append((entity, cutoff, split, task, train, fold))
    return plans, pd.DataFrame(counts)


def predict(plans):
    predictions = []
    for entity, cutoff, split, task, train, fold in plans:
        binary = task != "volatility"
        reference = train[task].mean() if binary else fold.historical_volatility
        status = "OK"
        if binary and train[task].nunique() < 2:
            candidate = np.nan
            status = "TRAIN_SINGLE_CLASS"
        else:
            estimator = LogisticRegression(max_iter=1000) if binary else Ridge(alpha=10)
            model = make_pipeline(StandardScaler(), estimator).fit(train[MODEL_FEATURES], train[task])
            candidate = (model.predict_proba(fold[MODEL_FEATURES])[:, 1] if binary
                         else model.predict(fold[MODEL_FEATURES]).clip(min=0))
        predictions.append(fold[["observation_date", "origin", "target_date_h7", "target_available", "flat"]].assign(
            entity=entity, cutoff=cutoff, split=split, target=task, horizon=HORIZON,
            assumed_delay_days=DELAY.days, actual=fold[task].astype(float), baseline=reference,
            candidate=candidate, fit_status=status, status="OFFLINE_RETROSPECTIVE",
        ))
    result = pd.concat(predictions, ignore_index=True)
    if result.duplicated(["entity", "target", "origin"]).any():
        raise ValueError("Duplicate forecast origin")
    return result


def summarize(predictions, keys):
    records = []
    for key, group in predictions.groupby(keys):
        shared = group.dropna(subset=["candidate"])
        binary = group.target.iloc[0] != "volatility"
        for name in ("baseline", "candidate"):
            actual, estimate = shared.actual, shared[name]
            record = dict(zip(keys, key))
            record.update(model=name, eligible_rows=len(group), rows=len(shared), horizon=HORIZON,
                          assumed_delay_days=DELAY.days,
                          events=int(actual.sum()) if binary else None,
                          eligible_events=int(group.actual.sum()) if binary else None)
            if binary:
                scoreable = actual.nunique() == 2
                record.update(brier=brier_score_loss(actual, estimate) if len(shared) else np.nan,
                              pr_auc_ap=average_precision_score(actual, estimate) if scoreable else np.nan,
                              pr_status=("NO_COMMON_FIT" if shared.empty else
                                         "OK" if scoreable else "EVAL_SINGLE_CLASS"))
            else:
                error = estimate - actual
                record.update(mae=error.abs().mean(), rmse=np.sqrt(error.pow(2).mean()))
            records.append(record)
    return pd.DataFrame(records)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("archive", "manifest", "output"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    args = parser.parse_args()
    prices, inputs, raw_rows, _, conflicts = read_archive(args.archive)
    manifest = pd.DataFrame(inputs)
    expected = pd.read_csv(args.manifest)
    # The archive may be specified by absolute path. Identity uses filename and content.
    for table in (manifest, expected):
        table["path"] = table.path.map(lambda path: Path(path).name)
    pd.testing.assert_frame_equal(manifest, expected)
    dataset = pd.concat([label_series(group) for _, group in build_features(prices).groupby("province_code")])
    plans, counts = plan_folds(dataset)
    args.output.mkdir(parents=True, exist_ok=True)
    counts.to_csv(args.output / "fold_counts.csv", index=False)
    predictions = predict(plans)
    keys = ["entity", "target", "split"]
    metrics = summarize(predictions, keys)
    validation = metrics.loc[metrics.split.eq("validation")].assign(
        score=lambda rows: rows.brier.fillna(rows.mae)
    )
    selected = (validation.dropna(subset="score").sort_values(["score", "model"])
                .drop_duplicates(keys[:2])[["entity", "target", "model"]]
                .rename(columns={"model": "selected_on_validation"}))
    metrics = metrics.merge(selected, on=keys[:2], how="left", validate="many_to_one")
    outputs = {
        "metrics": metrics, "metrics_by_fold": summarize(predictions, [*keys, "cutoff"]),
        "predictions": predictions, "input_manifest": pd.DataFrame(inputs),
        "calendar_audit": dataset[["province_code", "observation_date", "origin", "target_date_h7",
                                    "target_available", "exclusion", "flat"]],
    }
    for name, frame in outputs.items():
        frame.to_csv(args.output / f"{name}.csv", index=False)
    print(f"{len(inputs)} verified inputs, {raw_rows} raw observations, {conflicts} conflicting keys, "
          f"{len(dataset)} clean observations, {len(predictions)} outcome rows")


if __name__ == "__main__":
    main()
