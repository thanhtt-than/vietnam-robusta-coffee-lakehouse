"""Run reproducible ML2–ML4 baseline comparisons on historical snapshots."""

import argparse
import csv
import re
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression, Ridge
from sklearn.metrics import average_precision_score, brier_score_loss, mean_absolute_error
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.ml.baselines.price_sensitivity import FEATURES

PRICE_HOLDOUT_START = pd.Timestamp("2026-07-01")
EXPORT_HOLDOUT_START = pd.Timestamp("2025-07-01")


def price_tasks(path):
    price = pd.read_csv(path, parse_dates=["observation_date", "target_date_h7"])
    if price.duplicated(["province_code", "observation_date"]).any():
        raise ValueError("Duplicate province/date")
    for province, frame in price.groupby("province_code"):
        frame = frame.sort_values("observation_date").copy()
        log_return = np.log(frame.price_vnd_kg).diff()
        future_returns = pd.concat([log_return.shift(-step) for step in range(1, 8)], axis=1)
        frame["volatility"] = future_returns.std(axis=1, skipna=False)
        frame["historical_volatility"] = log_return.rolling(7).std()
        frame["target_available"] = frame.target_date_h7 + pd.Timedelta(days=1)
        frame["origin"] = frame.observation_date + pd.Timedelta(days=1)
        frame = frame.dropna(subset=["target_h7", "volatility", "historical_volatility", *FEATURES])
        frame["direction_up"] = (frame.target_h7 > frame.price_vnd_kg).astype(int)
        frame["downside"] = (frame.target_h7 <= 0.95 * frame.price_vnd_kg).astype(int)
        for target in ("direction_up", "downside", "volatility"):
            baseline = "historical_volatility" if target == "volatility" else None
            yield province, target, 7, frame, FEATURES + ["historical_volatility"], baseline, "2026-01-01"


def read_national_trade(directory):
    rows = []
    for path in sorted(directory.glob("*.csv")):
        name = path.name.casefold()
        if "trị giá và mặt hàng xuất khẩu" not in name:
            continue
        year = int(path.stem[-4:])
        with path.open(encoding="utf-8-sig", newline="") as source:
            data = list(csv.reader(source))
        month_header = re.compile(r"\btháng\s*0?([1-9]|1[0-2])\b", re.IGNORECASE)
        headers = [
            [(int(match[1]), index) for index, cell in enumerate(row)
             if (match := month_header.search(cell))]
            for row in data[:8]
        ]
        months = max(headers, key=len)
        if not months or [month for month, _ in months] != list(range(1, len(months) + 1)):
            raise ValueError(f"Invalid month header: {path}")
        coffee, = (row for row in data if row and any(cell.strip().casefold() == "cà phê" for cell in row[:3]))
        for month, index in months:
            quantity, value = (int("".join(cell.split())) for cell in coffee[index:index + 2])
            rows.append((pd.Timestamp(year, month, 1), quantity, value))
    trade = pd.DataFrame(rows, columns=["month", "quantity_tonnes", "value_usd_thousand"]).set_index("month").sort_index()
    if not trade.index.is_unique or not trade.index.equals(pd.date_range(trade.index.min(), trade.index.max(), freq="MS")):
        raise ValueError("National export series must contain exactly one row per contiguous month")
    return trade


def export_tasks(directory):
    trade = read_national_trade(directory)
    for target in trade.columns:
        series = trade[target]
        for horizon in (1, 3):
            # Issue at the start of a month, using data through two months earlier.
            # This assumes availability by the start of the second following month.
            frame = pd.DataFrame({
                "origin": trade.index,
                target: series.shift(-horizon).to_numpy(),
                "target_available": trade.index + pd.DateOffset(months=horizon + 2),
                "seasonal_naive": series.shift(12 - horizon).to_numpy(),
                "lag_2": series.shift(2).to_numpy(),
                "lag_3": series.shift(3).to_numpy(),
                "lag_12": series.shift(12).to_numpy(),
            }).dropna()
            yield "VN", target, horizon, frame, ["lag_2", "lag_3", "lag_12", "seasonal_naive"], "seasonal_naive", "2024-01-01"


def backtest(entity, target, horizon, frame, features, baseline, start):
    binary = baseline is None
    results = []
    eligible = frame.loc[frame.origin >= start]
    for month, fold in eligible.groupby(eligible.origin.dt.to_period("M")):
        cutoff = month.start_time
        train = frame.loc[(frame.origin < cutoff) & (frame.target_available < cutoff)]
        if len(train) < 24:
            raise ValueError(f"Insufficient training data for {entity} {target} {month}")
        if binary:
            reference = np.repeat(train[target].mean(), len(fold))
            if train[target].nunique() == 1:
                prediction = reference
            else:
                model = make_pipeline(StandardScaler(), LogisticRegression())
                model.fit(train[features], train[target])
                prediction = model.predict_proba(fold[features])[:, 1]
        else:
            reference = fold[baseline]
            model = make_pipeline(StandardScaler(), Ridge(alpha=10))
            model.fit(train[features], train[target])
            prediction = np.maximum(model.predict(fold[features]), 0)
        results.append(pd.DataFrame({
            "entity": entity, "target": target, "horizon": horizon,
            "origin": fold.origin, "target_available": fold.target_available,
            "cutoff": cutoff, "last_train_label_available": train.target_available.max(),
            "actual": fold[target], "baseline": reference, "candidate": prediction,
            "status": "SENSITIVITY_ONLY",
        }))
    return pd.concat(results, ignore_index=True)


def summarize(predictions):
    for (entity, target, horizon), group in predictions.groupby(["entity", "target", "horizon"]):
        for model in ("baseline", "candidate"):
            actual, predicted = group.actual, group[model]
            if target in {"direction_up", "downside"}:
                yield entity, target, horizon, model, len(group), "brier", brier_score_loss(actual, predicted)
                if actual.nunique() == 2:
                    yield entity, target, horizon, model, len(group), "pr_auc_ap", average_precision_score(actual, predicted)
            else:
                yield entity, target, horizon, model, len(group), "mae", mean_absolute_error(actual, predicted)
                if entity == "VN":
                    yield entity, target, horizon, model, len(group), "wape_pct", 100 * (actual - predicted).abs().sum() / actual.abs().sum()


def compare_on_holdout(predictions):
    for (entity, target, horizon), group in predictions.groupby(["entity", "target", "horizon"]):
        start = EXPORT_HOLDOUT_START if entity == "VN" else PRICE_HOLDOUT_START
        validation = group.loc[(group.origin < start) & (group.target_available < start)]
        holdout = group.loc[group.origin >= start]
        if validation.empty or holdout.empty:
            raise ValueError(f"Empty validation or holdout: {entity}, {target}, +{horizon}")
        if target in {"direction_up", "downside"}:
            score, metric = brier_score_loss, "brier"
        else:
            score, metric = mean_absolute_error, "mae"
        baseline = score(validation.actual, validation.baseline)
        candidate = score(validation.actual, validation.candidate)
        selected = "candidate" if candidate < baseline else "baseline"
        yield {
            "entity": entity,
            "target": target,
            "horizon": horizon,
            "holdout_start": start.date(),
            "metric": metric,
            "validation_rows": len(validation),
            "last_validation_label_available": validation.target_available.max().date(),
            "validation_baseline": baseline,
            "validation_candidate": candidate,
            "validation_choice": selected,
            "holdout_rows": len(holdout),
            "holdout_baseline": score(holdout.actual, holdout.baseline),
            "holdout_selected": score(holdout.actual, holdout[selected]),
            "status": "SENSITIVITY_ONLY",
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--price", type=Path, required=True)
    parser.add_argument("--trade", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    tasks = [*price_tasks(args.price), *export_tasks(args.trade)]
    predictions = pd.concat([backtest(*task) for task in tasks], ignore_index=True)
    metrics = pd.DataFrame(summarize(predictions), columns=[
        "entity", "target", "horizon", "model", "rows", "metric", "value",
    ])
    comparison = pd.DataFrame(compare_on_holdout(predictions))
    args.output.mkdir(parents=True, exist_ok=True)
    predictions.to_csv(args.output / "predictions.csv", index=False)
    metrics.to_csv(args.output / "metrics.csv", index=False)
    comparison.to_csv(args.output / "holdout_comparison.csv", index=False)
    print(f"{len(predictions)} forecast origins, {len(metrics)} metrics")


if __name__ == "__main__":
    main()
