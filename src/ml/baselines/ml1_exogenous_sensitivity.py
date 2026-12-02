"""Matched-sample ML1 sensitivity using date-only futures and FX."""

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.ml.baselines.price_sensitivity import FEATURES, VALIDATION_START, TEST_START, END

VN = "Asia/Ho_Chi_Minh"
LABELS = ["target_h1", "target_h7", "target_date_h1", "target_date_h7"]
MODELS = {"naive": [], "ridge_domestic": FEATURES, "ridge_futures": [*FEATURES, "futures"],
          "ridge_fx": [*FEATURES, "fx"], "ridge_both": [*FEATURES, "futures", "fx"]}


def attach(prices, raw, name, delay):
    day, available = f"{name}_date", f"{name}_available"
    quotes = raw[["observation_date", "value"]].rename(columns={"observation_date": day, "value": name})
    quotes[day] = pd.to_datetime(quotes[day])
    if quotes[day].isna().any() or quotes[day].duplicated().any():
        raise ValueError(f"Expected unique dated quotes: {name}")
    hours = 6 if name == "futures" else 0
    quotes[available] = (quotes[day] + pd.Timedelta(days=delay, hours=hours)).dt.tz_localize(VN)
    joined = pd.merge_asof(prices.sort_values("forecast_origin"), quotes.sort_values(available),
                           left_on="forecast_origin", right_on=available)
    if name == "futures":
        close = (joined[day] + pd.Timedelta(hours=17, minutes=30)).dt.tz_localize("Europe/London").dt.tz_convert(VN)
        joined["london_close_proxy_vn"] = close
        if joined[available].lt(close).any():
            raise ValueError("Assumption precedes London close")
    if joined[available].gt(joined.forecast_origin).any() or joined[day].ge(joined.observation_date).any():
        raise ValueError(f"Temporal violation: {name}")
    joined[f"{name}_fresh"] = joined[name].notna() & (
        joined.observation_date - joined[day]
    ).between(pd.Timedelta(days=1), pd.Timedelta(days=7))
    return joined


def run_folds(joined, delay):
    predictions, coverage = [], []
    for province, history in joined.groupby("province_code"):
        for horizon in (1, 7):
            target, target_date = f"target_h{horizon}", f"target_date_h{horizon}"
            label_available = (history[target_date] + pd.Timedelta(days=1)).dt.tz_localize(VN)
            eligible = history[FEATURES].notna().all(axis=1) & history[target].notna() & label_available.notna()
            common = eligible & history.futures_fresh & history.fx_fresh
            split = np.where(history.observation_date.lt(TEST_START), "validation", "test")
            safe = (split == "test") | label_available.lt(TEST_START.tz_localize(VN))
            observed = history.loc[eligible & safe & history.observation_date.between(VALIDATION_START, END)].copy()
            observed["split"] = np.where(observed.observation_date.lt(TEST_START), "validation", "test")
            for evaluation, group in observed.groupby("split"):
                coverage.append({
                    "assumed_source_delay_days": delay, "province": province, "horizon": horizon,
                    "split": evaluation, "eligible": len(group), "futures_covered": int(group.futures_fresh.sum()),
                    "fx_covered": int(group.fx_fresh.sum()),
                    "matched": int((group.futures_fresh & group.fx_fresh).sum()),
                    "verified_futures": 0, "verified_fx": 0,
                    "futures_violations": int(group.futures_available.gt(group.forecast_origin).sum()),
                    "fx_violations": int(group.fx_available.gt(group.forecast_origin).sum()),
                })
            observed = observed.loc[observed.futures_fresh & observed.fx_fresh]
            for month, fold in observed.groupby(observed.observation_date.dt.to_period("M")):
                cutoff = month.start_time.tz_localize(VN)
                train = history.loc[common & history.forecast_origin.lt(cutoff) & label_available.lt(cutoff)]
                if len(train) < 30:
                    raise ValueError(f"Insufficient training samples: {province}, {horizon}, {month}")
                result = fold[["province_code", "observation_date", "forecast_origin", "split",
                               "futures_date", "futures_available", "fx_date", "fx_available"]].assign(
                    horizon=horizon, delay=delay, cutoff=cutoff, actual=fold[target],
                    target_date=fold[target_date], last_train_label_available=label_available.loc[train.index].max(),
                    train_rows=len(train),
                )
                for name, features in MODELS.items():
                    if features:
                        model = make_pipeline(StandardScaler(), Ridge(alpha=10))
                        model.fit(train[features], train[target])
                        result[name] = model.predict(fold[features])
                    else:
                        result[name] = fold.price_vnd_kg
                predictions.append(result)
    return predictions, coverage


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("prices", "futures", "fx", "output"):
        p.add_argument(f"--{name}", type=Path, required=True)
    args = p.parse_args()
    prices = pd.read_csv(args.prices, parse_dates=["observation_date", "target_date_h1", "target_date_h7"])
    key = ["province_code", "observation_date"]
    if prices[key].isna().any().any() or prices.duplicated(key).any():
        raise ValueError("Invalid BBW grain")
    prices["forecast_origin"] = (prices.observation_date + pd.Timedelta(hours=20)).dt.tz_localize(VN)
    sources = {key: pd.read_json(getattr(args, key), encoding="utf-8-sig") for key in ("futures", "fx")}
    sources["futures"] = sources["futures"].loc[sources["futures"].quality_status.eq("PASS")]
    all_predictions, audits, joins = [], [], []
    for delay in (1, 2):
        joined = prices
        for key_name, source in sources.items():
            joined = attach(joined, source, key_name, delay)
        pd.testing.assert_frame_equal(prices.set_index(key)[LABELS].sort_index(),
                                      joined.set_index(key)[LABELS].sort_index())
        predictions, coverage = run_folds(joined, delay)
        all_predictions.extend(predictions)
        audits.extend(coverage)
        joins.append(joined.assign(assumed_source_delay_days=delay))
    records = pd.concat(all_predictions, ignore_index=True)
    assert records.last_train_label_available.lt(records.cutoff).all()
    keys = ["delay", "province_code", "horizon", "split"]
    long = records.melt(id_vars=[*keys, "cutoff", "actual"], value_vars=list(MODELS),
                        var_name="model", value_name="predicted")
    error = long.predicted - long.actual
    long = long.assign(ae=error.abs(), se=error.pow(2))

    def summarize(fields):
        result = long.groupby([*fields, "model"], as_index=False).agg(
            rows=("actual", "size"), mae=("ae", "mean"), mse=("se", "mean"))
        return result.assign(rmse=np.sqrt(result.pop("mse")))

    metrics = summarize(keys)
    identity = keys[:-1]
    winners = (metrics.loc[metrics.split.eq("validation")].sort_values(["mae", "model"])
               .drop_duplicates(identity)[[*identity, "model", "mae"]].rename(columns={"mae": "validation_mae"}))
    winners = winners.merge(metrics.loc[metrics.split.eq("test")].drop(columns="split"),
                            on=[*identity, "model"], how="left", validate="one_to_one")
    args.output.mkdir(parents=True, exist_ok=True)
    for name, result in {"coverage": pd.DataFrame(audits), "predictions": records,
                         "metrics": metrics, "metrics_by_fold": summarize([*keys, "cutoff"]),
                         "validation_choices": winners, "joins": pd.concat(joins)}.items():
        result.to_csv(args.output / f"{name}.csv", index=False)
    manifest = {
        "status": "RETROSPECTIVE_SENSITIVITY_ONLY", "base_rows": len(prices), "label_mismatches": 0,
        "forecast_origin": "20:00 Vietnam assumed", "futures_delay": "06:00 Vietnam on D+1 or D+2",
        "fx_delay": "00:00 Vietnam on D+1 or D+2", "max_age_days": 7,
        "bbw_label_availability": "00:00 Vietnam at target D+1 assumed",
        "sha256": {name: hashlib.sha256(getattr(args, name).read_bytes()).hexdigest()
                   for name in ("prices", "futures", "fx")},
    }
    (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(f"{len(prices)} BBW rows; {len(records)} matched forecast origins across both assumptions.")


if __name__ == "__main__":
    main()
