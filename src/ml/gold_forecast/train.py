"""Train direct price regressors on Gold exports, split chronologically."""
import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from sklearn.impute import SimpleImputer
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from threadpoolctl import threadpool_limits

DAY = pd.Timedelta(days=1)
VN = "Asia/Ho_Chi_Minh"
FUELS = {"FUEL/DO_0_05S_II_V1": "diesel", "FUEL/XANG_E5_RON_92_II_V1": "gasoline_e5"}
FEATURE_GROUPS = {
    "province": ["province"],
    "calendar": ["month_sin", "month_cos", "weekday_sin", "weekday_cos"],
    "weather": ["temperature", "rain", "temperature_7d", "rain_7d"],
    "fuel": list(FUELS.values()),
}
NUMERIC = FEATURE_GROUPS["calendar"] + FEATURE_GROUPS["weather"] + FEATURE_GROUPS["fuel"]
FEATURES = ["province", *NUMERIC]
WEATHER_MAX_AGE = 2 * DAY
FUEL_MAX_AGE = 21 * DAY


def read_inputs(root):
    if not (root / "_SUCCESS").is_file():
        raise ValueError("Missing _SUCCESS. Run the complete Gold export first.")
    result = []
    for name, keys in (("prices", ["date", "province"]), ("weather", ["date", "province"]),
                       ("fuel", ["date", "series"])):
        frame = pd.read_csv(root / f"{name}.csv", parse_dates=["date"])
        if frame.empty or frame[keys].isna().any().any() or frame.duplicated(keys).any():
            raise ValueError(f"Empty or invalid keys in {name}.csv")
        result.append(frame)
    return result


def align_features(opportunities, weather, fuel, weather_delay):
    data = opportunities.sort_values("issue_date").copy()
    parts = []
    for province, station in weather.groupby("province"):
        daily = station.set_index("date")[["temperature", "rain"]].sort_index().asfreq("D")
        daily["temperature_7d"] = daily.temperature.rolling(7, min_periods=4).mean()
        daily["rain_7d"] = daily.rain.rolling(7, min_periods=7).sum()
        daily["weather_date"] = daily.index
        daily["weather_available"] = daily.index + weather_delay * DAY
        # Keep the calendar for rolling windows, but join only actual observations.
        observed = daily.loc[daily.index.isin(station.date)]
        parts.append(observed.reset_index(drop=True).assign(province=province))
    weather_features = pd.concat(parts).sort_values("weather_available")
    data = pd.merge_asof(data, weather_features, left_on="issue_date", right_on="weather_available",
                         by="province", direction="backward", tolerance=WEATHER_MAX_AGE)
    for code, name in FUELS.items():
        series = fuel.loc[fuel.series == code, ["date", "fuel_price", "quoted_at_utc"]].copy()
        timestamps = pd.to_datetime(series.quoted_at_utc, utc=True, format="mixed", errors="coerce")
        quoted = timestamps.dt.tz_convert(VN).dt.tz_localize(None).dt.normalize()
        # The quote timestamp is a lower bound, not verified ingestion history.
        series[f"{name}_available"] = pd.concat([quoted, series.date], axis=1).max(axis=1) + DAY
        series = (series.loc[quoted.notna()].sort_values([f"{name}_available", "date"])
                  .drop_duplicates(f"{name}_available", keep="last"))
        series = series.rename(columns={"fuel_price": name})
        data = pd.merge_asof(data, series[[f"{name}_available", name]], left_on="issue_date",
                             right_on=f"{name}_available", direction="backward", tolerance=FUEL_MAX_AGE)
    data["month_sin"] = np.sin(2 * np.pi * (data.target_date.dt.month - 1) / 12)
    data["month_cos"] = np.cos(2 * np.pi * (data.target_date.dt.month - 1) / 12)
    data["weekday_sin"] = np.sin(2 * np.pi * data.target_date.dt.dayofweek / 7)
    data["weekday_cos"] = np.cos(2 * np.pi * data.target_date.dt.dayofweek / 7)
    availability = ["weather_available", *(f"{name}_available" for name in FUELS.values())]
    if data[availability].gt(data.issue_date, axis=0).any().any():
        raise ValueError("A feature was joined after the issue date.")
    return data


def regressors():
    return {
        "ridge": Ridge(alpha=10),
        "random_forest": RandomForestRegressor(n_estimators=160, min_samples_leaf=12, random_state=42, n_jobs=2),
        "gradient_boosting": HistGradientBoostingRegressor(
            max_iter=150, max_leaf_nodes=15, min_samples_leaf=25, l2_regularization=5, random_state=42,
        ),
    }


def pipeline(model):
    numeric = make_pipeline(SimpleImputer(strategy="median", add_indicator=True), StandardScaler())
    inputs = ColumnTransformer([
        ("numeric", numeric, NUMERIC),
        ("province", OneHotEncoder(handle_unknown="ignore", sparse_output=False), ["province"]),
    ])
    return make_pipeline(inputs, model)


def make_splits(data, lead):
    dates = sorted(data.target_date.unique())
    if len(dates) < 100:
        raise ValueError("At least 100 distinct Gold target dates are required for chronological splits.")
    validation_start, test_start = dates[int(.70 * len(dates))], dates[int(.85 * len(dates))]
    validation_issue = validation_start - lead * DAY
    test_issue = test_start - lead * DAY
    train = data.loc[data.target_date + DAY <= validation_issue].copy()
    valid = data.loc[(data.target_date >= validation_start) & (data.target_date + DAY <= test_issue)].copy()
    test = data.loc[data.target_date >= test_start].copy()
    if min(map(len, (train, valid, test))) == 0:
        raise ValueError("Empty split after the time gap. Use more Gold dates or a smaller lead.")
    return {"train": train, "validation": valid, "test": test}


def evaluate(splits):
    predictions = []
    train = splits["train"]
    # Train and validation labels are available at the first test issue by construction.
    refit = pd.concat([train, splits["validation"]], ignore_index=True)
    fitted = {}
    for name, model in regressors().items():
        fitted[name] = pipeline(model)
        for split, fit_rows in (("validation", train), ("test", refit)):
            target = splits[split]
            estimator = fitted[name].fit(fit_rows[FEATURES], fit_rows.price)
            values = estimator.predict(target[FEATURES])
            if not np.isfinite(values).all():
                raise ValueError(f"Invalid estimates: {name}/{split}")
            predictions.append(target[["province", "issue_date", "target_date", "price"]].assign(
                split=split, model=name, prediction=values,
            ))
    predictions = pd.concat(predictions, ignore_index=True)
    scoring = pd.concat([predictions, predictions.assign(province="ALL")], ignore_index=True)
    error = scoring.prediction - scoring.price
    metrics = (scoring.assign(absolute=error.abs(), squared=error ** 2, error=error)
               .groupby(["split", "province", "model"], as_index=False)
               .agg(rows=("price", "size"), mae=("absolute", "mean"), mse=("squared", "mean"),
                    bias=("error", "mean")))
    metrics["rmse"] = np.sqrt(metrics.pop("mse"))
    selected = (metrics.loc[(metrics.split == "validation") & (metrics.province == "ALL")]
                .sort_values(["mae", "model"]).iloc[0].model)
    return fitted[selected], selected, predictions, metrics


def run_horizon(prices, weather, fuel, lead_days, weather_delay, issue, output, input_hashes):
    data = align_features(prices.rename(columns={"date": "target_date"}).assign(
        issue_date=lambda rows: rows.target_date - lead_days * DAY), weather, fuel, weather_delay)
    splits = make_splits(data, lead_days)
    coverage = pd.DataFrame([
        {"split": name, "rows": len(frame), "from_date": frame.target_date.min(),
         "to_date": frame.target_date.max(), **frame[FEATURES].notna().sum().to_dict()}
        for name, frame in splits.items()
    ])
    gaps = [name for name in NUMERIC if not splits["train"][name].notna().any()]
    if gaps:
        print("TRAIN_FEATURES_WITHOUT_VALUES:", ", ".join(gaps), flush=True)

    with threadpool_limits(limits=2):
        evaluation_model, selected, predictions, metrics = evaluate(splits)
        future = pd.DataFrame({"province": sorted(prices.province.unique()), "issue_date": issue,
                               "target_date": issue + lead_days * DAY})
        future = align_features(future, weather, fuel, weather_delay)
        # Operational refit happens only after evaluation. Keep the test-fitting model separate.
        eligible = data.loc[data.target_date + DAY <= issue]
        forecast_model = pipeline(regressors()[selected]).fit(eligible[FEATURES], eligible.price)
        future["prediction_vnd_kg"] = forecast_model.predict(future[FEATURES])
        future["model"] = selected

    output.mkdir(parents=True, exist_ok=False)
    for name, frame in (("scores", metrics), ("predictions_test_and_validation", predictions),
                        ("splits_and_coverage", coverage), ("forecast", future)):
        frame.to_csv(output / f"{name}.csv", index=False)
    joblib.dump(evaluation_model, output / "evaluation_model.joblib")
    joblib.dump(forecast_model, output / "forecast_model.joblib")
    (output / "run.json").write_text(json.dumps({
        "selected_by": "validation MAE across all provinces", "selected_model": selected,
        "lead_days": lead_days, "weather_delay_days": weather_delay, "features": FEATURES,
        "feature_groups": FEATURE_GROUPS, "fuel_series": FUELS,
        "weather_max_age_after_availability_days": WEATHER_MAX_AGE.days,
        "fuel_max_age_after_availability_days": FUEL_MAX_AGE.days,
        "unavailable_in_train": gaps, "last_gold_price": str(prices.date.max().date()),
        "issue_date": str(issue.date()), "sha256": input_hashes,
        "forecast_missing_weather_rows": int(future.temperature.isna().sum()),
        "forecast_missing_fuel_rows": int(future[list(FUELS.values())].isna().any(axis=1).sum()),
    }, indent=2), encoding="utf-8")
    print(metrics.loc[metrics.province == "ALL"].to_string(index=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, default=Path("output/ml/gold_inputs"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--lead-days", type=int, nargs="+", default=[1])
    parser.add_argument("--weather-delay", type=int, default=6)
    parser.add_argument("--issue-date", type=lambda value: pd.to_datetime(value, format="%Y-%m-%d"))
    args = parser.parse_args()
    if any(not 1 <= lead <= 30 for lead in args.lead_days) or len(set(args.lead_days)) != len(args.lead_days):
        parser.error("Use distinct lead-days from 1 to 30.")
    if args.weather_delay < 1 or args.output.exists():
        parser.error("Use weather-delay >=1 and a new output folder.")

    prices, weather, fuel = read_inputs(args.inputs)
    issue = args.issue_date if args.issue_date is not None else prices.date.max() + DAY
    if issue <= prices.date.max():
        parser.error("The forecast issue date must follow the last Gold price target.")
    input_hashes = {name: hashlib.sha256((args.inputs / name).read_bytes()).hexdigest()
                    for name in ("prices.csv", "weather.csv", "fuel.csv")}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=args.output.parent, prefix=".gold_forecast_") as staging:
        result = Path(staging) / "results"
        for lead in args.lead_days:
            output = result if len(args.lead_days) == 1 else result / f"lead_{lead}d"
            run_horizon(prices, weather, fuel, lead, args.weather_delay, issue, output, input_hashes)
        if args.output.exists():
            raise FileExistsError(f"Output directory already exists: {args.output}")
        result.rename(args.output)
    print("GOLD_FORECAST_PASSED:", args.output)


if __name__ == "__main__":
    main()
