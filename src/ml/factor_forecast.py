"""Factor-driven Robusta forecasts for Vietnamese provinces.

Model 1 (next quote): change in the domestic price at the next quote, driven by
the London Robusta close converted to VND/kg (futures x USD/VND), the latest
domestic change and the domestic-London basis. Linear model. Its 80% interval is split-conformal
on residuals divided by recent volatility, so the band widens in volatile markets.

Model 2 (1-4 week range): 5%/10%/50%/90%/95% quantiles of the price change
over the next 5 and 20 quotes (LightGBM quantile regression), compared with
two baselines: unconditional historical quantiles and the same quantiles
rescaled by current volatility. The method with the lower pinball loss on the
selection years is used for the published range.

Data: the Gold mart lakehouse.gold.mart_robusta_forecast_input_daily, as
exported to Parquet by dashboard/export_marts.py. It splices the domestic
quotes (Mendeley, then BBW) and attaches the London close and USD/VND known on
each quote date; see src/gold/marts/build_mart_robusta_forecast_input_daily.py.
The switch of source starts a new segment, so no change or label is computed
across it.

Timing assumption: the London close of day T is known before the domestic
quote of the next trading day (London closes ~00:30 Vietnam time). Verify this
against the quote timestamps before relying on the next-quote numbers.

Run:
    python -m src.ml.factor_forecast --output output/ml/factor_forecast
    (--input defaults to dashboard/data/mart_robusta_forecast_input_daily)
"""
import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import numpy as np
import pandas as pd
from lightgbm import LGBMRegressor
from sklearn.linear_model import LinearRegression

DEFAULT_INPUT = Path("dashboard/data/mart_robusta_forecast_input_daily")
MART_COLUMNS = {"market_date": "date", "province": "province", "coffee_price_vnd_kg": "coffee_price_vnd_kg",
                "coffee_source": "source", "london_trade_date": "london_trade_date",
                "london_price_usd_ton": "london_price_usd_ton",
                "usd_vnd_rate": "usd_vnd_rate"}
MAX_GAP_DAYS = 5  # a longer gap starts a new segment: no returns or labels across it
HORIZONS = (1, 5, 20)
RANGE_HORIZONS = (5, 20)
QUANTILES = (0.05, 0.1, 0.5, 0.9, 0.95)
TEST_YEARS = (2022, 2023, 2024, 2025, 2026)
SELECTION_YEARS = (2022, 2023)
CAL_DAYS = 365
VOL_FLOOR = 0.003  # daily log-return std; flat stretches would otherwise give zero-width bands
NEXT_FEATURES = ["lon_r1", "lon_r1_prev", "dom_r1", "basis_dev"]
RANGE_FEATURES = NEXT_FEATURES + ["lon_r5", "lon_r20", "dom_r5", "dom_r20",
                                  "dom_vol20", "dom_vol60", "lon_vol20", "month_sin", "month_cos"]
VN = timezone(timedelta(hours=7))


def read_input(path):
    """Read the exported forecast input mart (a Parquet file or folder)."""
    frame = pd.read_parquet(path)
    missing = set(MART_COLUMNS) - set(frame.columns)
    if missing:
        raise ValueError(f"Missing columns in {path}: {sorted(missing)}")
    frame = frame[list(MART_COLUMNS)].rename(columns=MART_COLUMNS).dropna()
    frame["date"] = pd.to_datetime(frame.date)
    values = ["coffee_price_vnd_kg", "london_price_usd_ton", "usd_vnd_rate"]
    frame = frame[(frame[values] > 0).all(axis=1)]
    if frame.empty or frame.duplicated(["date", "province"]).any():
        raise ValueError(f"Empty input or duplicate date/province rows in {path}")
    return frame.sort_values(["province", "date"], ignore_index=True)


def build_features(panel):
    """One row per province and quote date. Features use only data known after the
    London close of that date; y{h} is the log change to the h-th next quote."""
    parts = []
    for province, g in panel.groupby("province", sort=True):
        g = g.sort_values("date").reset_index(drop=True)
        source = g["source"] if "source" in g else pd.Series(0, index=g.index)
        segment = (g.date.diff().dt.days.gt(MAX_GAP_DAYS) | source.ne(source.shift())).cumsum()
        lp = np.log(g.coffee_price_vnd_kg)
        ll = np.log(g.london_price_usd_ton * g.usd_vnd_rate / 1000)  # London in VND/kg
        x = pd.DataFrame({"date": g.date, "province": province, "price": g.coffee_price_vnd_kg,
                          "london_vnd_kg": np.exp(ll), "segment": segment})
        by = lambda s: s.groupby(segment)  # noqa: E731 - per-segment shifts only
        x["lon_r1"] = by(ll).diff()
        x["lon_r1_prev"] = by(x.lon_r1).shift(1)
        x["dom_r1"] = by(lp).diff()
        for n in (5, 20):
            x[f"lon_r{n}"] = by(ll).diff(n)
            x[f"dom_r{n}"] = by(lp).diff(n)
        x["dom_vol20"] = by(x.dom_r1).transform(lambda s: s.rolling(20, min_periods=10).std())
        x["dom_vol60"] = by(x.dom_r1).transform(lambda s: s.rolling(60, min_periods=20).std())
        x["lon_vol20"] = by(x.lon_r1).transform(lambda s: s.rolling(20, min_periods=10).std())
        basis = lp - ll
        x["basis_dev"] = basis - by(basis).transform(lambda s: s.rolling(60, min_periods=20).mean())
        x["month_sin"] = np.sin(2 * np.pi * g.date.dt.month / 12)
        x["month_cos"] = np.cos(2 * np.pi * g.date.dt.month / 12)
        for h in HORIZONS:
            x[f"y{h}"] = by(lp).shift(-h) - lp
            x[f"target_date_{h}"] = by(g.date).shift(-h)
        parts.append(x)
    return pd.concat(parts, ignore_index=True)


def pinball(y, q_pred):
    """Mean pinball loss over QUANTILES; q_pred has one column per quantile."""
    diff = y[:, None] - q_pred
    levels = np.array(QUANTILES)
    return float(np.mean(np.maximum(levels * diff, (levels - 1) * diff)))


def vol(rows, h=1):
    """Recent volatility scaled to an h-quote horizon."""
    return np.maximum(rows.dom_vol60.to_numpy(), VOL_FLOOR) * np.sqrt(h)


def split_fit_cal(train):
    cut = train.date.max() - pd.Timedelta(days=CAL_DAYS)
    return train[train.date <= cut], train[train.date > cut]


def fit_next(train):
    """Linear pass-through model plus 10%/90% conformal quantiles of volatility-scaled residuals."""
    fit_rows, cal = split_fit_cal(train)
    model = LinearRegression().fit(fit_rows[NEXT_FEATURES], fit_rows.y1)
    residual = (cal.y1 - model.predict(cal[NEXT_FEATURES])) / vol(cal)
    return model, np.quantile(residual, [0.1, 0.9])


def fit_range(train, h):
    """LightGBM quantile models and the two quantile baselines for horizon h."""
    models = {q: LGBMRegressor(objective="quantile", alpha=q, n_estimators=200, learning_rate=0.03,
                               num_leaves=15, min_child_samples=40, subsample=0.8, subsample_freq=1,
                               colsample_bytree=0.8, random_state=42, verbosity=-1)
              .fit(train[RANGE_FEATURES], train[f"y{h}"]) for q in QUANTILES}
    baseline = np.quantile(train[f"y{h}"], QUANTILES)
    scaled = np.quantile(train[f"y{h}"] / vol(train, h), QUANTILES)
    return models, baseline, scaled


RANGE_MODELS = ("historical_quantiles", "vol_scaled_quantiles", "lightgbm_quantile")


def range_predictions(name, fitted, rows, h):
    models, baseline, scaled = fitted
    if name == "lightgbm_quantile":
        return predict_range(models, rows)
    if name == "vol_scaled_quantiles":
        return vol(rows, h)[:, None] * scaled
    return np.tile(baseline, (len(rows), 1))


def predict_range(models, rows):
    # Sorting per row removes quantile crossing.
    return np.sort(np.column_stack([models[q].predict(rows[RANGE_FEATURES]) for q in QUANTILES]), axis=1)


def drop_probability(q_pred, threshold=np.log(0.95)):
    """P(change <= -5%) read off the predicted quantiles, clipped to [5%, 95%]."""
    return np.array([np.interp(threshold, row, QUANTILES) for row in q_pred])


def labelled(data, h, before):
    rows = data.dropna(subset=[f"y{h}", *RANGE_FEATURES])
    return rows[rows[f"target_date_{h}"] < before]


def backtest(data):
    """Refit at the start of each test year on labels known before that date."""
    metrics, predictions = [], []
    for year in TEST_YEARS:
        start, end = pd.Timestamp(f"{year}-01-01"), pd.Timestamp(f"{year + 1}-01-01")
        test_all = data[(data.date >= start) & (data.date < end)]

        train = labelled(data, 1, start)
        test = test_all.dropna(subset=["y1", *RANGE_FEATURES])
        if len(test) and len(train):
            model, (lo, hi) = fit_next(train)
            pred = model.predict(test[NEXT_FEATURES])
            lo80, hi80 = pred + lo * vol(test), pred + hi * vol(test)
            for name, change, band in (("naive", np.zeros(len(test)), None),
                                       ("london_passthrough", pred, (lo80, hi80))):
                err = test.price * (np.exp(change) - np.exp(test.y1))
                row = dict(model=name, horizon=1, year=year, rows=len(test), mae_vnd_kg=err.abs().mean(),
                           direction_hit=np.mean(np.sign(change) == np.sign(test.y1)) if name != "naive" else np.nan)
                if band is not None:
                    row["coverage_80"] = np.mean((test.y1 >= band[0]) & (test.y1 <= band[1]))
                    row["width_80_vnd_kg"] = (test.price * (np.exp(band[1]) - np.exp(band[0]))).mean()
                metrics.append(row)
            predictions.append(test[["date", "province", "price", "y1"]].assign(
                horizon=1, year=year, naive=0.0, london_passthrough=pred, lo80=lo80, hi80=hi80))

        for h in RANGE_HORIZONS:
            train = labelled(data, h, start)
            test = test_all.dropna(subset=[f"y{h}", *RANGE_FEATURES])
            if not len(test) or not len(train):
                continue
            fitted = fit_range(train, h)
            y = test[f"y{h}"].to_numpy()
            for name in RANGE_MODELS:
                q_pred = range_predictions(name, fitted, test, h)
                lo, mid, hi = q_pred[:, 1], q_pred[:, 2], q_pred[:, 3]
                metrics.append(dict(
                    model=name, horizon=h, year=year, rows=len(test),
                    mae_vnd_kg=(test.price * (np.exp(mid) - np.exp(y))).abs().mean(),
                    pinball=pinball(y, q_pred), coverage_80=np.mean((y >= lo) & (y <= hi)),
                    width_80_vnd_kg=(test.price * (np.exp(hi) - np.exp(lo))).mean()))
    return pd.DataFrame(metrics), pd.concat(predictions, ignore_index=True)


def choose_range_models(metrics):
    picks = {}
    selection = metrics[metrics.year.isin(SELECTION_YEARS) & metrics.pinball.notna()]
    for h in RANGE_HORIZONS:
        scores = selection[selection.horizon == h].groupby("model").apply(
            lambda g: np.average(g.pinball, weights=g.rows), include_groups=False)
        picks[h] = scores.idxmin()
    return picks


def latest_forecasts(data, picks):
    """Fit on every label known now and forecast from each province's last quote."""
    latest = data.groupby("province").tail(1)
    out = latest[["province", "date", "price", "london_vnd_kg", "lon_r1"]].rename(
        columns={"date": "last_quote_date", "price": "last_price_vnd_kg"}).reset_index(drop=True)
    now = data.date.max() + pd.Timedelta(days=1)
    ready = latest.dropna(subset=NEXT_FEATURES)
    model, (lo, hi) = fit_next(labelled(data, 1, now))
    change = pd.Series(model.predict(ready[NEXT_FEATURES]), index=ready.province)
    scale = pd.Series(vol(ready), index=ready.province)
    out["next_vnd_kg"] = out.last_price_vnd_kg * np.exp(out.province.map(change))
    out["next_lo80_vnd_kg"] = out.last_price_vnd_kg * np.exp(out.province.map(change + lo * scale))
    out["next_hi80_vnd_kg"] = out.last_price_vnd_kg * np.exp(out.province.map(change + hi * scale))
    ready = latest.dropna(subset=RANGE_FEATURES)
    for h in RANGE_HORIZONS:
        q_pred = range_predictions(picks[h], fit_range(labelled(data, h, now), h), ready, h)
        for i, q in enumerate(QUANTILES):
            values = pd.Series(q_pred[:, i], index=ready.province)
            out[f"h{h}_q{int(q * 100):02d}_vnd_kg"] = out.last_price_vnd_kg * np.exp(out.province.map(values))
        out[f"h{h}_p_drop5"] = out.province.map(pd.Series(drop_probability(q_pred), index=ready.province))
        out[f"h{h}_model"] = picks[h]
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT, help="Parquet export of the input mart")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    panel = read_input(args.input)
    data = build_features(panel)
    metrics, predictions = backtest(data)
    picks = choose_range_models(metrics)
    latest = latest_forecasts(data, picks).merge(  # the London close the forecast actually saw
        panel[["province", "date", "london_trade_date"]].rename(columns={"date": "last_quote_date"}),
        on=["province", "last_quote_date"], how="left")

    now = datetime.now(VN)
    run_id = f"{now:%Y%m%dT%H%M%S}-{uuid4().hex[:8]}"
    out = args.output / run_id
    out.mkdir(parents=True)
    metrics.to_csv(out / "backtest_metrics.csv", index=False)
    predictions.to_csv(out / "backtest_predictions.csv", index=False)
    latest.to_csv(out / "latest_forecast.csv", index=False)
    data.groupby("province").tail(250)[["date", "province", "price", "london_vnd_kg"]].to_csv(
        out / "history.csv", index=False)
    (out / "run.json").write_text(json.dumps(dict(
        run_id=run_id, run_at_vn=now.isoformat(timespec="seconds"), input=str(args.input),
        source_ranges={src: [str(g.date.min().date()), str(g.date.max().date())] for src, g in panel.groupby("source")},
        data_from=str(panel.date.min().date()), data_to=str(panel.date.max().date()),
        rows=len(panel), provinces=panel.groupby("province").size().to_dict(),
        test_years=TEST_YEARS, selection_years=SELECTION_YEARS, range_models=picks,
        next_features=NEXT_FEATURES, range_features=RANGE_FEATURES, quantiles=QUANTILES,
        max_gap_days=MAX_GAP_DAYS, calibration_days=CAL_DAYS, vol_floor=VOL_FLOOR,
        timing="London close of day T assumed known before the next domestic quote",
    ), ensure_ascii=False, indent=2), encoding="utf-8")
    pointer = args.output / f".{run_id}.tmp"
    pointer.write_text(run_id + "\n", encoding="utf-8")
    pointer.replace(args.output / "latest.txt")
    print(f"RUN {run_id}")
    summary = metrics.groupby(["horizon", "model"]).apply(lambda g: pd.Series({
        "mae_vnd_kg": np.average(g.mae_vnd_kg, weights=g.rows),
        "coverage_80": np.average(g.coverage_80, weights=g.rows) if g.coverage_80.notna().all() else np.nan,
    }), include_groups=False)
    print(summary.round(3).to_string())
    print("range models:", picks)


if __name__ == "__main__":
    main()
