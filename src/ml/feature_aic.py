"""Does each candidate series help explain the domestic price change? AIC/BIC of nested OLS models.

For each horizon h (next quote, 7 quotes ahead) the target is the domestic log change y{h}.
  base       y{h} ~ own domestic changes dom_r1 at lags 0..p-1, p picked by AIC (1..MAX_LAG)
  candidate  base + one series (London, FX, basis, rain, temperature, fuel)
Both models are fitted on the same rows, so dAIC = AIC(candidate) - AIC(base) is comparable;
negative means the series explains more than the parameters it costs. Daily-change series get
lags 0..L-1 with L picked by AIC (and separately by BIC); smoothed series (anomalies, 30-day
changes) enter as they are. Rows are 2020-2025; 2026 stays out, as in the walk-forward test.
OLS likelihood assumes independent errors. 7-quote targets of neighbouring rows share 6 quotes,
which would overstate the evidence, so h=7 keeps every 7th quote per province (no overlap).

  python -m src.ml.feature_aic --inputs output/ml/feature_inputs_<date> --fuel-csv output/fuel/petrolimex_fuel_prices.csv
"""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
import statsmodels.api as sm

from src.ml.compare_models import HORIZONS, INPUT, build_features, read_panel
from src.ml.feature_ablation import attach, fuel_features, petrolimex, weather_features

MAX_LAG = 5
PERIOD = ("2020-01-01", "2026-01-01")
# name -> (columns, lagged); lagged series get dom-style lags 0..L-1
CANDIDATES = {
    "London (quy VND)": (["lon_r1"], True),
    "Tỷ giá USD/VND": (["fx_r1"], True),
    "Lệch chênh nội địa – London": (["basis_dev"], False),
    "Mưa": (["rain30_anom", "rain90_anom"], False),
    "Nhiệt độ": (["temp7_anom"], False),
    "Xăng dầu": (["diesel_r30", "ron92_r30"], False),
}


def lags(col, n):
    return [col] + [f"{col}_l{k}" for k in range(1, n)]


def add_lags(data, cols):
    """Lags within one province and price segment, so no lag crosses a gap or source switch."""
    g = data.groupby(["province", "segment"])
    for c in cols:
        for k in range(1, MAX_LAG):
            data[f"{c}_l{k}"] = g[c].shift(k)
    return data


def ic(sample, target, cols):
    fit = sm.OLS(sample[target], sm.add_constant(sample[cols], has_constant="add")).fit()
    return fit.aic, fit.bic


def base_order(data, target):
    """Own-lag order p (1..MAX_LAG) with the lowest AIC, all orders on the same rows."""
    sample = data[[target] + lags("dom_r1", MAX_LAG)].dropna()
    return min(range(1, MAX_LAG + 1), key=lambda p: ic(sample, target, lags("dom_r1", p))[0])


def compare(data, target, base, cols, lagged):
    """One row per lag count L: dAIC and dBIC of base + candidate against base, on the same rows."""
    options = [(L, sum((lags(c, L) for c in cols), [])) for L in range(1, MAX_LAG + 1)] if lagged else [(1, cols)]
    widest = options[-1][1]
    sample = data[[target] + base + widest].dropna()
    aic0, bic0 = ic(sample, target, base)
    rows = []
    for L, added in options:
        aic1, bic1 = ic(sample, target, base + added)
        rows.append({"lags": L, "params_added": len(added), "rows": len(sample),
                     "d_aic": aic1 - aic0, "d_bic": bic1 - bic0})
    return pd.DataFrame(rows)


def verdict(d_aic, d_bic):
    if d_bic < -10:
        return "Rất mạnh"
    if d_bic < -2:
        return "Có"
    return "Chỉ theo AIC" if d_aic < -2 else "Không"


def run(data):
    grid, summary = [], []
    for h in HORIZONS:
        target = f"y{h}"
        data_h = data[data.groupby(["province", "segment"]).cumcount() % h == 0]  # non-overlapping targets
        p = base_order(data_h, target)
        base = lags("dom_r1", p)
        for name, (cols, lagged) in CANDIDATES.items():
            g = compare(data_h, target, base, cols, lagged).assign(series=name, horizon=h, base_lags=p)
            grid.append(g)
            a, b = g.loc[g.d_aic.idxmin()], g.loc[g.d_bic.idxmin()]
            summary.append({"series": name, "horizon": h, "base_lags": p, "rows": int(a.rows),
                            "lags_aic": int(a.lags), "d_aic": a.d_aic, "lags_bic": int(b.lags), "d_bic": b.d_bic,
                            "verdict": verdict(a.d_aic, b.d_bic)})
    return pd.DataFrame(summary), pd.concat(grid, ignore_index=True)


def load(input_path, inputs, fuel_csv):
    panel = read_panel(input_path)
    fx = pd.read_parquet(input_path, columns=["market_date", "province", "usd_vnd_rate"]) \
        .rename(columns={"market_date": "date"}).assign(date=lambda d: pd.to_datetime(d.date))
    weather = pd.read_csv(inputs / "weather.csv", parse_dates=["date"])
    fuel = petrolimex(fuel_csv) if fuel_csv else pd.read_csv(inputs / "fuel.csv", parse_dates=["date"])
    data = attach(build_features(panel), weather_features(weather), fuel_features(fuel))
    data = data.merge(fx, on=["date", "province"], how="left").sort_values(["province", "date"])
    data["fx_r1"] = data.groupby(["province", "segment"]).usd_vnd_rate.transform(lambda s: np.log(s).diff())
    data = add_lags(data, ["dom_r1", "lon_r1", "fx_r1"])
    return data[(data.date >= PERIOD[0]) & (data.date < PERIOD[1])]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--inputs", type=Path, required=True, help="export_inputs.py output folder")
    ap.add_argument("--input", type=Path, default=INPUT)
    ap.add_argument("--fuel-csv", type=Path)
    ap.add_argument("--output", type=Path, default=Path("output/ml/feature_aic"))
    a = ap.parse_args()
    summary, grid = run(load(a.input, a.inputs, a.fuel_csv))
    a.output.mkdir(parents=True, exist_ok=True)
    summary.to_csv(a.output / "summary.csv", index=False)
    grid.to_csv(a.output / "lag_grid.csv", index=False)
    (a.output / "run.json").write_text(json.dumps({"inputs": str(a.inputs), "fuel_csv": str(a.fuel_csv),
                                                   "period": PERIOD, "max_lag": MAX_LAG}, indent=2), encoding="utf-8")
    print(summary.round(1).to_string(index=False))


if __name__ == "__main__":
    main()
