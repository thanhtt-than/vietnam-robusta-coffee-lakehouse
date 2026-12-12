"""Does weather or fuel improve the price forecast? Same models, with and without each group.

Feature sets (all on top of the same rows, so MAE is comparable):
  domestic       own lags only (dom_r1 .. dom_vol20)
  base           domestic + London + basis (the set compare_models uses)
  base+weather   + rain and temperature anomalies of the province
  base+fuel      + 30-day change of diesel and RON92 retail prices

Every exogenous value is taken as of the day before the quote (known at quote time).
Weather anomalies subtract the 2000-2019 monthly mean, so no test-year data leaks in.

Weather runs the yearly walk-forward of compare_models (2023-2026). BBW fuel starts on
24/04/2025 with a gap from 26/06 to 11/12/2025, so alone it only allows a monthly
walk-forward inside 2026; with --fuel-csv (Petrolimex history since 2019) fuel runs
the same yearly walk-forward as weather.

  spark-submit src/ml/gold_forecast/export_inputs.py --output output/ml/feature_inputs_<date>   (in tlcn-spark)
  python -m src.ml.feature_ablation --inputs output/ml/feature_inputs_<date> [--fuel-csv output/fuel/petrolimex_fuel_prices.csv]
"""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBRegressor

from src.ml.compare_models import FEATURES, HORIZONS, INPUT, build_features, dm_pvalue, read_panel

DOMESTIC = ["dom_r1", "dom_r1_prev", "dom_r5", "dom_r20", "dom_vol20"]
WEATHER = ["rain30_anom", "rain90_anom", "temp7_anom"]
FUEL = ["diesel_r30", "ron92_r30"]
SETS = {"domestic": DOMESTIC, "base": FEATURES, "base+weather": FEATURES + WEATHER, "base+fuel": FEATURES + FUEL}
CLIMATE_YEARS = (2000, 2019)
MAX_WEATHER_AGE = 10   # days; older weather is treated as missing
MAX_FUEL_AGE = 35      # days between retail price adjustments seen in the data


def weather_features(weather):
    """Daily rain/temperature anomalies per province, shifted one day so the quote day is not used."""
    parts = []
    for province, g in weather.groupby("province"):
        g = g.set_index("date").sort_index().asfreq("D")
        x = pd.DataFrame({"rain30": g.rain.rolling(30, min_periods=25).sum(),
                          "rain90": g.rain.rolling(90, min_periods=75).sum(),
                          "temp7": g.temperature.rolling(7, min_periods=5).mean()})
        month = x.index.month
        clim = x[(x.index.year >= CLIMATE_YEARS[0]) & (x.index.year <= CLIMATE_YEARS[1])]
        clim = clim.groupby(clim.index.month).mean()
        for c in ("rain30", "rain90", "temp7"):
            x[f"{c}_anom"] = x[c] - clim[c].reindex(month).to_numpy()
        x = x[WEATHER].shift(1).dropna()
        parts.append(x.reset_index().assign(province=province))
    return pd.concat(parts, ignore_index=True)


def fuel_features(fuel):
    """30-day log change of each retail price, as of the day before; missing when the last price is stale."""
    names = {"FUEL/DO_0_05S_II_V1": "diesel", "FUEL/XANG_E5_RON_92_II_V1": "ron92"}
    p = fuel[fuel.series.isin(names)].pivot(index="date", columns="series", values="fuel_price").rename(columns=names)
    days = pd.date_range(p.index.min(), p.index.max() + pd.Timedelta(days=MAX_FUEL_AGE), freq="D")
    out = pd.DataFrame(index=days)
    for c in names.values():
        s = p[c].dropna()
        level = s.reindex(days, method="ffill")
        age = pd.Series(days, index=days) - pd.Series(s.index, index=s.index).reindex(days, method="ffill")
        level[age.dt.days > MAX_FUEL_AGE] = np.nan
        out[f"{c}_r30"] = np.log(level).diff(30)
    return out.shift(1).dropna().rename_axis("date").reset_index()


def petrolimex(path):
    """Petrolimex Vùng 1 prices in the export_inputs fuel layout (date, series, fuel_price)."""
    p = pd.read_csv(path, parse_dates=["effective_date"])
    p = p[p.product_code.isin(["DO_0_05S", "XANG_E5_RON92"])]
    series = p.product_code.map({"DO_0_05S": "FUEL/DO_0_05S_II_V1", "XANG_E5_RON92": "FUEL/XANG_E5_RON_92_II_V1"})
    # Two releases on one day: keep the later one.
    return (pd.DataFrame({"date": p.effective_date, "series": series, "fuel_price": p.region1_vnd, "at": p.effective_at})
            .sort_values("at").drop_duplicates(["date", "series"], keep="last").drop(columns="at"))


def attach(data, weather, fuel):
    w = pd.merge_asof(data.sort_values("date"), weather.sort_values("date"), on="date", by="province",
                      tolerance=pd.Timedelta(days=MAX_WEATHER_AGE))
    return pd.merge_asof(w, fuel.sort_values("date"), on="date").sort_values(["province", "date"])


def fit(model, train, cols, h):
    if model == "ridge_ecm":
        m = make_pipeline(StandardScaler(), Ridge(alpha=10))
    else:
        m = XGBRegressor(n_estimators=300, learning_rate=0.03, max_depth=3, min_child_weight=20,
                         subsample=0.8, colsample_bytree=0.8, reg_lambda=5, random_state=42, n_jobs=4)
    return m.fit(train[cols], train[f"y{h}"])


def run(data, folds, sets, experiment):
    """folds: list of (label, train_mask_fn(h), test_mask). All sets share the rows where every set is defined."""
    need = sorted({c for s in sets for c in SETS[s]})
    rows = []
    for h in HORIZONS:
        ready = data.dropna(subset=[f"y{h}", *need])
        for label, train_end, test_lo, test_hi in folds:
            train = ready[ready[f"target_date{h}"] < train_end]
            test = ready[(ready.date >= test_lo) & (ready.date < test_hi)]
            if len(train) < 50 or test.empty:
                continue
            for model in ("ridge_ecm", "xgboost"):
                for s in sets:
                    pred = fit(model, train, SETS[s], h).predict(test[SETS[s]])
                    rows.append(test[["date", "province", "price", f"y{h}"]].rename(columns={f"y{h}": "y"})
                                .assign(experiment=experiment, horizon=h, fold=label, model=model,
                                        feature_set=s, pred=pred, n_train=len(train)))
    out = pd.concat(rows, ignore_index=True)
    out["err"] = out.price * np.exp(out.pred) - out.price * np.exp(out.y)
    return out


def summarize(pred):
    """MAE per experiment/horizon/model/set and Diebold-Mariano against 'base' on the same rows."""
    rows = []
    for (exp, h, model), g in pred.groupby(["experiment", "horizon", "model"]):
        base = g[g.feature_set == "base"].sort_values(["date", "province"]).err.to_numpy()
        for s, gs in g.groupby("feature_set"):
            e = gs.sort_values(["date", "province"]).err.to_numpy()
            mae, base_mae = np.abs(e).mean(), np.abs(base).mean()
            rows.append({"experiment": exp, "horizon": h, "model": model, "feature_set": s, "rows": len(e),
                         "train_rows_last_fold": int(gs.n_train.max()),
                         "test_from": gs.date.min().date(), "test_to": gs.date.max().date(),
                         "mae": mae, "vs_base_pct": 100 * (1 - mae / base_mae),
                         "dm_p_vs_base": np.nan if s == "base" else dm_pvalue(e, base, h)})
    return pd.DataFrame(rows)


def correlations(data):
    """Plain correlation of each candidate feature with the next 1 and 7 quote returns (2020-2025 only)."""
    past = data[data.date < "2026-01-01"]
    rows = []
    for group, cols in [("Giá nội địa", DOMESTIC), ("London", ["lon_r1", "lon_r1_prev", "lon_r5", "lon_r20", "basis_dev"]),
                        ("Thời tiết", WEATHER), ("Xăng dầu", FUEL)]:
        for c in cols:
            for h in HORIZONS:
                d = past[[c, f"y{h}"]].dropna()
                rows.append({"group": group, "feature": c, "horizon": h, "rows": len(d),
                             "corr": d[c].corr(d[f"y{h}"]) if len(d) > 30 else np.nan})
    return pd.DataFrame(rows)


def coverage(panel, weather, fuel, data):
    q = panel.date
    rows = [{"source": "Giá nội địa + London", "from": q.min().date(), "to": q.max().date(), "rows": len(panel),
             "match_pct": 100.0}]
    for name, frame, col in [("Thời tiết", weather, "temperature"), ("Xăng dầu", fuel, "fuel_price")]:
        rows.append({"source": name, "from": frame.date.min().date(), "to": frame.date.max().date(),
                     "rows": len(frame), "match_pct": np.nan})
    rows[1]["match_pct"] = 100 * data[WEATHER].notna().all(axis=1).mean()
    rows[2]["match_pct"] = 100 * data[FUEL].notna().all(axis=1).mean()
    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--inputs", type=Path, required=True, help="export_inputs.py output folder")
    ap.add_argument("--input", type=Path, default=INPUT)
    ap.add_argument("--output", type=Path, default=Path("output/ml/feature_ablation"))
    ap.add_argument("--fuel-csv", type=Path, help="Petrolimex history (src/bronze/crawl_petrolimex_fuel.py); "
                    "replaces the short BBW fuel series and allows the yearly test")
    a = ap.parse_args()
    panel = read_panel(a.input)
    weather = pd.read_csv(a.inputs / "weather.csv", parse_dates=["date"])
    fuel = petrolimex(a.fuel_csv) if a.fuel_csv else pd.read_csv(a.inputs / "fuel.csv", parse_dates=["date"])
    data = attach(build_features(panel), weather_features(weather), fuel_features(fuel))

    years = [(str(y), pd.Timestamp(f"{y}-01-01"), pd.Timestamp(f"{y}-01-01"), pd.Timestamp(f"{y + 1}-01-01"))
             for y in (2023, 2024, 2025, 2026)]
    months = [(m.strftime("%Y-%m"), m, m, m + pd.offsets.MonthBegin()) for m in pd.date_range("2026-03-01", "2026-12-01", freq="MS")]
    fuel_run = run(data, years, ["base", "base+fuel"], "fuel_yearly") if a.fuel_csv else \
        run(data, months, ["base", "base+fuel"], "fuel_monthly_2026")
    pred = pd.concat([run(data, years, ["domestic", "base", "base+weather"], "weather_yearly"), fuel_run],
                     ignore_index=True)

    a.output.mkdir(parents=True, exist_ok=True)
    summarize(pred).to_csv(a.output / "results.csv", index=False)
    pred.groupby(["experiment", "horizon", "model", "feature_set", "fold"]).err.apply(lambda e: e.abs().mean()) \
        .rename("mae").reset_index().to_csv(a.output / "results_by_fold.csv", index=False)
    correlations(data).to_csv(a.output / "correlations.csv", index=False)
    coverage(panel, weather, fuel, data).to_csv(a.output / "coverage.csv", index=False)
    (a.output / "run.json").write_text(json.dumps({"inputs": str(a.inputs), "data_to": str(panel.date.max().date()),
                                                   "sets": SETS, "climate_years": CLIMATE_YEARS}, indent=2),
                                       encoding="utf-8")
    print(summarize(pred).round(3).to_string())


if __name__ == "__main__":
    main()
