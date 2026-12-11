"""Walk-forward comparison of Robusta price models (next 1 and 7 quotes).

Every model predicts the log return from the last quote, never the price level:
level models trained on 2020-2024 cannot reach 2025 prices (the cause of the
~9,500 VND/kg error of src/ml/gold_forecast/train.py).

Models (from the coffee-price literature):
  naive      random walk, the benchmark every paper must beat
  arima      ARIMA(p,1,q) on log price, order by AIC on the training years
  ridge_ecm  ARDL / error-correction regression: lagged domestic and London
             (VND/kg) returns plus the deviation of the domestic-London basis
  xgboost    gradient boosting on the same features
  lstm       LSTM on the last 20 quotes of [domestic return, London return, basis dev]

Protocol: refit at the start of each test year on labels whose target date is
before that day. 2023-2025 choose the model, 2026 is the holdout. The lowest-MAE
model is used only if it beats naive with Diebold-Mariano p < 0.05; else naive.

The DAG runs this daily (task factor_forecast.run_compare_models). By hand, from the repository root:
  1. spark-submit src/gold/marts/build_mart_robusta_forecast_input_daily.py --write   (in tlcn-spark)
  2. spark-submit dashboard/export_marts.py mart_robusta_forecast_input_daily        (in tlcn-spark)
  3. python -m src.ml.compare_models --output output/ml/model_comparison
"""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
import torch
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from statsmodels.tsa.statespace.sarimax import SARIMAX
from xgboost import XGBRegressor

INPUT = Path("dashboard/data/mart_robusta_forecast_input_daily")  # rebuilt daily by the DAG
HORIZONS = (1, 7)
SELECTION_YEARS = (2023, 2024, 2025)
HOLDOUT_YEARS = (2026,)
MAX_GAP_DAYS = 5
DM_ALPHA = 0.05  # a model replaces naive only if Diebold-Mariano says it is better
WINDOW = 20
FEATURES = ["dom_r1", "dom_r1_prev", "dom_r5", "dom_r20", "lon_r1", "lon_r1_prev",
            "lon_r5", "lon_r20", "basis_dev", "dom_vol20"]
SEQ_FEATURES = ["dom_r1", "lon_r1", "basis_dev"]


def read_panel(path=INPUT):
    """One quote per province and day with London converted to VND/kg (USD/t x VND/USD / 1000)."""
    d = pd.read_parquet(path)
    d = d.dropna(subset=["coffee_price_vnd_kg", "london_price_usd_ton", "usd_vnd_rate"])
    d = d[(d.coffee_price_vnd_kg > 0) & (d.london_price_usd_ton > 0) & (d.usd_vnd_rate > 0)]
    if d.empty or d.duplicated(["market_date", "province"]).any():
        raise ValueError(f"Empty input or duplicate province/date rows in {path}")
    return pd.DataFrame({"date": pd.to_datetime(d.market_date), "province": d.province,
                         "price": d.coffee_price_vnd_kg, "source": d.coffee_source,
                         "london": d.london_price_usd_ton * d.usd_vnd_rate / 1000})


def build_features(panel):
    parts = []
    for province, g in panel.groupby("province"):
        g = g.sort_values("date").reset_index(drop=True)
        source = g["source"] if "source" in g else pd.Series(0, index=g.index)
        seg = (g.date.diff().dt.days.gt(MAX_GAP_DAYS) | source.ne(source.shift())).cumsum()
        by = lambda s: s.groupby(seg)  # noqa: E731 - no returns or labels across a gap or source switch
        lp, ll = np.log(g.price), np.log(g.london)
        x = g.drop(columns="source", errors="ignore").assign(segment=seg, logp=lp)
        x["dom_r1"] = by(lp).diff()
        x["dom_r1_prev"] = by(x.dom_r1).shift(1)
        x["lon_r1"] = by(ll).diff()
        x["lon_r1_prev"] = by(x.lon_r1).shift(1)
        for n in (5, 20):
            x[f"dom_r{n}"] = by(lp).diff(n)
            x[f"lon_r{n}"] = by(ll).diff(n)
        x["dom_vol20"] = by(x.dom_r1).transform(lambda s: s.rolling(20, min_periods=10).std())
        basis = lp - ll
        x["basis_dev"] = basis - by(basis).transform(lambda s: s.rolling(60, min_periods=20).mean())
        for h in HORIZONS:
            x[f"y{h}"] = by(lp).shift(-h) - lp
            x[f"target_date{h}"] = by(x.date).shift(-h)
        parts.append(x)
    return pd.concat(parts, ignore_index=True)


# ---------- models: fit(train, h) -> predict(test_rows, data) -> log-return array ----------

def fit_naive(train, h, data):
    return lambda rows: np.zeros(len(rows))


def fit_ridge(train, h, data):
    model = make_pipeline(StandardScaler(), Ridge(alpha=10)).fit(train[FEATURES], train[f"y{h}"])
    return lambda rows: model.predict(rows[FEATURES])


def fit_xgb(train, h, data):
    model = XGBRegressor(n_estimators=300, learning_rate=0.03, max_depth=3, min_child_weight=20,
                         subsample=0.8, colsample_bytree=0.8, reg_lambda=5, random_state=42, n_jobs=4)
    model.fit(train[FEATURES], train[f"y{h}"])
    return lambda rows: model.predict(rows[FEATURES])


def fit_arima(train, h, data):
    """Order and parameters from the training span; forecasts are filtered states
    propagated h steps, so each forecast uses only quotes up to its origin."""
    start = train.date.max()
    preds = {}
    for province, g in data.groupby("province"):
        y = g.logp.to_numpy()
        fit_y = y[(g.date <= start).to_numpy()]
        best = min(((p, q) for p in range(3) for q in range(3)),
                   key=lambda o: SARIMAX(fit_y, order=(o[0], 1, o[1])).fit(disp=False).aic)
        params = SARIMAX(fit_y, order=(best[0], 1, best[1])).fit(disp=False).params
        res = SARIMAX(y, order=(best[0], 1, best[1])).filter(params)
        z, t = res.model.ssm["design"], res.model.ssm["transition"]
        state = res.filter_results.filtered_state  # k x n
        level_h = z @ np.linalg.matrix_power(t, h) @ state
        preds.update(zip(g.index, level_h.ravel() - y))
    return lambda rows: rows.index.map(preds).to_numpy(dtype=float)


def sequences(data, rows):
    """Windows of the last WINDOW quotes (same province and segment) ending at each row."""
    out, keep = [], []
    for i in rows.index:
        lo = i - WINDOW + 1
        if lo < 0:
            keep.append(False); continue
        w = data.loc[lo:i]
        ok = (w.province.nunique() == 1 and w.segment.nunique() == 1
              and not w[SEQ_FEATURES].isna().any().any())
        keep.append(ok)
        if ok:
            out.append(w[SEQ_FEATURES].to_numpy(dtype=np.float32))
    return np.array(out), np.array(keep)


class LSTMNet(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.lstm = torch.nn.LSTM(len(SEQ_FEATURES), 32, batch_first=True)
        self.head = torch.nn.Linear(32, 1)

    def forward(self, x):
        return self.head(self.lstm(x)[0][:, -1]).squeeze(-1)


def fit_lstm(train, h, data):
    torch.manual_seed(42)
    x, keep = sequences(data, train)
    y = train[f"y{h}"].to_numpy(dtype=np.float32)[keep]
    mu, sd = x.reshape(-1, x.shape[-1]).mean(0), x.reshape(-1, x.shape[-1]).std(0) + 1e-8
    ysd = y.std() + 1e-8
    xt, yt = torch.tensor((x - mu) / sd), torch.tensor(y / ysd)
    net = LSTMNet()
    opt = torch.optim.Adam(net.parameters(), lr=1e-3, weight_decay=1e-4)
    for _ in range(30):
        for idx in torch.randperm(len(xt)).split(128):
            opt.zero_grad()
            torch.nn.functional.huber_loss(net(xt[idx]), yt[idx]).backward()
            opt.step()
    net.eval()

    def predict(rows):
        xs, ok = sequences(data, rows)
        out = np.zeros(len(rows))  # rows without a full window fall back to no change
        if len(xs):
            with torch.no_grad():
                out[ok] = net(torch.tensor((xs - mu) / sd)).numpy() * ysd
        return out
    return predict


MODELS = {"naive": fit_naive, "arima": fit_arima, "ridge_ecm": fit_ridge,
          "xgboost": fit_xgb, "lstm": fit_lstm}


def walk_forward(data, years):
    rows = []
    for h in HORIZONS:
        ready = data.dropna(subset=[f"y{h}", *FEATURES])
        for year in years:
            start = pd.Timestamp(f"{year}-01-01")
            train = ready[ready[f"target_date{h}"] < start]
            test = ready[(ready.date >= start) & (ready.date < start + pd.DateOffset(years=1))]
            if test.empty:
                continue
            for name, fit in MODELS.items():
                r = fit(train, h, data)(test)
                rows.append(test[["date", "province", "price", f"y{h}"]].rename(columns={f"y{h}": "y"})
                            .assign(horizon=h, year=year, model=name, pred=r))
            print(f"h={h} year={year} train={len(train)} test={len(test)}", flush=True)
    out = pd.concat(rows, ignore_index=True)
    out["actual_vnd_kg"] = out.price * np.exp(out.y)
    out["pred_vnd_kg"] = out.price * np.exp(out.pred)
    return out


def dm_pvalue(e_model, e_naive, h):
    """Diebold-Mariano test on absolute errors with a Newey-West variance (h-1 lags)."""
    from scipy.stats import norm
    d = np.abs(e_model) - np.abs(e_naive)
    n, dbar = len(d), d.mean()
    gamma = [np.sum((d[k:] - dbar) * (d[:n - k] - dbar)) / n for k in range(h)]
    var = (gamma[0] + 2 * sum(gamma[1:])) / n
    return float(2 * norm.sf(abs(dbar / np.sqrt(var)))) if var > 0 else np.nan


def score(pred):
    out = []
    for (h, period, model), g in pred.groupby(["horizon", "period", "model"]):
        err = g.pred_vnd_kg - g.actual_vnd_kg
        naive = pred[(pred.horizon == h) & (pred.period == period) & (pred.model == "naive")]
        e_naive = (naive.pred_vnd_kg - naive.actual_vnd_kg).to_numpy()
        out.append(dict(horizon=h, period=period, model=model, rows=len(g),
                        mae=err.abs().mean(), rmse=np.sqrt((err ** 2).mean()),
                        mape_pct=(err.abs() / g.actual_vnd_kg).mean() * 100, bias=err.mean(),
                        direction_hit=np.mean(np.sign(g.pred) == np.sign(g.y)) if model != "naive" else np.nan,
                        dm_p_vs_naive=dm_pvalue(err.to_numpy(), e_naive, h) if model != "naive" else np.nan))
    s = pd.DataFrame(out)
    base = s[s.model == "naive"].set_index(["horizon", "period"]).mae
    s["mae_vs_naive_pct"] = (1 - s.mae / s.set_index(["horizon", "period"]).index.map(base)) * 100
    return s.sort_values(["horizon", "period", "mae"])


def pick_model(scores, h):
    """Lowest selection MAE, but naive unless the winner beats it with DM p < DM_ALPHA."""
    rows = scores[(scores.horizon == h) & (scores.period == "selection")].sort_values("mae")
    naive_mae = rows.loc[rows.model == "naive", "mae"].iloc[0]
    better = rows[(rows.model != "naive") & (rows.mae < naive_mae) & (rows.dm_p_vs_naive < DM_ALPHA)]
    return better.iloc[0].model if len(better) else "naive"


def latest_forecast(data, picks):
    """Fit each horizon's picked model on every known label and forecast from each province's last quote."""
    last = data.groupby("province").tail(1)
    out = last[["province", "date", "price", "london"]].rename(
        columns={"date": "last_quote_date", "price": "last_price_vnd_kg", "london": "london_vnd_kg"})
    for h, name in picks.items():
        predict = MODELS[name](data.dropna(subset=[f"y{h}", *FEATURES]), h, data)
        change = np.nan_to_num(predict(last))  # a province without full features keeps its last price
        out[f"h{h}_model"] = name
        out[f"h{h}_vnd_kg"] = last.price.to_numpy() * np.exp(change)
    return out.reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", type=Path, default=INPUT)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()

    data = build_features(read_panel(args.input))
    assert not data.duplicated(["province", "date"]).any()
    pred = walk_forward(data, SELECTION_YEARS + HOLDOUT_YEARS)
    pred["period"] = np.where(pred.year.isin(HOLDOUT_YEARS), "holdout", "selection")
    scores = score(pred)
    picks = {int(h): pick_model(scores, h) for h in HORIZONS}

    args.output.mkdir(parents=True, exist_ok=True)
    pred.to_csv(args.output / "predictions.csv", index=False)
    scores.to_csv(args.output / "scores.csv", index=False)
    per_year = (pred.assign(ae=(pred.pred_vnd_kg - pred.actual_vnd_kg).abs())
                .pivot_table(index=["horizon", "year"], columns="model", values="ae", aggfunc="mean"))
    per_year.to_csv(args.output / "mae_by_year.csv")
    latest_forecast(data, picks).to_csv(args.output / "latest_forecast.csv", index=False)
    (args.output / "run.json").write_text(json.dumps(dict(
        input=str(args.input), data_from=str(data.date.min().date()), data_to=str(data.date.max().date()),
        selection_years=SELECTION_YEARS, holdout_years=HOLDOUT_YEARS, picks=picks,
        features=FEATURES, seq_features=SEQ_FEATURES, window=WINDOW), indent=2), encoding="utf-8")
    pd.set_option("display.width", 200)
    print(scores.round(3).to_string(index=False))
    print(per_year.round(0).to_string())
    print("picked (lowest MAE, DM p < 0.05 vs naive):", picks)


if __name__ == "__main__":
    main()
