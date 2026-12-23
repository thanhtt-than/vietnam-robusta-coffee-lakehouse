"""Robusta price forecasts from src/ml/compare_models.py (walk-forward model comparison)."""

import json
import os
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard_layout import INK, LEAF, chart_card, page_header, vn_number
from data_marts import INTERNATIONAL
from forward_forecasts import PROVINCE_NAMES, load_forward_forecasts, render_forward_totals

TITLE = "Dự báo giá cà phê Robusta"
ZONE = "Asia/Ho_Chi_Minh"
MODELS = {
    "naive": ("Naive (giữ giá gần nhất)", "#0F7A5F"),
    "arima": ("ARIMA", "#8A8F98"),
    "ridge_ecm": ("Ridge‑ECM (theo London)", "#A34F25"),
    "xgboost": ("XGBoost", "#1C69A0"),
    "lstm": ("LSTM", "#6852AD"),
}
ACTUAL = INK
PERIODS = {"selection": "Chọn mô hình 2023–2025", "holdout": "Kiểm tra độc lập 2026"}
STALE_DAYS = 3


def fmt(value, decimals=0):
    return vn_number(value, decimals)


def price_text(value):
    return f"{fmt(value)} đ/kg"


def model_name(key):
    return MODELS.get(key, (key,))[0]


@st.cache_data(show_spinner=False)
def load_run(folder, modified):
    """Read one complete compare_models output folder; modified only busts the cache."""
    latest = pd.read_csv(folder / "latest_forecast.csv", parse_dates=["last_quote_date"])
    predictions = pd.read_csv(folder / "predictions.csv", parse_dates=["date"])
    scores = pd.read_csv(folder / "scores.csv")
    meta = json.loads((folder / "run.json").read_text(encoding="utf-8"))
    if latest.empty or predictions.empty or scores.empty or not latest.last_price_vnd_kg.gt(0).all():
        raise ValueError("Tệp kết quả rỗng hoặc có giá không hợp lệ")
    return latest, predictions, scores, meta


def show_outlook(latest, province, read_mart):
    row = latest.loc[latest.province.eq(province)]
    if row.empty:
        st.info("Chưa có dự báo cho tỉnh này.")
        return
    row = row.iloc[0]
    a, b, c = st.columns(3)
    a.metric(f"Giá gần nhất · {row.last_quote_date:%d/%m/%Y}", price_text(row.last_price_vnd_kg))
    for card, h, label in ((b, 1, "Phiên kế tiếp"), (c, 7, "Sau 7 phiên")):
        value = row[f"h{h}_vnd_kg"]
        with card.container(key=f"gold_prediction_{h}"):
            st.metric(f"{label} · {model_name(row[f'h{h}_model'])}", price_text(value),
                      delta=f"{fmt(value - row.last_price_vnd_kg)} đ/kg" if round(value) != round(row.last_price_vnd_kg) else None,
                      delta_color="off")
    if read_mart:
        show_recent(read_mart, row, province)
    st.caption(f"London quy đổi tại ngày báo giá: {price_text(row.london_vnd_kg)}. Kỳ hạn tính theo số "
               "phiên có báo giá, không theo ngày lịch. Dự báo +1 dùng giá London đóng cửa phiên trước "
               "(khoảng 0h30 giờ Việt Nam), nên chỉ có giá trị khi lập sau giờ đó.")
    age = (pd.Timestamp.now(tz=ZONE).tz_localize(None).normalize() - row.last_quote_date).days
    if age > STALE_DAYS:
        st.warning(f"Giá đầu vào đã cũ {age} ngày. Chạy lại DAG tlcn_full_lakehouse_pipeline để cập nhật.")


def show_recent(read_mart, row, province):
    """Last 90 quotes with the two forecasts as points, so the change is seen in context."""
    try:
        quotes = read_mart(INTERNATIONAL)
    except FileNotFoundError:
        return
    quotes = quotes[quotes.province.eq(province) & quotes.source_family.eq("bbw_coffee")
                    & quotes.market_date.le(row.last_quote_date)].sort_values("market_date").tail(90)
    if quotes.empty:
        return
    fig = go.Figure()
    fig.add_scatter(x=quotes.market_date, y=quotes.domestic_price_vnd_kg.astype(float), name="Giá nội địa",
                    line=dict(color=LEAF), hovertemplate="%{y:,.0f} đ/kg<extra></extra>")
    days = [row.last_quote_date + pd.offsets.BDay(h) for h in (1, 7)]
    prices = [row.h1_vnd_kg, row.h7_vnd_kg]
    fig.add_scatter(x=days, y=prices, name="Dự báo (+1 và +7 phiên)", mode="markers+text",
                    text=[vn_number(v) for v in prices], cliponaxis=False,
                    textposition=["top left" if row.h1_vnd_kg >= row.last_price_vnd_kg else "bottom center", "top center"],
                    textfont=dict(color="#A8561A", size=13), marker=dict(color="#C8702A", size=11, symbol="diamond"),
                    hovertemplate="Dự báo %{y:,.0f} đ/kg<extra></extra>")
    fig.update_layout(title=f"{PROVINCE_NAMES.get(province, province)}: 90 phiên gần nhất và dự báo",
                      height=340, hovermode="x unified", yaxis_title="đ/kg")
    chart_card(fig, key="gold_recent", config={"displayModeBar": False}, area=True)


def show_backtest(predictions, province, horizon, pick):
    rows = predictions.loc[predictions.province.eq(province) & predictions.horizon.eq(horizon)]
    years = sorted(rows.year.unique())
    if not years:
        st.info("Chưa có kết quả kiểm thử cho lựa chọn này.")
        return
    year = st.radio("Năm kiểm thử", years, index=len(years) - 1, horizontal=True, key="gold_year")
    rows = rows.loc[rows.year.eq(year)].sort_values("date")
    fig = go.Figure()
    actual = rows.drop_duplicates("date")
    # The prediction is plotted on its origin date; the actual is the price h quotes later.
    fig.add_scatter(x=actual.date, y=actual.actual_vnd_kg, name="Giá thực", mode="lines",
                    line=dict(color=ACTUAL, width=2.6), hovertemplate="Giá thực %{y:,.0f} đ/kg<extra></extra>")
    for key, (name, color) in MODELS.items():
        seq = rows.loc[rows.model.eq(key)]
        if not seq.empty:
            fig.add_scatter(x=seq.date, y=seq.pred_vnd_kg, name=name, mode="lines",
                            visible=True if key in ("naive", pick) else "legendonly",
                            line=dict(color=color, width=1.6, dash="dash" if key == "naive" else "solid"),
                            hovertemplate=f"{name} %{{y:,.0f}} đ/kg<extra></extra>")
    fig.update_layout(yaxis_title="đ/kg", hovermode="x unified", height=380,
                      title=f"{PROVINCE_NAMES.get(province, province)} · +{horizon} phiên · năm {year}")
    chart_card(fig, key="gold_backtest")
    st.caption("Trục ngày là ngày lập dự báo; giá thực là giá của phiên đích. Bấm vào tên mô hình ở chú thích để bật/tắt đường.")


def show_scores(scores, meta, horizon):
    pick = meta["picks"].get(str(horizon))
    board = scores.loc[scores.horizon.eq(horizon)].sort_values(["period", "mae"], ascending=[False, True])
    board["Mô hình"] = board.model.map(model_name)
    board["Giai đoạn"] = board.period.map(PERIODS)
    board["Lựa chọn"] = board.model.eq(pick).map({True: "Dùng", False: ""})
    pct = lambda v, d=1: "—" if pd.isna(v) else f"{vn_number(v, d)}%"  # noqa: E731
    table = pd.DataFrame({
        "Giai đoạn": board["Giai đoạn"], "Mô hình": board["Mô hình"], "Lựa chọn": board["Lựa chọn"],
        "MAE (đ/kg)": board.mae.map(vn_number), "RMSE (đ/kg)": board.rmse.map(vn_number),
        "MAPE": board.mape_pct.map(lambda v: pct(v, 2)),
        "Sai số so với Naive": board.mae_vs_naive_pct.map(lambda v: "—" if v == 0 else ("−" if v > 0 else "+") + pct(abs(v))),
        "Đúng chiều": board.direction_hit.map(lambda v: pct(v * 100, 0)),
        "Có ý nghĩa": board.dm_p_vs_naive.map(lambda p: "—" if pd.isna(p) else ("Có" if p < 0.05 else "Không")),
    })
    used = lambda r: ["background-color:#DDF0E7" if r["Lựa chọn"] else ""] * len(r)  # noqa: E731
    st.dataframe(table.style.apply(used, axis=1), hide_index=True, width="stretch")
    st.caption(f"Gộp bốn tỉnh. Mô hình đang dùng: **{model_name(pick)}**. Luật chọn: MAE thấp nhất giai đoạn "
               "2023–2025, nhưng chỉ thay Naive khi tốt hơn Naive có ý nghĩa thống kê (p Diebold‑Mariano "
               "< 0,05); nếu không thì dùng Naive. Năm 2026 không tham gia chọn.")


def show_legacy_ledger(root, province, horizon):
    if not (root / "bbw_forward_price.sqlite").is_file():
        return
    with st.expander("Sổ BBW trước đây · theo số lần báo giá"):
        ledger = load_forward_forecasts()
        if ledger is None:
            return
        rows = ledger.loc[ledger.province.eq(province) & ledger.horizon.eq(horizon)].copy()
        if rows.empty:
            st.info("Sổ BBW chưa có lượt phát hành cho lựa chọn này.")
            return
        render_forward_totals(rows)
        rows["issued_at_utc"] = pd.to_datetime(rows.issued_at_utc, utc=True, errors="coerce").dt.tz_convert(ZONE)
        fields = {"issued_at_utc": "Phát hành (giờ Việt Nam)", "observation_date": "Ngày giá đầu vào",
                  "target_date": "Ngày mục tiêu", "predicted_vnd_kg": "Dự báo (đ/kg)",
                  "actual_vnd_kg": "Giá thực (đ/kg)"}
        st.dataframe(rows[list(fields)].rename(columns=fields), hide_index=True, width="stretch")


def render_price_dashboard(read_mart=None):
    root = Path(os.environ.get("ROBUSTA_ML_OUTPUT", Path(__file__).resolve().parents[1] / "output/ml"))
    folder = Path(os.environ.get("ROBUSTA_COMPARISON_DIR", root / "model_comparison"))

    with st.container(key="gold_forecast"):
        page_header(TITLE, "Giá thu mua nội địa theo tỉnh (đ/kg). Mô hình dự báo mức thay đổi so với giá gần nhất.")
        province = st.selectbox("Tỉnh", list(PROVINCE_NAMES), format_func=PROVINCE_NAMES.get, key="gold_province", width=260)
        try:
            latest, predictions, scores, meta = load_run(folder, (folder / "run.json").stat().st_mtime_ns)
        except FileNotFoundError:
            st.info("Chưa có kết quả. Chạy: python -m src.ml.compare_models --output output/ml/model_comparison")
            return
        except (OSError, ValueError, KeyError) as exc:
            st.warning(f"Không đọc được kết quả trong {folder}. {exc}")
            return
        show_outlook(latest, province, read_mart)

        st.subheader("Kiểm thử walk‑forward trên dữ liệu lịch sử")
        st.caption("Mỗi đầu năm, mô hình học lại chỉ với nhãn đã biết trước ngày đó rồi dự báo cả năm.")
        horizon = st.radio("Kỳ hạn", (1, 7), format_func=lambda h: f"+{h} phiên", horizontal=True,
                           key="gold_horizon")
        show_scores(scores, meta, horizon)
        show_backtest(predictions, province, horizon, meta["picks"].get(str(horizon)))
        show_legacy_ledger(root, province, horizon)
