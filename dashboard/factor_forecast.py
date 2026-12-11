"""Factor-driven forecasts: next quote from the London close, 1-4 week price range."""

import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from dashboard_layout import chart_card, page_header

TITLE = "Dự báo theo thị trường thế giới"
PROVINCES = {"DAK_LAK": "Đắk Lắk", "DAK_NONG": "Đắk Nông", "GIA_LAI": "Gia Lai", "LAM_DONG": "Lâm Đồng"}
MODELS = {"naive": "Giữ nguyên giá (Naive)", "london_passthrough": "Theo giá London",
          "historical_quantiles": "Phân vị lịch sử", "vol_scaled_quantiles": "Phân vị theo độ biến động",
          "lightgbm_quantile": "LightGBM phân vị"}
HORIZON_NAMES = {1: "Phiên kế tiếp", 5: "≈ 1 tuần (5 phiên)", 20: "≈ 4 tuần (20 phiên)"}


def fmt(value, unit=" đ/kg"):
    return "—" if pd.isna(value) else f"{value:,.0f}".replace(",", ".") + unit


ML_ROOT = Path(os.environ.get("ROBUSTA_ML_OUTPUT", Path(__file__).resolve().parents[1] / "output" / "ml"))


def load_run():
    base = ML_ROOT / "factor_forecast"
    try:
        run = base / (base / "latest.txt").read_text(encoding="utf-8").strip()
        meta = json.loads((run / "run.json").read_text(encoding="utf-8"))
        latest = pd.read_csv(run / "latest_forecast.csv", parse_dates=["last_quote_date"])
        history = pd.read_csv(run / "history.csv", parse_dates=["date"])
        metrics = pd.read_csv(run / "backtest_metrics.csv")
    except (OSError, ValueError, KeyError):
        return None
    return meta, latest, history, metrics


def weighted(metrics, column):
    rows = metrics.dropna(subset=[column])
    return (rows[column] * rows.rows).sum() / rows.rows.sum() if len(rows) else float("nan")


def show_cards(row, history):
    last = history.iloc[-1]
    london_change = row.lon_r1 * 100
    left, middle, right = st.columns(3)
    left.metric("Giá gần nhất", fmt(row.last_price_vnd_kg))
    left.caption(f"Ngày giá {row.last_quote_date:%d/%m/%Y}")
    middle.metric("Giá London quy đổi", fmt(last.london_vnd_kg), f"{london_change:+.2f}% phiên gần nhất")
    middle.caption("Robusta London × tỷ giá USD/VND, đơn vị đ/kg")
    right.metric("Dự báo phiên kế tiếp", fmt(row.next_vnd_kg),
                 f"{row.next_vnd_kg - row.last_price_vnd_kg:+,.0f} đ/kg".replace(",", "."))
    right.caption(f"Khoảng 80%: {fmt(row.next_lo80_vnd_kg, '')} – {fmt(row.next_hi80_vnd_kg)}")


def show_fan(row, history, province):
    recent = history.tail(120)
    origin = row.last_quote_date
    steps = {0: origin, 1: origin + pd.offsets.BDay(1), 5: origin + pd.offsets.BDay(5), 20: origin + pd.offsets.BDay(20)}
    x = [steps[0], steps[5], steps[20]]
    band = lambda q: [row.last_price_vnd_kg, row[f"h5_q{q}_vnd_kg"], row[f"h20_q{q}_vnd_kg"]]  # noqa: E731
    fig = go.Figure()
    fig.add_scatter(x=recent.date, y=recent.price, name="Giá nội địa", line=dict(color="#222b35", width=2.2))
    fig.add_scatter(x=recent.date, y=recent.london_vnd_kg, name="London quy đổi",
                    line=dict(color="#3866a2", width=1.4, dash="dot"))
    for low, high, label, color in (("05", "95", "Khoảng 90%", "rgba(22,114,100,.12)"),
                                    ("10", "90", "Khoảng 80%", "rgba(22,114,100,.25)")):
        fig.add_scatter(x=x + x[::-1], y=band(high) + band(low)[::-1], fill="toself", fillcolor=color,
                        line=dict(width=0), name=label, hoverinfo="skip")
    fig.add_scatter(x=x, y=band("50"), name="Trung vị", mode="lines+markers", line=dict(color="#167264", dash="dash"))
    fig.add_scatter(x=[steps[1]], y=[row.next_vnd_kg], name="Phiên kế tiếp", mode="markers",
                    marker=dict(symbol="diamond", size=11, color="#a46119"),
                    error_y=dict(type="data", symmetric=False, array=[row.next_hi80_vnd_kg - row.next_vnd_kg],
                                 arrayminus=[row.next_vnd_kg - row.next_lo80_vnd_kg]))
    fig.update_layout(title=f"{province}: giá gần đây và khoảng dự báo", height=420, hovermode="x unified",
                      yaxis_title="đ/kg", legend=dict(orientation="h", y=1.15, x=0))
    chart_card(fig, config={"displayModeBar": False})
    st.caption("Vùng tô là khoảng giá có thể xảy ra sau ≈ 1 tuần và ≈ 4 tuần. Đường chấm là giá London quy đổi: "
               "giá nội địa thường đi theo hướng của London ở phiên sau.")


def show_risk(row, metrics):
    st.subheader("Rủi ro giảm giá")
    columns = st.columns(2)
    for column, h in zip(columns, (5, 20)):
        coverage = weighted(metrics[(metrics.horizon == h) & (metrics.model == row[f"h{h}_model"])], "coverage_80")
        column.metric(f"Khả năng giảm ít nhất 5% · {HORIZON_NAMES[h]}", f"{row[f'h{h}_p_drop5']:.0%}")
        column.caption(f"Khoảng 80% dự kiến: {fmt(row[f'h{h}_q10_vnd_kg'], '')} – {fmt(row[f'h{h}_q90_vnd_kg'])}. "
                       f"Trong kiểm thử lùi, khoảng này chứa giá thực tế {coverage:.0%} số lần.")
        if coverage < 0.7:
            column.warning("Khoảng này hẹp hơn thực tế khi giá có xu hướng mạnh (như năm 2023–2024). "
                           "Chỉ dùng để tham khảo mức dao động.")


def show_ledger():
    st.subheader("Kiểm chứng thực tế")
    st.caption("Mỗi đêm hệ thống ghi dự báo trước khi có giá, rồi chấm khi giá thật xuất hiện. "
               "Dự báo có giá đích đã biết trước lúc ghi bị loại, không được chấm.")
    path = ML_ROOT / "factor_forecast_ledger.sqlite"
    if not path.is_file():
        st.info("Chưa có sổ dự báo. Sổ được tạo ở lần chạy DAG hằng đêm đầu tiên.")
        return
    with closing(sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)) as db:
        ledger = pd.read_sql_query("""
            SELECT province, origin_date, horizon, predicted_vnd_kg, lo80_vnd_kg, hi80_vnd_kg,
                   target_date, actual_vnd_kg, abs_error_vnd_kg, naive_abs_error_vnd_kg, inside_80,
                   void_reason, issued_at_utc
            FROM factor_forecasts ORDER BY issued_at_utc DESC, province, horizon""", db)
    if ledger.empty:
        st.info("Sổ chưa có dự báo nào: đầu vào chưa đủ mới để phát hành.")
        return
    rows = []
    for h, g in ledger.groupby("horizon"):
        done = g.dropna(subset=["actual_vnd_kg"])
        rows.append({"Kỳ hạn": HORIZON_NAMES[h], "Đã ghi": len(g), "Đã chấm": len(done),
                     "Bị loại": int(g.void_reason.notna().sum()),
                     "MAE mô hình (đ/kg)": fmt(done.abs_error_vnd_kg.mean(), "") if len(done) else "—",
                     "MAE giữ nguyên giá (đ/kg)": fmt(done.naive_abs_error_vnd_kg.mean(), "") if len(done) else "—",
                     "Khoảng 80% chứa giá thật": f"{done.inside_80.mean():.0%}" if len(done) else "—"})
    st.dataframe(pd.DataFrame(rows), hide_index=True)
    recent = ledger.head(30).assign(province=lambda d: d.province.map(PROVINCES).fillna(d.province),
                                    horizon=lambda d: d.horizon.map(HORIZON_NAMES))
    st.dataframe(recent.drop(columns=["issued_at_utc"]), hide_index=True, column_config={
        "province": "Tỉnh", "origin_date": "Ngày gốc", "horizon": "Kỳ hạn", "predicted_vnd_kg": "Dự báo",
        "lo80_vnd_kg": "Cận dưới 80%", "hi80_vnd_kg": "Cận trên 80%", "target_date": "Ngày đích",
        "actual_vnd_kg": "Giá thật", "abs_error_vnd_kg": "Sai số", "naive_abs_error_vnd_kg": "Sai số Naive",
        "inside_80": "Trong khoảng", "void_reason": "Lý do loại"})


def show_reliability(metrics):
    st.subheader("Độ tin cậy trên dữ liệu lịch sử")
    st.caption("Mỗi năm 2022–2026, mô hình chỉ học dữ liệu có trước ngày 1/1 của năm đó rồi dự báo cả năm.")
    rows = []
    for (h, model), group in metrics.groupby(["horizon", "model"]):
        rows.append({"Kỳ hạn": HORIZON_NAMES[h], "Mô hình": MODELS.get(model, model),
                     "MAE (đ/kg)": weighted(group, "mae_vnd_kg"),
                     "Đúng hướng": weighted(group, "direction_hit"),
                     "Khoảng 80% chứa giá thực tế": weighted(group, "coverage_80"),
                     "Độ rộng khoảng 80% (đ/kg)": weighted(group, "width_80_vnd_kg")})
    table = pd.DataFrame(rows)
    for column in ("MAE (đ/kg)", "Độ rộng khoảng 80% (đ/kg)"):
        table[column] = table[column].map(lambda v: fmt(v, ""))
    for column in ("Đúng hướng", "Khoảng 80% chứa giá thực tế"):
        table[column] = table[column].map(lambda v: "—" if pd.isna(v) else f"{v:.0%}")
    st.dataframe(table, hide_index=True)
    yearly = metrics[metrics.horizon == 1].assign(model=lambda d: d.model.map(MODELS))
    chart_card(px.bar(yearly, x="year", y="mae_vnd_kg", color="model", barmode="group",
                      title="Sai số dự báo phiên kế tiếp theo năm",
                      labels={"year": "Năm", "mae_vnd_kg": "MAE (đ/kg)", "model": ""},
                      color_discrete_sequence=["#167264", "#a46119"]).update_layout(height=300))
    st.caption("MAE là sai lệch trung bình giữa giá dự báo và giá thực tế. Thấp hơn là tốt hơn.")


def render_factor_forecast():
    page_header(TITLE, "Giá nội địa theo tỉnh · dự báo dựa trên giá Robusta London và tỷ giá")
    loaded = load_run()
    if loaded is None:
        st.info("Chưa có kết quả. Chạy: python -m src.ml.factor_forecast --output output/ml/factor_forecast")
        return
    meta, latest, history, metrics = loaded
    codes = [code for code in PROVINCES if code in set(latest.province)]
    code = st.selectbox("Tỉnh", codes, format_func=PROVINCES.get)
    row = latest.loc[latest.province == code].iloc[0]
    province_history = history.loc[history.province == code].sort_values("date")
    stale_days = (pd.Timestamp.now().normalize() - row.last_quote_date).days
    if stale_days > 7:
        st.warning(f"Dữ liệu đầu vào dừng ở {row.last_quote_date:%d/%m/%Y} ({stale_days} ngày trước). "
                   "Dự báo bên dưới là cho phiên ngay sau ngày đó, chưa phải cho hôm nay.")
    show_cards(row, province_history)
    show_fan(row, province_history, PROVINCES[code])
    show_risk(row, metrics)
    show_ledger()
    show_reliability(metrics)
    with st.expander("Phương pháp và dữ liệu"):
        st.markdown(
            "- **Phiên kế tiếp:** hồi quy tuyến tính trên thay đổi giá London quy đổi (phiên gần nhất và phiên trước), "
            "thay đổi giá nội địa gần nhất và độ lệch giữa giá nội địa với London. Khoảng 80% lấy từ sai số "
            "của 365 ngày gần nhất trước mốc dự báo, co giãn theo độ biến động hiện tại.\n"
            "- **≈ 1 và 4 tuần:** chọn giữa phân vị lịch sử, phân vị theo độ biến động và LightGBM phân vị "
            f"bằng pinball loss trên các năm {', '.join(map(str, meta['selection_years']))}.\n"
            "- **Giả định thời điểm:** giá London đóng cửa phiên T (≈ 00:30 giờ Việt Nam) có trước báo giá "
            "nội địa phiên kế tiếp. Cần đối chiếu với giờ báo giá thực tế.\n"
            "- **Nguồn giá nội địa:** bộ dữ liệu Mendeley đến hết 14/11/2024, sau đó là giá BBW (chocaphe). "
            "Mendeley có những quý lệch phiên so với London, BBW thì khớp đều. Điểm nối được ngắt, "
            "không tính biến động qua đó. Dữ liệu đọc từ Data Mart mart_robusta_forecast_input_daily.\n"
            "- Giá xăng dầu và thời tiết không cải thiện dự báo ở các kỳ hạn này trong kiểm thử, nên không được dùng.")
        st.caption(f"Dữ liệu {meta['data_from']} → {meta['data_to']} · {meta['rows']} dòng · "
                   f"Lần chạy {meta['run_id']} · " + " · ".join(
                       f"{name} {start} → {end}" for name, (start, end) in meta.get("source_ranges", {}).items()))
