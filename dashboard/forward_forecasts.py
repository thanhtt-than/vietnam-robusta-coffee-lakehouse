"""Display prospective BBW forecasts and observed errors from the local ledger."""

import os
import sqlite3
from contextlib import closing
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard_layout import chart_card, page_header

PROVINCE_NAMES = {
    "DAK_LAK": "Đắk Lắk",
    "DAK_NONG": "Đắk Nông",
    "GIA_LAI": "Gia Lai",
    "LAM_DONG": "Lâm Đồng",
}


def load_forward_forecasts():
    """Load the forward ledger read-only and show its empty or unavailable state."""
    default = Path(__file__).resolve().parents[1] / "output" / "ml"
    path = Path(os.environ.get("ROBUSTA_ML_OUTPUT", default)) / "bbw_forward_price.sqlite"
    if not path.is_file():
        st.info("Chưa tìm thấy sổ SQLite BBW trong thư mục kết quả đang dùng.")
        return
    try:
        with closing(sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)) as connection:
            frame = pd.read_sql_query("""
                SELECT province, observation_date, horizon, issued_at_utc,
                       predicted_vnd_kg, target_date, actual_vnd_kg, scored_at_utc,
                       input_seen_at_utc, actual_seen_at_utc
                FROM price_forecasts
                ORDER BY issued_at_utc DESC, province, horizon
            """, connection)
    except (sqlite3.Error, pd.errors.DatabaseError) as exc:
        st.error(f"Không đọc được sổ dự báo BBW ({exc}).")
        return
    if frame.empty:
        st.info("Chưa có dự báo được phát hành.")
        return

    return frame


def render_forward_totals(frame):
    scored = int(frame.scored_at_utc.notna().sum())
    issued_card, scored_card, pending_card = st.columns(3)
    issued_card.metric("Đã phát hành", len(frame))
    scored_card.metric("Đã chấm", scored)
    pending_card.metric("Chờ giá thực tế", len(frame) - scored)


def render_forward_forecasts():
    page_header("Theo dõi dự báo")
    with st.expander("Cách sử dụng và đọc dự báo"):
        st.markdown("""
1. **Chọn tỉnh và kỳ hạn.** +1 và +7 là báo giá thứ nhất và thứ bảy hệ thống thu được sau kỳ gốc.
2. **Đọc mức giá dự báo.** Baseline lấy giá BBW gần nhất lúc phát hành, vì vậy +1 và +7 có thể bằng nhau.
3. **Xem tiến độ chấm.** Dự báo đang chờ sẽ được đối chiếu khi đủ báo giá. MAE là sai số tuyệt đối trung bình của các dự báo đã chấm, tính bằng đ/kg. MAE càng thấp thì dự báo càng gần giá thực tế trên nhóm đang xem.
""")
    frame = load_forward_forecasts()
    if frame is None:
        return
    frame["province"] = frame.province.replace(PROVINCE_NAMES)
    province_options = sorted(frame.province.unique())
    horizon_options = sorted(frame.horizon.unique())
    left, right = st.container(border=True).columns(2)
    provinces = left.multiselect("Tỉnh", province_options, default=province_options)
    horizons = right.multiselect("Kỳ hạn", horizon_options, default=horizon_options,
                                 format_func=lambda horizon: f"+{horizon} kỳ báo giá")
    frame = frame.loc[frame.province.isin(provinces) & frame.horizon.isin(horizons)].copy()
    if frame.empty:
        st.info("Chọn ít nhất một tỉnh và một kỳ hạn để xem kết quả.")
        return
    frame["abs_error_vnd_kg"] = (frame.actual_vnd_kg - frame.predicted_vnd_kg).abs()
    summary = frame.groupby(["province", "horizon"], as_index=False).agg(
        total=("issued_at_utc", "size"),
        scored=("abs_error_vnd_kg", "count"),
        mae_vnd_kg=("abs_error_vnd_kg", "mean"),
    )
    summary["pending"] = summary.total - summary.scored
    scored = frame.dropna(subset=["abs_error_vnd_kg"])
    render_forward_totals(frame)

    latest = frame.drop_duplicates(["province", "horizon"]).copy()
    latest["period"] = latest.horizon.map("+{} kỳ".format)
    latest_chart = px.scatter(
        latest, x="predicted_vnd_kg", y="province", color="period", symbol="period",
        hover_data={"observation_date": True}, labels={
            "predicted_vnd_kg": "Giá dự báo (đ/kg)", "province": "Tỉnh",
            "period": "Kỳ hạn", "observation_date": "Ngày giá đầu vào",
        },
    )
    latest_chart.update_traces(marker={"size": 12})
    latest_chart.update_layout(title="Giá dự báo mới nhất theo tỉnh")

    progress = summary.melt(id_vars=["province", "horizon"], value_vars=["scored", "pending"],
                            var_name="status", value_name="count")
    progress["status"] = progress.status.map({"scored": "Đã chấm", "pending": "Chờ giá thực tế"})
    progress["period"] = progress.horizon.map("+{} kỳ".format)
    latest_col, progress_col = st.columns(2)
    with latest_col:
        chart_card(latest_chart)
    progress_chart = px.bar(
        progress, x="count", y="province", color="status", facet_col="period",
        color_discrete_map={"Đã chấm": "#0f766e", "Chờ giá thực tế": "#b7791f"},
        labels={"count": "Số dự báo", "province": "Tỉnh", "status": "Trạng thái", "period": "Kỳ hạn"},
    )
    progress_chart.update_layout(title="Tiến độ chấm")
    with progress_col:
        chart_card(progress_chart)
    if scored.empty:
        st.info("Chưa có dự báo đủ kỳ để chấm. Biểu đồ đối chiếu và MAE sẽ xuất hiện khi có giá thực tế.")
    else:
        st.subheader("Giá dự báo và giá thực tế")
        comparison = scored.melt(
            id_vars=["province", "horizon", "target_date"],
            value_vars=["predicted_vnd_kg", "actual_vnd_kg"], var_name="series", value_name="price",
        ).sort_values("target_date")
        comparison["series"] = comparison.series.map({
            "predicted_vnd_kg": "Dự báo", "actual_vnd_kg": "Thực tế",
        })
        comparison["period"] = comparison.horizon.map("+{} kỳ".format)
        chart_card(px.line(
            comparison, x="target_date", y="price", color="series", facet_row="province",
            facet_col="period", markers=True, height=max(360, 200 * scored.province.nunique()),
            labels={"target_date": "Ngày mục tiêu", "price": "Giá (đ/kg)", "series": "Chuỗi",
                    "province": "Tỉnh", "period": "Kỳ hạn"},
        ))
        st.dataframe(summary[["province", "horizon", "scored", "mae_vnd_kg"]], hide_index=True,
                     column_config={"province": "Tỉnh", "horizon": "Kỳ hạn", "scored": "Đã chấm",
                                    "mae_vnd_kg": st.column_config.NumberColumn("MAE (đ/kg)", format="%.2f")})
    st.subheader("Chi tiết từng dự báo")
    frame["issued_at_utc"] = pd.to_datetime(frame.issued_at_utc, utc=True, format="ISO8601").dt.tz_convert("Asia/Ho_Chi_Minh")
    frame["status"] = frame.scored_at_utc.notna().map({True: "Đã chấm", False: "Chờ giá thực tế"})
    st.dataframe(frame.drop(columns=["scored_at_utc", "input_seen_at_utc", "actual_seen_at_utc"]), hide_index=True, column_config={
        "province": "Tỉnh", "observation_date": "Ngày giá đầu vào", "horizon": "Kỳ hạn",
        "issued_at_utc": "Phát hành (giờ Việt Nam)", "predicted_vnd_kg": "Dự báo (đ/kg)",
        "target_date": "Ngày mục tiêu", "actual_vnd_kg": "Thực tế (đ/kg)",
        "abs_error_vnd_kg": "Sai số tuyệt đối (đ/kg)", "status": "Trạng thái",
    })
