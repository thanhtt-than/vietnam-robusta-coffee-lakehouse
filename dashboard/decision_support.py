"""Present evidence readiness and links to the existing forecast workflows."""

import os
from pathlib import Path

import pandas as pd
import streamlit as st

from forward_forecasts import PROVINCE_NAMES, load_forward_forecasts, render_forward_totals


def render_decision_support():
    st.title("Decision Support")
    st.subheader("Market Outlook")
    st.caption("Dự báo giá đã phát hành, đọc từ sổ SQLite BBW. Thời điểm phát hành hiển thị theo giờ Việt Nam.")
    frame = load_forward_forecasts()
    if frame is not None:
        render_forward_totals(frame)
        latest = frame.drop_duplicates(["province", "horizon"]).copy()
        latest["province"] = latest.province.replace(PROVINCE_NAMES)
        latest["issued_at_utc"] = (
            pd.to_datetime(latest.issued_at_utc, utc=True, format="ISO8601")
            .dt.tz_convert("Asia/Ho_Chi_Minh")
            .dt.strftime("%d/%m/%Y %H:%M:%S")
        )
        latest["status"] = latest.scored_at_utc.notna().map({True: "Đã chấm", False: "Chờ giá thực tế"})
        st.dataframe(
            latest.drop(columns=["scored_at_utc", "input_seen_at_utc", "actual_seen_at_utc"]).sort_values(["province", "horizon"]),
            hide_index=True,
            column_config={
                "province": "Tỉnh",
                "horizon": st.column_config.NumberColumn("Kỳ hạn", format="+%d"),
                "observation_date": "Ngày giá đầu vào",
                "issued_at_utc": "Phát hành (giờ Việt Nam)",
                "predicted_vnd_kg": "Dự báo (đ/kg)",
                "target_date": "Ngày mục tiêu",
                "actual_vnd_kg": "Thực tế (đ/kg)",
                "status": "Trạng thái",
            },
        )
    st.markdown("""
- **Market Outlook** · Mở **Theo dõi dự báo BBW** để xem dự báo giá +1/+7 đã phát hành, kết quả chấm và MAE.
- **Risk Monitoring** · Mở **Risk & Volatility** để kiểm tra xác suất và biến động trong thí nghiệm lịch sử. Cảnh báo vận hành đang chờ nghiệm thu.
- **Export Outlook** · Mở **Export Forecast** để so sánh baseline và ứng viên trên dữ liệu lịch sử.
""")
    default = Path(__file__).resolve().parents[1] / "output" / "ml"
    audit = Path(os.environ.get("ROBUSTA_ML_OUTPUT", default)) / "ml3_offline_report/availability_audit.csv"
    if audit.is_file():
        summary = pd.read_csv(audit).groupby("horizon_months").scorable.agg(["sum", "size"])
        st.subheader("Độ phủ kiểm toán Seasonal Naive")
        for horizon, row in summary.iterrows():
            st.metric(f"+{horizon} tháng", f"{row['sum']}/{row['size']} mốc")
        st.caption("Các mốc có cả bản tham chiếu và bản thực tế đủ bằng chứng thời điểm công bố.")
    st.subheader("Giải thích dự báo")
    st.write("Baseline BBW dùng giá gần nhất. Baseline xuất khẩu dùng giá trị của tháng mục tiêu lùi 12 tháng. "
             "Trang thử nghiệm hiển thị kết quả theo địa bàn, kỳ hạn và tập giữ lại.")
    st.subheader("Kịch bản FX, futures và tồn kho")
    st.info("Chưa hỗ trợ mô phỏng. Các baseline hiện tại chưa sử dụng FX, futures hoặc tồn kho làm đầu vào.")
