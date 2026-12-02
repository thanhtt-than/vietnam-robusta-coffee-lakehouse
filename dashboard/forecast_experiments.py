"""Read the ML1–ML4 sensitivity experiment results from local CSV exports."""

import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard_layout import chart_card, page_header
from forward_forecasts import PROVINCE_NAMES

TASKS = {
    "Giá nội địa": "price",
    "Hướng tăng": "direction_up",
    "Giảm ít nhất 5%": "downside",
    "Độ biến động": "volatility",
    "Khối lượng xuất khẩu": "quantity_tonnes",
    "Kim ngạch xuất khẩu": "value_usd_thousand",
}


def show_price_holdout(frame, baseline, candidate):
    if "split" not in frame:
        st.info("CSV chưa có cột split. Xuất lại kết quả bằng price_sensitivity.")
        return
    validation = frame.loc[frame.split.eq("validation")]
    holdout = frame.loc[frame.split.eq("test")]
    if validation.empty or holdout.empty:
        st.info("Chưa đủ dữ liệu Validation và Test cho nhóm đang xem.")
        return

    models = {"baseline": baseline, "candidate": candidate}
    validation_error = validation[list(models)].sub(validation.actual, axis=0).abs().mean()
    selected = "candidate" if validation_error.candidate < validation_error.baseline else "baseline"
    holdout_error = holdout[list(models)].sub(holdout.actual, axis=0)

    st.subheader("Kết quả ML1 trên tập giữ lại")
    st.caption(
        f"Validation chọn {models[selected]} theo MAE trên {len(validation)} mốc. "
        f"Test có {len(holdout)} mốc, bắt đầu từ kỳ gốc {holdout.origin.min():%d/%m/%Y}."
    )
    st.dataframe(pd.DataFrame({
        "Mô hình": list(models.values()),
        "MAE Validation (đ/kg)": validation_error.tolist(),
        "MAE Test (đ/kg)": holdout_error.abs().mean().tolist(),
        "RMSE Test (đ/kg)": holdout_error.pow(2).mean().pow(0.5).tolist(),
    }), hide_index=True)


def show_risk_holdout(path, entity, task, models):
    metrics = pd.read_csv(path)
    rows = metrics.loc[metrics.entity.eq(entity) & metrics.target.eq(task)].copy()
    if rows.empty:
        return

    binary = task != "volatility"
    chosen = rows.selected_on_validation.iloc[0]
    criterion = "Brier Score" if binary else "MAE"
    st.subheader("Kết quả offline theo tập đánh giá")
    if chosen in models:
        st.caption(f"Validation chọn {models[chosen]} theo {criterion}.")
    columns = {"split": "Tập", "model": "Mô hình", "rows": "Số mốc"}
    if binary:
        columns.update(events="Số sự kiện", brier="Brier Score", pr_auc_ap="PR-AUC (AP)")
        if task == "downside":
            totals = metrics.loc[metrics.target.eq(task) & metrics.split.eq("test")
                                 & metrics.model.eq("baseline")]
            if len(totals) and totals.events.sum() == 0:
                st.info(f"Test hồi cứu có 0/{totals.rows.sum()} sự kiện giảm ít nhất 5% trên bốn tỉnh. "
                        "Khả năng phát hiện trên Test chưa đánh giá được.")
        if rows.pr_status.eq("EVAL_SINGLE_CLASS").any():
            st.info("PR-AUC để trống ở tập chỉ có một lớp. Xem cột số sự kiện.")
    else:
        columns.update(mae="MAE", rmse="RMSE")
    if not binary:
        test = rows.loc[rows.split.eq("test")].set_index("model")
        delta = test.loc["candidate", ["mae", "rmse"]] - test.loc["baseline", ["mae", "rmse"]]
        st.caption(f"Chênh lệch Ridge − biến động lịch sử trên Test theo tỉnh đang chọn. "
                   f"MAE {delta.mae:+.5f} · RMSE {delta.rmse:+.5f} log-return.")
    rows["model"] = rows.model.map(models)
    rows["split"] = rows.split.map({"validation": "Validation", "test": "Test hồi cứu"})
    st.dataframe(rows[list(columns)].rename(columns=columns), hide_index=True)


def show_export_holdout(path, task, horizon, unit):
    metrics = pd.read_csv(path)
    rows = metrics.loc[metrics.target.eq(task) & metrics.horizon.eq(horizon)].copy()
    if rows.empty:
        return

    names = {"baseline": "Seasonal Naive", "candidate": "Ridge"}
    chosen = rows.selected_on_validation.iloc[0]
    st.subheader(f"Kết quả xuất khẩu cà phê · +{horizon} tháng")
    st.caption(f"Validation chọn {names[chosen]} theo MAE. Sai lệch có dấu = dự báo trừ thực tế.")
    rows["model"] = rows.model.map(names)
    rows["split"] = rows.split.map({"validation": "Validation", "test": "Test hồi cứu"})
    columns = {"split": "Tập", "model": "Mô hình", "rows": "Số mốc", "planned_rows": "Mốc kế hoạch",
               "coverage_pct": "Độ phủ (%)", "mae": f"MAE ({unit})", "wape_pct": "WAPE (%)",
               "bias": f"Sai lệch có dấu ({unit})"}
    st.dataframe(rows[list(columns)].rename(columns=columns), hide_index=True)


def show_artifact_details(directory, task, entity, horizon, delay):
    files = {
        "Chỉ số theo đợt kiểm thử": "metrics_by_fold.csv",
        "Số mẫu theo đợt kiểm thử": "fold_counts.csv",
        "Kiểm toán ngày công bố": "availability_audit.csv",
        "Độ phủ theo kỳ dự báo": "origin_coverage.csv",
        "Danh mục nguồn dữ liệu": "input_manifest.csv",
    }
    available = {label: directory / filename for label, filename in files.items()
                 if (directory / filename).is_file()}
    if not available:
        return
    with st.expander("Chi tiết theo đợt và kiểm toán dữ liệu"):
        path = available[st.selectbox("Bảng dữ liệu", list(available))]
        table = pd.read_csv(path)
        filters = {"target": task, "entity": entity, "province": entity, "horizon": horizon,
                   "horizon_months": horizon, "assumed_delay_days": delay}
        for column, value in filters.items():
            if column in table and value is not None:
                table = table.loc[table[column].eq(value)]
        if table.empty:
            st.info("Bảng này không có dữ liệu cho lựa chọn hiện tại.")
        st.dataframe(table, hide_index=True)
        st.download_button("Tải CSV bảng chi tiết", table.to_csv(index=False).encode("utf-8-sig"),
                           file_name=path.name, mime="text/csv")


def render_forecast_experiments(page="Kết quả kiểm thử"):
    page_header(page)
    detailed = page == "Kết quả kiểm thử"
    if detailed:
        st.caption("So sánh mô hình trên dữ liệu lịch sử và kiểm tra nguồn của từng thí nghiệm.")
    with st.expander("Cách đọc biểu đồ", expanded=False):
        st.markdown("""
1. **Chọn chỉ tiêu, địa bàn và kỳ hạn.** Với xuất khẩu, kỳ hạn tính theo tháng. Với giá và rủi ro, kỳ hạn tính theo số báo giá.
2. **Đọc các đường trên biểu đồ.** Rê chuột để xem giá trị hoặc chọn tên đường trong chú giải để ẩn, hiện.
3. **Xem bảng sai số và cách kiểm thử** tại mục **Kết quả kiểm thử**.
""")
        st.caption("Để xem dự báo đã phát hành và đang chờ giá thực tế, chọn «Dự báo giá cà phê Robusta» ở thanh bên.")
    default = Path(__file__).resolve().parents[1] / "output" / "ml"
    root = Path(os.environ.get("ROBUSTA_ML_OUTPUT", default))
    scopes = {
        "Rủi ro và biến động": ("Hướng tăng", "Giảm ít nhất 5%", "Độ biến động"),
        "Xuất khẩu cà phê": ("Khối lượng xuất khẩu", "Kim ngạch xuất khẩu"),
    }
    filters = st.container(border=True)
    task = TASKS[filters.selectbox("Chỉ tiêu", scopes.get(page, [label for label in TASKS if TASKS[label] != "price"]))]
    is_price = task == "price"
    delay = None
    offline = root / "ml1_offline_report"
    has_offline = is_price and (offline / "predictions.csv").is_file()
    directory = offline if has_offline else root / ("price_sensitivity" if is_price else "additional_sensitivity")
    is_risk = task in {"direction_up", "downside", "volatility"}
    risk_offline = root / "ml24_offline_report"
    has_risk_offline = is_risk and all((risk_offline / name).is_file()
                                       for name in ("predictions.csv", "metrics.csv"))
    if has_risk_offline:
        directory = risk_offline
    if has_risk_offline and detailed:
        st.caption("ML2/ML4 offline từ cùng dữ liệu BBW với ML1. Giả định khả dụng D+1. Test là đánh giá hồi cứu.")
    elif is_risk and not has_risk_offline:
        st.warning("Đang hiển thị thử nghiệm lịch sử cũ. Chưa tìm thấy kết quả nghiệm thu ML2/ML4 offline.")
    is_export = task in {"quantity_tonnes", "value_usd_thousand"}
    export_offline = root / "ml3_offline_report"
    has_export_offline = is_export and all((export_offline / name).is_file()
                                            for name in ("predictions.csv", "metrics.csv"))
    if has_export_offline:
        directory = export_offline
    if has_export_offline and detailed:
        st.caption("Phân tích theo giả định · Test hồi cứu · ALL_MARKETS. "
                   "Xuất khẩu cà phê tổng hợp của Việt Nam. "
                   "Giả định số liệu khả dụng từ 00:00 đầu tháng M+2 theo giờ Việt Nam.")
        audit_path = export_offline / "availability_audit.csv"
        if audit_path.is_file():
            audit = pd.read_csv(audit_path)
            totals = audit.groupby("horizon_months").scorable.agg(["sum", "size"])
            parts = [f"+{h}: {row['sum']}/{row['size']} mốc" for h, row in totals.iterrows()]
            st.caption("Kiểm toán ngày công bố chỉ chấm được Seasonal Naive trên tập con (" + ", ".join(parts)
                       + "). Chưa đủ mốc có cả đầu vào Ridge và bản thực tế đã xác minh.")
    path = directory / "predictions.csv"
    if not path.is_file():
        st.info(f"Chưa có kết quả thử nghiệm tại {path}.")
        return

    if is_price:
        if has_offline:
            st.caption("ML1 offline từ JSON trong dự án. Tập Test đã được xem trước đây, nên kết quả Test là đánh giá hồi cứu.")
            st.caption("Naive được chọn trên Validation. Ở D+1, Ridge giảm MAE +7 trên Test ở cả bốn tỉnh. "
                       "Thử nghiệm futures/FX thuộc phân tích độ nhạy lịch sử.")
        else:
            st.warning("Đang hiển thị bản xuất lịch sử v1 có giới hạn truy nguồn. Bản này nằm ngoài kết quả chính của báo cáo offline.")
        frame = pd.read_csv(path, parse_dates=["forecast_origin"]).rename(columns={
            "province": "entity", "forecast_origin": "origin",
            "naive": "baseline", "ridge": "candidate",
        })
        delays = sorted(frame.assumed_delay_days.unique())
        delay = filters.selectbox("Độ trễ giả định (ngày)", delays, index=delays.index(1) if has_offline and 1 in delays else 0)
        frame = frame.loc[frame.assumed_delay_days.eq(delay)]
        baseline, candidate = "Giá kỳ gốc", "Ridge"
        unit = "VND/kg"
    else:
        frame = pd.read_csv(path, parse_dates=["origin"])
        frame = frame.loc[frame.target.eq(task)]
        if task in {"direction_up", "downside"}:
            baseline, candidate = "Tần suất lịch sử", "Logistic Regression"
            unit = "Xác suất / nhãn"
        elif task == "volatility":
            baseline, candidate = "Biến động lịch sử", "Ridge"
            unit = "Độ lệch chuẩn log-return"
        else:
            baseline, candidate = "Seasonal Naive", "Ridge"
            unit = "Tấn" if task == "quantity_tonnes" else "Nghìn USD"
    if frame.empty:
        st.info("Chưa có bản ghi cho chỉ tiêu này.")
        return

    area, period = filters.columns(2)
    entity = area.selectbox("Địa bàn", sorted(frame.entity.unique()),
                          format_func=lambda code: PROVINCE_NAMES.get(code, "Việt Nam" if code == "VN" else code))
    frame = frame.loc[frame.entity.eq(entity)]
    horizon = period.selectbox("Kỳ hạn (tháng)" if is_export else "Kỳ hạn",
                           sorted(frame.horizon.unique()))
    frame = frame.loc[frame.horizon.eq(horizon)].sort_values("origin")
    binary = task in {"direction_up", "downside"}
    if binary:
        st.caption("Ví dụ, 30% nghĩa là mô hình ước tính sự kiện có xác suất 30%. Các điểm thực tế ở 0% và 100% biểu thị sự kiện đã không xảy ra hoặc đã xảy ra.")
    elif task == "volatility":
        st.caption("Độ biến động đo mức dao động của giá trong kỳ dự báo. Giá trị cao hơn biểu thị dao động mạnh hơn.")
    elif task in {"quantity_tonnes", "value_usd_thousand"}:
        st.caption("Chuỗi thực tế và dự báo được đặt tại kỳ gốc phát hành. Giá trị trên biểu đồ thuộc tháng mục tiêu sau kỳ gốc theo kỳ hạn đã chọn.")
    else:
        st.caption("Tại mỗi kỳ gốc, đường thực tế biểu thị giá ghi nhận ở kỳ mục tiêu sau +1 hoặc +7 báo giá.")
    if frame.empty:
        st.info("Không có kết quả cho địa bàn và kỳ hạn đang chọn.")
        return
    if is_price and detailed:
        show_price_holdout(frame, baseline, candidate)
    comparison_path = directory / "holdout_comparison.csv"
    if has_risk_offline and detailed:
        show_risk_holdout(directory / "metrics.csv", entity, task,
                          {"baseline": baseline, "candidate": candidate})
    elif has_export_offline and detailed:
        show_export_holdout(directory / "metrics.csv", task, horizon, unit)
    elif detailed and not is_price and comparison_path.is_file():
        comparison = pd.read_csv(comparison_path)
        row = comparison.loc[
            comparison.entity.eq(entity) & comparison.target.eq(task) & comparison.horizon.eq(horizon)
        ]
        if len(row) == 1:
            result = row.iloc[0]
            chosen = baseline if result.validation_choice == "baseline" else candidate
            st.caption(f"Validation chọn {chosen}. Tập giữ lại bắt đầu ngày {result.holdout_start}.")
            left, right = st.columns(2)
            left.metric(f"{result.metric.upper()} baseline", f"{result.holdout_baseline:,.4g}")
            right.metric(f"{result.metric.upper()} mô hình được chọn", f"{result.holdout_selected:,.4g}")
    if not detailed:
        baseline, candidate = "Ước tính tham chiếu", "Ước tính thử nghiệm"
        if task == "downside" and has_risk_offline:
            st.caption("Giai đoạn đánh giá đã qua chưa có sự kiện giảm ít nhất 5%; chưa đánh giá được khả năng phát hiện.")
    st.caption("Phân tích theo giả định M+2 · Số phát sinh tháng của cả Việt Nam."
               if is_export else "Kiểm thử trên dữ liệu lịch sử · Kỳ hạn tính theo số báo giá.")
    chart = frame.rename(columns={"actual": "Thực tế", "baseline": baseline, "candidate": candidate})
    figure = px.line(
        chart, x="origin", y=["Thực tế", baseline, candidate],
        labels={"origin": "Kỳ gốc dự báo", "value": unit, "variable": "Chuỗi"},
        color_discrete_sequence=["#167264", "#946822", "#3866a2"],
        line_dash="variable",
    )
    figure.update_layout(hovermode="x unified", legend_title_text="",
                         legend=dict(orientation="h", y=1.12, x=0), margin=dict(l=8, r=14, t=45, b=8))
    if binary:
        figure.update_yaxes(tickformat=".0%", range=[-0.04, 1.04])
        figure.update_traces(mode="markers", selector={"name": "Thực tế"})
    chart_card(figure, config={"displayModeBar": False})
    if detailed:
        st.download_button("Tải CSV dự báo kiểm thử", frame.to_csv(index=False).encode("utf-8-sig"),
                           file_name=f"{task}_{entity}_h{horizon}.csv", mime="text/csv")
        show_artifact_details(directory, task, entity, horizon, delay)
