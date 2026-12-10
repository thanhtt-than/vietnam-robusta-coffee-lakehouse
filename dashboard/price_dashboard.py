"""One page for issued domestic Robusta forecasts and offline evaluation."""

import json
import os
import re
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from dashboard_layout import page_header, chart_card
from forward_forecasts import PROVINCE_NAMES, load_forward_forecasts, render_forward_totals

TITLE = "Dự báo giá cà phê Robusta"
HORIZONS = {1: "Báo giá tiếp theo (+1)", 7: "Sau 7 kỳ báo giá (+7)"}
MODEL_NAMES = {"naive": "Naive — giá quan sát gần nhất", "ridge": "Ridge Regression", "lightgbm": "LightGBM Regressor"}
MISSING_TARGET = "Chưa xác định ngày đích"
ZONE = "Asia/Ho_Chi_Minh"


def fmt(value, decimals=0):
    if pd.isna(value):
        return "—"
    return f"{value:,.{decimals}f}".translate(str.maketrans(",.", ".,"))


def load_run(output):
    base = output / "robusta_price_runs"
    try:
        run_id = (base / "latest.txt").read_text(encoding="utf-8").strip()
        if not re.fullmatch(r"[0-9]{8}T[0-9]{6}-[0-9a-f]{8}", run_id):
            return None
        run = base / run_id
        if not all((run / name).is_file() for name in ("input_manifest.csv", "dataset.csv", "predictions.csv", "validation_grid.csv")):
            return None
        meta = json.loads((run / "run.json").read_text(encoding="utf-8"))
        metrics = pd.read_csv(run / "metrics.csv")
        columns = {"run_id", "province_code", "horizon", "split", "model", "rows", "mae", "rmse",
                   "common_rows", "improvement_pct"}
        if (meta["run_id"] != run_id or not columns.issubset(metrics.columns)
                or not metrics.run_id.eq(run_id).all() or metrics.empty):
            return None
        return meta, metrics, run
    except (OSError, ValueError, KeyError, AttributeError):
        return None


def observations(frame):
    # The active forward ledger is issued by the Naive writer.
    inputs = frame[["observation_date", "input_seen_at_utc", "predicted_vnd_kg"]].set_axis(
        ["date", "seen", "price"], axis=1)
    actual = frame.dropna(subset=["target_date", "actual_vnd_kg", "scored_at_utc"])[
        ["target_date", "actual_seen_at_utc", "actual_vnd_kg"]
    ].set_axis(["date", "seen", "price"], axis=1)
    rows = pd.concat([inputs, actual], ignore_index=True)
    rows["seen"] = pd.to_datetime(rows.seen, format="ISO8601", errors="coerce", utc=True).dt.tz_convert(ZONE)
    rows["date"] = pd.to_datetime(rows.date)
    return rows.sort_values("seen", kind="stable", na_position="first").drop_duplicates("date", keep="last").sort_values("date")


def show_chart(quotes, archive, issued, province):
    st.subheader("Giá quan sát và điểm dự báo")
    fig = go.Figure()
    for data, name, color in ((archive, "Quan sát BBW lưu trữ", "#376984"), (quotes, "Quan sát trong sổ BBW", "#167264")):
        if not data.empty:
            fig.add_scatter(x=data.date, y=data.price, name=name, mode="lines+markers",
                            marker_size=5, line_color=color,
                            hovertemplate=f"{province} · %{{x|%d/%m/%Y}}<br>%{{y:,.0f}} đ/kg<extra>{name}</extra>")
    points = issued.dropna(subset=["target_date"]).drop_duplicates("target_date")
    if not points.empty:
        fig.add_scatter(x=pd.to_datetime(points.target_date), y=points.predicted_vnd_kg, name="Dự báo đã phát hành",
                        mode="markers", marker=dict(symbol="diamond-open", size=13, color="#a85a24", line_width=2),
                        hovertemplate=f"{province} · %{{x|%d/%m/%Y}}<br>%{{y:,.0f}} đ/kg<extra>Naive</extra>")
    if fig.data:
        fig.update_layout(height=360, yaxis_title="đ/kg", xaxis_title="Ngày quan sát hoặc ngày đích",
                          legend=dict(orientation="h", x=0, y=1.18), margin=dict(l=8, r=12, t=48, b=8))
        chart_card(fig, config={"displayModeBar": False})
        st.caption("Nếu trùng ngày đích, biểu đồ lấy bản phát hành mới nhất. Bản chưa xác định đích có trong lịch sử.")
    else:
        st.info("Chưa có chuỗi giá cho bộ lọc này.")


def show_history(rows, province, horizon):
    st.subheader("Lịch sử và đối chiếu")
    st.caption(f"Phạm vi: {province} · {HORIZONS[horizon]}")
    if rows.empty:
        st.info("Chưa có lịch sử dự báo đã phát hành cho lựa chọn này.")
        return
    render_forward_totals(rows)
    history = rows.assign(
        Tỉnh=province, Kỳ_hạn=f"+{horizon}", Mô_hình=MODEL_NAMES["naive"],
        Phát_hành=rows.issue_vn.dt.strftime("%d/%m/%Y %H:%M:%S"),
        Ngày_đầu_vào=rows.observation_date, Ngày_đích=rows.target_date.fillna(MISSING_TARGET),
        Dự_báo=rows.predicted_vnd_kg, Thực_tế=rows.actual_vnd_kg,
        Sai_số=(rows.predicted_vnd_kg - rows.actual_vnd_kg).abs().where(rows.scored_at_utc.notna()),
        Trạng_thái=rows.scored_at_utc.notna().map({True: "Đã đối chiếu", False: "Chờ giá thực tế"}),
    )
    columns = ["Tỉnh", "Kỳ_hạn", "Phát_hành", "Ngày_đầu_vào", "Ngày_đích", "Mô_hình", "Dự_báo", "Thực_tế", "Sai_số", "Trạng_thái"]
    history = history[columns].rename(columns={key:key.replace("_"," ") for key in columns})
    history = history.rename(columns={"Dự báo":"Dự báo (đ/kg)","Thực tế":"Thực tế (đ/kg)","Sai số":"Sai số tuyệt đối (đ/kg)"})
    st.dataframe(history, hide_index=True)
    st.download_button("Tải CSV lịch sử", history.to_csv(index=False).encode("utf-8-sig"), file_name="lich-su-du-bao-robusta.csv")


def show_model_charts(run_path, run_id, province, horizon):
    st.subheader("Đường dự báo và tương quan")
    split = st.selectbox("Tập dữ liệu biểu đồ", ["test", "validation"],
                         format_func={"test": "Test hồi cứu", "validation": "Validation"}.get)
    try:
        predictions = pd.read_csv(run_path / "predictions.csv", parse_dates=["target_date", "forecast_origin"])
        if not predictions.run_id.eq(run_id).all():
            raise ValueError("Mã lần chạy không khớp")
        sample = predictions.loc[predictions.province_code.eq(province) & predictions.horizon.eq(horizon)
                                 & predictions.split.eq(split)]
        keys = ["series_code", "forecast_origin", "target_date"]
        if sample.duplicated([*keys, "model"]).any() or sample.groupby(keys).actual.nunique().gt(1).any():
            raise ValueError("Trùng dự báo hoặc giá thực tế không nhất quán")
        models = list(MODEL_NAMES)
        wide = sample.pivot(index=keys, columns="model", values="prediction").reindex(columns=models)
        actual = sample.groupby(keys).actual.first().rename("actual")
        wide = wide.join(actual).dropna().reset_index().sort_values("target_date")
    except (OSError, ValueError, KeyError) as exc:
        st.warning(f"Chưa thể vẽ biểu đồ đối chiếu từng dòng: {exc}")
        return
    if wide.empty:
        st.info("Chưa có mốc chấm chung cho ba mô hình ở lựa chọn này.")
        return

    names = {"actual": "Giá thực tế", "naive": "Naive", "ridge": "Ridge", "lightgbm": "LightGBM"}
    colors = ["#222b35", "#167264", "#3866a2", "#a46119"]
    dashes = ["solid", "dash", "dot", "dashdot"]
    st.caption(f"{PROVINCE_NAMES[province]} · +{horizon} kỳ báo giá · {len(wide)} mốc chấm chung. "
               "Biểu đồ dùng dự báo thực nghiệm đã lưu.")
    trend = go.Figure()
    for (key, name), color, dash in zip(names.items(), colors, dashes):
        trend.add_scatter(x=wide.target_date, y=wide[key], name=name, mode="lines",
                          line=dict(color=color, dash=dash, width=2.6 if key == "actual" else 1.7),
                          hovertemplate="%{y:,.0f} đ/kg")
    trend.update_layout(title="Giá thực tế và ba đường dự báo", xaxis_title="Ngày đích", yaxis_title="đ/kg",
                        hovermode="x unified", legend=dict(orientation="h", y=1.14), height=350)
    chart_card(trend, config={"displayModeBar": False})

    long = wide.melt(id_vars=["actual", "target_date"], value_vars=models, var_name="model", value_name="prediction")
    long["Mô hình"] = long.model.map(names)
    color_map = {names[key]: color for key, color in zip(models, colors[1:])}
    lo = wide[[*models, "actual"]].min().min()
    hi = wide[[*models, "actual"]].max().max()

    left, right = st.columns(2)
    with left:
        scatter = px.scatter(long, x="actual", y="prediction", color="Mô hình", color_discrete_map=color_map,
                             hover_data=["target_date"], title="Giá thực tế và giá dự báo theo từng mốc",
                             labels={"actual": "Thực tế (đ/kg)", "prediction": "Dự báo (đ/kg)", "target_date": "Ngày đích"})
        scatter.add_shape(type="line", x0=lo, x1=hi, y0=lo, y1=hi, line=dict(dash="dash", color="#71717a"))
        scatter.update_yaxes(scaleanchor="x", scaleratio=1)
        chart_card(scatter)
        st.caption("Điểm càng gần đường chéo thì dự báo càng sát giá thực tế.")
    with right:
        corr = wide[list(names)].rename(columns=names).corr()
        heatmap = px.imshow(corr, zmin=-1, zmax=1, color_continuous_scale="RdBu", aspect="auto",
                            text_auto=".2f", title="Tương quan Pearson giữa các đường giá")
        heatmap.update_layout(coloraxis_colorbar=dict(title="r"))
        chart_card(heatmap)
        st.caption("Tương quan cao cho thấy các đường cùng biến động. Dùng MAE để đọc độ lệch về mức giá.")

    long["error"] = long.prediction - long.actual
    errors = px.box(long, x="Mô hình", y="error", color="Mô hình", color_discrete_map=color_map, points="outliers",
                    title="Phân bố sai số dự báo", labels={"error": "Dự báo trừ thực tế (đ/kg)"})
    errors.add_hline(y=0, line_dash="dash", line_color="#71717a")
    errors.update_layout(showlegend=False, height=310)
    chart_card(errors)
    st.caption("Sai số dương là dự báo cao hơn thực tế. Sai số âm là dự báo thấp hơn thực tế.")


def show_evaluation(run, province, horizon):
    st.subheader("So sánh mô hình")
    if run is None:
        st.info("Chưa có lần thực nghiệm hoàn chỉnh. Dự báo đã phát hành vẫn đọc từ sổ BBW.")
        return
    meta, metrics, run_path = run
    st.caption("Kết quả trên dữ liệu lịch sử · Test hồi cứu · Mô hình được chọn bằng MAE Validation gộp bốn tỉnh.")
    scope = st.radio("Phạm vi bảng điểm", ["Toàn bộ tỉnh", "Tỉnh đang chọn"], horizontal=True)
    selected = metrics.loc[metrics.province_code.eq("ALL" if scope == "Toàn bộ tỉnh" else province)
                           & metrics.horizon.eq(horizon)]
    if selected.empty:
        st.info("Chưa có kết quả cho phạm vi này.")
        return
    winner = next(row["model"] for row in meta["selections"] if row["horizon"] == horizon)
    val = selected.loc[selected.split.eq("validation")].set_index("model")
    test = selected.loc[selected.split.eq("test")].set_index("model")
    rows = []
    for key, name in MODEL_NAMES.items():
        if key not in val.index or key not in test.index:
            rows.append({"Mô hình": name, "Lựa chọn": "Thiếu kết quả chấm cho phạm vi này"})
            continue
        a, b = val.loc[key], test.loc[key]
        rows.append({"Mô hình":name, "MAE Validation":a.mae, "MAE Test":b.mae, "RMSE Test":b.rmse,
                     "Mẫu Validation":a.rows, "Mẫu Test":b.rows,
                     "Cải thiện Test": f"{fmt(b.improvement_pct,2)}%" if pd.notna(b.improvement_pct) else "Không xác định",
                     "Lựa chọn":"Chọn theo Validation gộp" if key == winner else "Đã đánh giá"})
    table = pd.DataFrame(rows)
    st.dataframe(table, hide_index=True, column_config={
        metric: st.column_config.NumberColumn(metric, format="localized")
        for metric in ("MAE Validation", "MAE Test", "RMSE Test")})
    if "MAE Test" in table and table["MAE Test"].notna().all() and test.common_rows.nunique()==1:
        chart_card(px.bar(table, x="Mô hình", y="MAE Test", color="Mô hình",
                          labels={"MAE Test":"MAE Test (đ/kg)"}, color_discrete_sequence=["#167264","#406fa1","#a46119"])
                   .update_layout(showlegend=False,height=280))
    st.caption("MAE là mức lệch tuyệt đối trung bình giữa giá dự báo và giá thực tế. Thấp hơn là tốt hơn.")
    show_model_charts(run_path, meta["run_id"], province, horizon)
    for decision in meta["selections"]:
        h = decision["horizon"]
        slice_ = metrics.loc[metrics.province_code.eq("ALL") & metrics.horizon.eq(h)]
        reference = slice_.loc[slice_.split.eq("validation")].set_index("model")
        best_test = slice_.loc[slice_.split.eq("test")].sort_values("mae").iloc[0]
        model = decision["model"]
        delta = reference.loc["naive","mae"] - reference.loc[model,"mae"]
        text = (f"**+{h}: {MODEL_NAMES[model]}** · MAE Validation {fmt(decision['validation_mae'],2)} đ/kg. "
                f"MAE thấp nhất trên Validation gộp, chênh {fmt(delta,2)} đ/kg so với Naive. "
                f"MAE Test thấp nhất: {MODEL_NAMES[best_test.model]} ({fmt(best_test.mae,2)} đ/kg).")
        st.markdown(text)


def render_price_dashboard():
    page_header(TITLE, "Giá nội địa theo tỉnh · đ/kg")
    root = Path(os.environ.get("ROBUSTA_ML_OUTPUT", Path(__file__).resolve().parents[1] / "output/ml"))
    with st.container(key="bbw_home"):
        left, right = st.container(border=True).columns(2)
        province = left.selectbox("Tỉnh", list(PROVINCE_NAMES), format_func=PROVINCE_NAMES.get)
        horizon = right.selectbox("Kỳ hạn", list(HORIZONS), format_func=HORIZONS.get)
        st.caption("Kỳ hạn tính theo số lần ghi nhận của cùng chuỗi giá BBW.")
        run = load_run(root)
        ledger = load_forward_forecasts()
        empty = pd.DataFrame(columns=["target_date"])
        issued, quotes = empty, pd.DataFrame(columns=["date","price","seen"])
        archive = quotes.copy()
        if run is not None and (run[2] / "dataset.csv").is_file():
            history = pd.read_csv(run[2] / "dataset.csv", usecols=["province_code","observation_date","price_vnd_kg"],
                                  parse_dates=["observation_date"])
            archive = history.loc[history.province_code.eq(province)].tail(90).rename(
                columns={"observation_date":"date","price_vnd_kg":"price"})
        if ledger is not None:
            province_rows = ledger.loc[ledger.province.eq(province)]
            if not province_rows.empty:
                quotes = observations(province_rows)
                issued = province_rows.loc[province_rows.horizon.eq(horizon)].copy()
                issued["issue_vn"] = pd.to_datetime(issued.issued_at_utc, format="ISO8601", utc=True).dt.tz_convert(ZONE)
                issued = issued.sort_values("issue_vn", ascending=False)
        latest = pd.concat([archive, quotes], ignore_index=True).sort_values("date", kind="stable")
        cards = st.columns(3)
        if latest.empty:
            cards[0].metric("Giá quan sát gần nhất", "—")
        else:
            quote = latest.iloc[-1]
            cards[0].metric("Giá quan sát gần nhất", f"{fmt(quote.price)} đ/kg")
            seen = quote.get("seen")
            timestamp = f" · Hệ thống ghi nhận {seen:%d/%m/%Y %H:%M} (giờ Việt Nam)" if pd.notna(seen) else ""
            cards[0].caption(f"BBW · Ngày giá {quote.date:%d/%m/%Y}{timestamp}")
        if issued.empty:
            cards[1].metric("Dự báo đã phát hành", "—")
            cards[2].metric("Đối chiếu", "Chưa có dự báo")
        else:
            row = issued.iloc[0]
            cards[1].metric("Dự báo mới nhất", f"{fmt(row.predicted_vnd_kg)} đ/kg")
            cards[1].caption(MODEL_NAMES["naive"])
            scored = pd.notna(row.scored_at_utc)
            cards[2].metric("Giá thực tế kỳ đích", f"{fmt(row.actual_vnd_kg)} đ/kg" if scored else "—")
            cards[2].caption(f"Đã đối chiếu · Sai số {fmt(abs(row.predicted_vnd_kg-row.actual_vnd_kg))} đ/kg"
                             if scored else "Chờ giá thực tế")
            target = pd.Timestamp(row.target_date).strftime("%d/%m/%Y") if pd.notna(row.target_date) else MISSING_TARGET
            st.caption(f"Đã phát hành {row.issue_vn:%d/%m/%Y %H:%M:%S} (giờ Việt Nam) · {target} · Chưa có khoảng dự báo.")
        show_chart(quotes, archive, issued, PROVINCE_NAMES[province])
        show_history(issued, PROVINCE_NAMES[province], horizon)
        show_evaluation(run, province, horizon)
        st.subheader("Nguồn dữ liệu và lần chạy")
        st.caption("Giá vận hành và đối chiếu: SQLite BBW, đọc ở chế độ chỉ đọc.")
        if run:
            meta = run[0]
            st.write(f"{meta['source']} · {len(meta['provinces'])} tỉnh · {meta['verified_date_min']} đến {meta['verified_date_max']}.")
            st.write(f"Mốc báo cáo {meta['report_as_of_vn']} · Chạy {meta['run_at_vn']} · Run ID `{meta['run_id']}`.")
            with st.expander("Phương pháp, mốc chia tập và kiểm tra nguồn"):
                st.write(f"{meta['availability']}. Train trước {meta['validation_start']}, Test từ {meta['test_start']}. "
                         "Nhãn phải khả dụng trước ngày fit. Mỗi mô hình học riêng theo tỉnh với cấu hình chung theo kỳ hạn.")
                st.write(f"{meta['source_rows']} dòng nguồn, {meta['clean_rows']} dòng sạch, "
                         f"loại {meta['exact_duplicates']} dòng lặp và {meta['conflicting_keys']} khóa giá mâu thuẫn, "
                         f"{meta['excluded_by_source_filter']} dòng ngoài bộ lọc.")
                st.write("MAE và RMSE tính bằng đ/kg. Sai lệch có dấu là dự báo trừ thực tế. "
                         "Cải thiện tính trên cùng tập chấm so với Naive.")
                st.json(meta["selections"], expanded=False)
