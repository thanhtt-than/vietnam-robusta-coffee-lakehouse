"""Daily Naive forecasts from Gold and retrospective model evaluation."""

import hashlib
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from forward_forecasts import PROVINCE_NAMES, load_forward_forecasts, render_forward_totals

TITLE = "Dự báo giá cà phê Robusta"
ZONE = "Asia/Ho_Chi_Minh"
DAY = pd.Timedelta(days=1)
MODELS = {
    "persistence": ("Naive", "#067C68"),
    "ridge": ("Ridge", "#A34F25"),
    "random_forest": ("Random Forest", "#6852AD"),
    "gradient_boosting": ("Histogram Gradient Boosting", "#1C69A0"),
}
ACTUAL = "#243548"
MODEL_NAMES = {key: name for key, (name, _) in MODELS.items()}
DATE_COLUMNS = {
    "prices": ["date"],
    "predictions": ["issue_date", "target_date", "baseline_price_date", "baseline_available"],
    "scores": [],
}
KEY_COLUMNS = {
    "prices": ["province", "date"],
    "predictions": ["split", "province", "issue_date", "target_date", "model"],
    "scores": ["split", "province", "model", "lead_days"],
}
NUMBER_COLUMNS = {
    "prices": ["price"],
    "predictions": ["price", "prediction", "error", "lead_days"],
    "scores": ["rows", "mae", "bias", "rmse", "wape_pct", "lead_days"],
}
CSS = """
<style>
.st-key-gold_forecast [data-testid="stMetric"] {
    border-radius: 0; background: #fff; border: 1px solid #d9e5e2;
    border-top: 3px solid #b8d7d0; padding: .85rem 1rem;
}
.st-key-gold_forecast .st-key-gold_prediction [data-testid="stMetric"] {
    border-top-color: #067c68; background: #f1faf7;
}
.st-key-gold_forecast [data-testid="stVerticalBlockBorderWrapper"] {border-radius: 0}
.st-key-gold_forecast #du-bao-gia-ca-phe-robusta {color: #133a36}
</style>
"""


def fmt(value, decimals=0):
    return f"{value:,.{decimals}f}".translate(str.maketrans(",.", ".,"))


def price_text(value):
    return f"{fmt(value)} đ/kg"


@st.cache_data(show_spinner=False)
def read_csv(path, kind, modified):
    frame = pd.read_csv(path)
    required = set(DATE_COLUMNS[kind] + KEY_COLUMNS[kind] + NUMBER_COLUMNS[kind])
    missing = required - set(frame.columns)
    if missing:
        raise ValueError(f"Thiếu cột {', '.join(sorted(missing))}")
    for name in DATE_COLUMNS[kind]:
        frame[name] = pd.to_datetime(frame[name], format="%Y-%m-%d", errors="raise")
    for name in NUMBER_COLUMNS[kind]:
        frame[name] = pd.to_numeric(frame[name], errors="raise")
    keys = KEY_COLUMNS[kind]
    if (frame.empty or frame[keys + DATE_COLUMNS[kind]].isna().any().any() or frame.duplicated(keys).any()
            or not np.isfinite(frame[NUMBER_COLUMNS[kind]].to_numpy(dtype=float)).all()):
        raise ValueError("Tệp rỗng, có khóa trùng hoặc giá trị không hợp lệ")
    if "price" in frame and not frame.price.gt(0).all():
        raise ValueError("Giá thực phải lớn hơn 0")
    if kind == "predictions":
        if not (frame.target_date - frame.issue_date).dt.days.eq(frame.lead_days).all():
            raise ValueError("Ngày mục tiêu không khớp kỳ hạn ngày lịch")
        if not frame.baseline_available.le(frame.issue_date).all():
            raise ValueError("Có giá tham chiếu mang ngày khả dụng sau ngày lập dự báo")
    return frame


def load_csv(path, kind):
    try:
        return read_csv(path, kind, path.stat().st_mtime_ns)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:
        st.warning(f"Không đọc được {path.name}. {exc}")
        return None


def show_figure(title, fig, key, height=370):
    fig.update_layout(
        template="plotly_white", height=height, font=dict(color=ACTUAL, family="Arial, sans-serif"),
        margin=dict(l=14, r=24, t=15, b=20), hoverlabel=dict(namelength=-1),
        legend=dict(y=1.03, x=0, orientation="h", yanchor="bottom"),
        separators=",.", paper_bgcolor="#ffffff", plot_bgcolor="#ffffff",
    )
    fig.update_xaxes(automargin=True, gridcolor="#e9f0ef")
    fig.update_yaxes(automargin=True, gridcolor="#e9f0ef")
    with st.container(border=True):
        st.markdown(f"**{title}**")
        st.plotly_chart(fig, key=key, width="stretch", theme=None,
                        config={"displaylogo": False, "modeBarButtonsToRemove": ["lasso2d", "select2d"]})


def show_forecast(prices, province, horizon, date_slot):
    st.caption("Naive lấy mức giá mới nhất đã có tại ngày lập dự báo làm mức tham chiếu.")
    if prices is None:
        st.info("Cần prices.csv từ Gold để tính mức dự báo theo ngày. Bạn vẫn có thể xem kết quả kiểm thử bên dưới.")
        return
    history = prices.loc[prices.province.eq(province)].sort_values("date")
    if history.empty:
        st.info("Nguồn giá Gold chưa có bản ghi cho tỉnh đang chọn.")
        return

    first_day = history.date.iloc[0] + DAY
    snapshot_day = history.date.iloc[-1] + DAY
    latest_choice = max(snapshot_day, pd.Timestamp.now(tz=ZONE).normalize().tz_localize(None))
    selected_date = date_slot.date_input("Ngày lập dự báo (giờ Việt Nam)", value=snapshot_day.date(),
                                  min_value=first_day.date(), max_value=latest_choice.date(),
                                  key=f"gold_issue_{province}", format="DD/MM/YYYY")
    issue = pd.Timestamp(selected_date)
    target = issue + horizon * DAY
    available = history.loc[history.date + DAY <= issue]
    quote = available.iloc[-1]
    actual = history.loc[history.date.eq(target), "price"]
    a, b, c = st.columns(3)
    a.metric("Giá gần nhất đã có", price_text(quote.price))
    a.caption(f"Ngày ghi nhận {quote.date:%d/%m/%Y}")
    with b.container(key="gold_prediction"):
        st.metric(f"Dự báo Naive +{horizon} ngày", price_text(quote.price))
        st.caption(f"Ngày mục tiêu {target:%d/%m/%Y}")
    c.metric("Giá thực ngày mục tiêu", price_text(actual.iloc[0]) if not actual.empty else "Chưa có")
    c.caption(f"Lệch {price_text(abs(quote.price - actual.iloc[0]))}" if not actual.empty
              else "Bản xuất Gold chưa có giá ngày này")
    age = (issue - quote.date).days
    st.caption(f"Giá ngày D được dùng từ D+1. Giá đầu vào cách ngày lập {age} ngày lịch. "
               "Mức tham chiếu được tính từ bản xuất Gold đang mở.")


def market_prices(frame, province):
    selected = frame.loc[
        frame["source_family"].eq("bbw_coffee") & frame["quality_status"].eq("PASS")
        & frame["province"].eq(province), ["market_date", "coffee_price_vnd_kg"]
    ].rename(columns={"market_date": "date", "coffee_price_vnd_kg": "price"}).copy()
    selected["date"] = pd.to_datetime(selected.date, errors="raise")
    selected["price"] = pd.to_numeric(selected.price, errors="raise")
    selected = selected.loc[selected.price.gt(0)]
    if selected.date.isna().any() or selected.date.duplicated().any() or not np.isfinite(selected.price).all():
        raise ValueError("Chuỗi giá BBW có ngày trùng, ngày thiếu hoặc giá không hữu hạn.")
    return selected.sort_values("date")


def show_outlook(history, issue, province, source):
    st.subheader("Dự báo từ hôm nay")
    st.caption(f"{PROVINCE_NAMES[province]} · Lập ngày {issue:%d/%m/%Y} theo giờ Việt Nam · Phương pháp Naive")
    available = history.loc[history.date + DAY <= issue].sort_values("date")
    if available.empty:
        st.info("Chưa có giá BBW đạt chuẩn và đủ điều kiện D+1 cho tỉnh này.")
        return
    quote = available.iloc[-1]
    a, b = st.columns(2)
    for card, lead, label in ((a, 1, "Ngày mai"), (b, 7, "Sau 7 ngày")):
        target = issue + lead * DAY
        card.metric(f"{label} · {target:%d/%m/%Y}", price_text(quote.price))
    age = (issue - quote.date).days
    st.caption(f"Giá dùng để tính là {price_text(quote.price)}, ghi nhận ngày {quote.date:%d/%m/%Y}. "
               f"Nguồn: {source}. Giá ngày D được dùng từ D+1.")
    if age > 1:
        st.warning(f"Giá đầu vào cách hôm nay {age} ngày. Kiểm tra ngày báo giá và lần xuất Gold gần nhất.")
    st.caption("Khi bản xuất có giá mới đủ điều kiện, lần tải lại trang sẽ tính lại Naive. Các mô hình học máy chỉ đổi khi chạy lại bước huấn luyện.")
    with st.expander("Xem từng ngày trong 7 ngày tới"):
        st.caption("Naive giữ giá gần nhất cho từng ngày. Hai kỳ hạn đã đánh giá riêng là +1 và +7.")
        st.dataframe(pd.DataFrame({
            "Ngày mục tiêu": [(issue + i * DAY).strftime("%d/%m/%Y") for i in range(1, 8)],
            "Dự báo Naive (đ/kg)": [float(quote.price)] * 7,
        }), hide_index=True, width="stretch")


def show_split_report(run, predictions, horizon, price_path, prices):
    labels = {"train": "Huấn luyện", "validation": "Xác thực", "test": "Kiểm thử"}
    folder = run / f"lead_{horizon}d"
    paired = pd.DataFrame()
    if predictions is not None:
        paired = predictions.drop_duplicates(["split", "province", "target_date"])
    metadata = {}
    try:
        saved = pd.read_csv(folder / "splits_and_coverage.csv", parse_dates=["from_date", "to_date"])
        if set(saved.split) != set(labels) or saved.split.duplicated().any():
            raise ValueError("Thiếu hoặc trùng tập dữ liệu.")
        if not paired.empty:
            # Compare evaluated ML predictions with the saved fit before displaying its train metadata.
            cols = ["split", "province", "target_date", "model", "price", "prediction"]
            keys = cols[:4]
            benchmark_ml = predictions.loc[predictions.model.ne("persistence"), cols]
            original = pd.read_csv(folder / "predictions_test_and_validation.csv", parse_dates=["target_date"])
            check = benchmark_ml.merge(original[cols], on=keys, how="left", validate="one_to_one",
                                       suffixes=("", "_saved"))
            if check.empty or any(not np.allclose(check[col], check[col + "_saved"], rtol=0, atol=1e-6)
                                  for col in ("price", "prediction")):
                raise ValueError("Tệp huấn luyện và bảng đối chứng thuộc các lần chạy khác nhau.")
        metadata = saved.set_index("split").to_dict("index")
    except FileNotFoundError:
        st.caption(f"Muốn xem đủ số liệu huấn luyện, đặt thư mục kết quả {folder.name} trong {run}.")
    except (ValueError, KeyError, OSError) as error:
        st.warning(f"Chưa thể xác minh tệp chia tập. {error}")
    st.caption("Nguồn nhãn giá: BBW, bốn tỉnh Tây Nguyên, bản ghi PASS và giá dương. "
               "Ba mô hình học máy dùng tỉnh, lịch, thời tiết và giá nhiên liệu làm đầu vào.")
    if metadata and prices is not None:
        try:
            record = json.loads((folder / "run.json").read_text(encoding="utf-8"))
            if hashlib.sha256(price_path.read_bytes()).hexdigest() == record["sha256"]["prices.csv"]:
                used = sum(int(part["rows"]) for part in metadata.values())
                st.caption(f"Bản xuất đúng với lần huấn luyện: {len(prices):,} dòng giá, "
                           f"từ {prices.date.min():%d/%m/%Y} đến {prices.date.max():%d/%m/%Y}. "
                           f"Ba tập giữ {used:,} dòng, có {len(prices) - used} dòng nằm trong khoảng hở.")
        except (OSError, KeyError, ValueError):
            pass  # The historical coverage report remains usable without the original export.
    display = []
    for split, label in labels.items():
        data = paired.loc[paired.split.eq(split)] if not paired.empty else paired
        info = metadata.get(split)
        start = info["from_date"] if info else (data.target_date.min() if len(data) else None)
        end = info["to_date"] if info else (data.target_date.max() if len(data) else None)
        display.append({
            "Tập": label, "Ngày mục tiêu đầu": start.strftime("%d/%m/%Y") if pd.notna(start) else "—",
            "Ngày mục tiêu cuối": end.strftime("%d/%m/%Y") if pd.notna(end) else "—",
            "Số dòng tỉnh–ngày của tập": int(info["rows"]) if info else None,
            "Ngày có đối chứng": data.target_date.nunique() if len(data) else None,
            "Dòng có đối chứng": len(data) if len(data) else None,
        })
    table = pd.DataFrame(display).convert_dtypes()
    st.dataframe(table, hide_index=True, width="stretch")
    st.caption("Gộp bốn tỉnh. Một dòng là một tỉnh trong một ngày có giá. Cột đối chứng chỉ đếm mỗi "
               "tỉnh–ngày một lần dù có bốn phương pháp. Dấu trống là chưa có số liệu hoặc không áp dụng.")
    st.caption("Chia theo ngày mục tiêu, xấp xỉ 70% / 15% / 15%. Khi chấm xác thực, mô hình học trên "
               "tập huấn luyện. Khi chấm kiểm thử, mô hình học lại trên huấn luyện và xác thực. "
               "Khoảng hở trước mỗi lần chấm bảo đảm giá dùng làm đáp án đã khả dụng.")
    st.download_button("Tải bảng chia tập", table.to_csv(index=False).encode("utf-8-sig"),
                       f"chia-tap-{horizon}-ngay.csv", mime="text/csv", key="split_download")


def price_traces(rows):
    actual = rows.drop_duplicates("target_date")
    fig = go.Figure()
    fig.add_scatter(x=actual.target_date, y=actual.price, name="Giá thực", mode="lines",
                    line=dict(color=ACTUAL, width=2.6),
                    hovertemplate="Giá thực %{y:,.0f} đ/kg<extra></extra>")
    for model, (name, color) in MODELS.items():
        seq = rows.loc[rows.model.eq(model)]
        if seq.empty:
            continue
        fig.add_scatter(x=seq.target_date, y=seq.prediction, name=name, mode="lines",
                        line=dict(color=color, width=2.5 if model == "persistence" else 1.55,
                                  dash="dash" if model == "persistence" else "solid"),
                        hovertemplate=f"{name} %{{y:,.0f}} đ/kg<extra></extra>")
    fig.update_layout(yaxis_title="đ/kg", hovermode="x unified")
    fig.update_xaxes(tickformat="%d/%m", hoverformat="%d/%m/%Y")
    return fig


def show_scores(scores, province, horizon):
    if scores is None:
        return
    board = scores.loc[scores.split.eq("test") & scores.lead_days.eq(horizon)]
    top = board.loc[board.province.eq("ALL") & board.model.eq("persistence")]
    if not top.empty:
        ref = top.iloc[0]
        st.caption(f"Kiểm thử gộp bốn tỉnh · {int(ref.rows)} lượt · Naive lệch trung bình {price_text(ref.mae)}.")
    one = board.loc[board.province.eq(province) & board.model.isin(MODELS)].sort_values("mae", ascending=False)
    if one.empty:
        st.info("Chưa có bảng điểm cho lựa chọn này.")
        return
    left, right = st.columns(2)
    with left:
        bar = go.Figure(go.Bar(
            x=one.mae, y=one.model.map(MODEL_NAMES), orientation="h",
            marker_color=[MODELS[k][1] for k in one.model],
            text=[fmt(v) for v in one.mae], textposition="auto",
            hovertemplate="%{y}<br>Sai số %{x:,.0f} đ/kg<extra></extra>",
        ))
        bar.update_layout(xaxis_title="đ/kg")
        show_figure(f"Sai số trung bình tại {PROVINCE_NAMES[province]}", bar, "gold_mae_bar", 280)
    with right:
        comparable = board.loc[board.province.isin(PROVINCE_NAMES) & board.model.isin(MODELS)]
        heat = comparable.pivot(index="province", columns="model", values="mae").reindex(
            index=list(PROVINCE_NAMES), columns=list(MODELS))
        chart = go.Figure(go.Heatmap(
            z=heat.to_numpy(), x=[MODEL_NAMES[k] for k in heat.columns],
            y=[PROVINCE_NAMES[k] for k in heat.index],
            colorscale=[[0, "#def3e8"], [.55, "#f5e8ae"], [1, "#db9273"]],
            colorbar=dict(title="đ/kg"), hoverongaps=False,
            hovertemplate="%{y}<br>%{x}<br>Sai số %{z:,.0f} đ/kg<extra></extra>",
        ))
        chart.update_xaxes(ticktext=["Naive", "Ridge", "Random<br>Forest", "Histogram<br>GB"],
                           tickvals=list(MODEL_NAMES.values()))
        chart.update_yaxes(autorange="reversed")
        show_figure("Sai số theo tỉnh và phương pháp", chart, "gold_mae_heat", 280)
    st.caption("Sai số trung bình (MAE) càng nhỏ thì giá dự báo càng gần giá thực trên tập kiểm thử.")
    with st.expander("Xem bảng điểm chi tiết"):
        names = {"model": "Phương pháp", "rows": "Số lượt", "mae": "MAE (đ/kg)",
                 "rmse": "RMSE (đ/kg)", "bias": "Bias (đ/kg)", "wape_pct": "WAPE (%)"}
        table = one.sort_values("mae")[list(names)].copy()
        table["model"] = table.model.map(MODEL_NAMES)
        st.dataframe(table.rename(columns=names).round(2), hide_index=True, width="stretch")


def show_backtest(rows, province):
    if rows is None:
        return
    test = rows.loc[rows.province.eq(province) & rows.split.eq("test")].sort_values("target_date")
    if test.empty:
        st.info("Chưa có lượt kiểm thử cho lựa chọn này.")
        return
    first, last = test.target_date.agg(["min", "max"])
    st.caption(f"Ngày mục tiêu từ {first:%d/%m/%Y} đến {last:%d/%m/%Y} · {test.target_date.nunique()} ngày có giá thực.")
    show_figure("Giá thực và giá dự báo theo ngày", price_traces(test), "gold_lines")

    st.caption("Naive dùng giá vừa quan sát của tỉnh. Ba mô hình học máy trong lần chạy này dùng tỉnh, lịch, thời tiết và nhiên liệu để ước lượng mức giá, nên có thể phản ứng chậm khi mặt bằng giá đổi nhanh.")
    st.caption("Đường dự báo càng gần đường giá thực, sai số ngày đó càng nhỏ. Chọn tên mô hình trong chú giải để ẩn hoặc hiện đường.")
    choices = [key for key in MODELS if key in set(test.model)]
    if not choices:
        return
    model = st.selectbox("Phương pháp để xem sai số", choices, format_func=MODEL_NAMES.get, key="gold_error_model")
    points = test.loc[test.model.eq(model)]
    left, right = st.columns(2)
    with left:
        error = go.Figure(go.Bar(
            x=points.target_date, y=points.error,
            marker_color=np.where(points.error.ge(0), "#B75B33", "#3680AD"),
            hovertemplate="%{x|%d/%m/%Y}<br>%{y:+,.0f} đ/kg<extra></extra>",
        ))
        error.add_hline(y=0, line_color=ACTUAL, line_width=1)
        error.update_xaxes(tickformat="%d/%m")
        error.update_layout(yaxis_title="đ/kg")
        show_figure("Dự báo cao hay thấp hơn giá thực", error, "gold_signed_error", 300)
    with right:
        low = min(points.price.min(), points.prediction.min())
        high = max(points.price.max(), points.prediction.max())
        scatter = go.Figure(go.Scatter(
            x=points.price, y=points.prediction, mode="markers", marker_color=MODELS[model][1],
            marker_opacity=.72, customdata=points.target_date.dt.strftime("%d/%m/%Y"),
            hovertemplate="%{customdata}<br>Thực %{x:,.0f}<br>Dự báo %{y:,.0f} đ/kg<extra></extra>",
        ))
        scatter.add_scatter(x=[low, high], y=[low, high], mode="lines", showlegend=False,
                            line=dict(color=ACTUAL, dash="dot"), hoverinfo="skip")
        scatter.update_yaxes(scaleanchor="x", scaleratio=1)
        scatter.update_layout(xaxis_title="Giá thực (đ/kg)", yaxis_title="Giá dự báo (đ/kg)", showlegend=False)
        show_figure("Mỗi điểm là một ngày kiểm thử", scatter, "gold_actual_vs_forecast", 300)
    st.caption("Cột dương là dự báo cao. Trên biểu đồ điểm, điểm càng gần đường chéo thì giá dự báo càng sát.")
    with st.expander("Xem và tải các lượt kiểm thử"):
        fields = {"target_date": "Ngày mục tiêu", "issue_date": "Ngày lập", "model": "Phương pháp",
                  "price": "Giá thực (đ/kg)", "prediction": "Dự báo (đ/kg)", "error": "Sai số (đ/kg)"}
        detail = test[list(fields)].rename(columns=fields).copy()
        detail["Phương pháp"] = detail["Phương pháp"].map(MODEL_NAMES)
        detail = detail.round({fields[k]: 2 for k in ("price", "prediction", "error")})
        st.dataframe(detail.sort_values("Ngày mục tiêu", ascending=False), hide_index=True,
                     width="stretch", column_config={c: st.column_config.DateColumn(format="DD/MM/YYYY")
                                                    for c in ("Ngày mục tiêu", "Ngày lập")})
        st.download_button("Tải CSV kiểm thử", test.to_csv(index=False).encode("utf-8-sig"),
                           f"robusta-kiem-thu-{province.lower()}.csv", mime="text/csv", key="gold_download")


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
    inputs = Path(os.environ.get("ROBUSTA_GOLD_INPUTS", root / "gold_inputs_final"))
    benchmark = Path(os.environ.get("ROBUSTA_BENCHMARK_DIR", root / "gold_benchmark_01"))

    with st.container(key="gold_forecast"):
        st.markdown(CSS, unsafe_allow_html=True)
        st.header("Dự báo giá thu mua")
        st.caption("Giá thu mua nội địa theo tỉnh · đơn vị đồng/kg · kỳ hạn tính theo ngày lịch")
        province = st.selectbox("Tỉnh", list(PROVINCE_NAMES), format_func=PROVINCE_NAMES.get, key="gold_province")
        prices = load_csv(inputs / "prices.csv", "prices")
        today = pd.Timestamp.now(tz=ZONE).normalize().tz_localize(None)
        history = None
        source = "bản xuất mart Giá – Thời tiết"
        try:
            if read_mart is None:
                raise FileNotFoundError
            history = market_prices(read_mart("mart_coffee_price_weather"), province)
        except FileNotFoundError:
            if prices is not None:
                history = prices.loc[prices.province.eq(province)]
                source = "bản xuất đầu vào ML (prices.csv)"
        except (KeyError, ValueError, OSError) as exc:
            st.warning(f"Chưa đọc được chuỗi giá hiện hành. {exc}")
        if history is not None:
            show_outlook(history, today, province, source)
        else:
            st.info("Cần bản xuất mart Giá – Thời tiết hoặc prices.csv để tính dự báo hôm nay.")

        st.divider()
        st.subheader("Kiểm thử trên dữ liệu lịch sử")
        st.caption("Mỗi điểm là một dự báo cho ngày đã có giá thực. Chọn kỳ hạn để xem cùng một bài kiểm tra cho bốn phương pháp.")
        horizon = st.radio("Kỳ hạn kiểm thử", (1, 7), format_func=lambda h: f"+{h} ngày",
                           horizontal=True, key="gold_horizon")
        scores = load_csv(benchmark / "benchmark_scores.csv", "scores")
        predictions = load_csv(benchmark / f"predictions_{horizon}d.csv", "predictions")
        if predictions is not None:
            predictions = predictions.loc[predictions.lead_days.eq(horizon)]
        with st.expander("Dữ liệu huấn luyện, xác thực và kiểm thử", expanded=True):
            show_split_report(Path(os.environ.get("ROBUSTA_GOLD_RUN", root / "gold_forecast_final")),
                              predictions, horizon, inputs / "prices.csv", prices)
        detail = st.radio("Góc nhìn kiểm thử", ["Giá theo ngày", "So sánh mô hình"], horizontal=True, key="forecast_detail")
        if detail == "Giá theo ngày" and predictions is None:
            st.info(f"Thêm predictions_{horizon}d.csv vào {benchmark} để xem đường giá và sai số.")
        elif detail == "Giá theo ngày":
            show_backtest(predictions, province)
        elif scores is None:
            st.info(f"Thêm benchmark_scores.csv vào {benchmark} để xem bảng so sánh.")
        else:
            show_scores(scores, province, horizon)
        with st.expander("Tra cứu dự báo Naive theo ngày lập trong bản xuất ML"):
            show_forecast(prices, province, horizon, st.container())
        show_legacy_ledger(root, province, horizon)
