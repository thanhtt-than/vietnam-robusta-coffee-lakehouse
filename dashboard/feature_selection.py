"""Why the forecast uses domestic and London prices only (src/ml/feature_ablation.py)."""

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard_layout import chart_card, page_header, vn_number
from factor_forecast import ML_ROOT

TITLE = "Lựa chọn đặc trưng"
SETS = {"domestic": "Chỉ giá nội địa", "base": "Nội địa + London (đang dùng)",
        "base+weather": "+ Thời tiết", "base+fuel": "+ Xăng dầu"}
MODELS = {"ridge_ecm": "Ridge‑ECM", "xgboost": "XGBoost"}
FEATURES = {
    "dom_r1": "Biến động nội địa 1 phiên", "dom_r1_prev": "Biến động nội địa phiên trước",
    "dom_r5": "Biến động nội địa 5 phiên", "dom_r20": "Biến động nội địa 20 phiên",
    "dom_vol20": "Độ biến động nội địa 20 phiên", "lon_r1": "Biến động London 1 phiên",
    "lon_r1_prev": "Biến động London phiên trước", "lon_r5": "Biến động London 5 phiên",
    "lon_r20": "Biến động London 20 phiên", "basis_dev": "Lệch chênh nội địa – London",
    "rain30_anom": "Mưa 30 ngày so với bình thường", "rain90_anom": "Mưa 90 ngày so với bình thường",
    "temp7_anom": "Nhiệt độ 7 ngày so với bình thường",
    "diesel_r30": "Giá dầu diesel, thay đổi 30 ngày", "ron92_r30": "Giá xăng RON92, thay đổi 30 ngày",
}
HORIZONS = {1: "Phiên kế tiếp", 7: "Sau 7 phiên"}


def pct(value, digits=1):
    return "—" if pd.isna(value) else vn_number(value, digits) + "%"


def p_text(p):
    return "—" if pd.isna(p) else "< 0,001" if p < 0.001 else vn_number(p, 3)


def p_eq(p):
    return "p " + p_text(p) if p_text(p).startswith("<") else "p = " + p_text(p)


def change(v):
    return ("giảm sai số " if v > 0 else "tăng sai số ") + pct(abs(v), 2 if abs(v) < 0.1 else 1)


def effect(row):
    """'<change>, p = x' plus whether that change is statistically meaningful."""
    sig = "có ý nghĩa thống kê" if row.dm_p_vs_base < 0.05 else "không có ý nghĩa thống kê"
    return f"{change(row.vs_base_pct)} ({p_eq(row.dm_p_vs_base)}, {sig})"


def verdict(row):
    if row.feature_set == "base":
        return "Mốc so sánh"
    if pd.isna(row.dm_p_vs_base) or row.dm_p_vs_base >= 0.05:
        return "Không khác biệt có ý nghĩa"
    return "Tốt hơn có ý nghĩa" if row.vs_base_pct > 0 else "Kém hơn có ý nghĩa"


def render_information_criteria():
    """AIC/BIC of base vs base + one series (src/ml/feature_aic.py)."""
    st.subheader("Tiêu chí thông tin AIC và BIC")
    try:
        ic = pd.read_csv(ML_ROOT / "feature_aic" / "summary.csv")
    except OSError:
        st.info("Chưa có kết quả AIC/BIC. Chạy `python -m src.ml.feature_aic --inputs <thư mục export_inputs> "
                "--fuel-csv output/fuel/petrolimex_fuel_prices.csv`.")
        return
    st.markdown("Mỗi chuỗi được thêm vào một mô hình hồi quy chỉ dùng biến động giá nội địa các phiên trước. "
                "**ΔAIC, ΔBIC âm** nghĩa là chuỗi đó giải thích thêm được biến động giá, đủ bù cho số tham số "
                "phải thêm; dương nghĩa là chỉ làm mô hình phức tạp hơn. BIC phạt tham số nặng hơn AIC nên khắt khe hơn.")
    st.dataframe(pd.DataFrame({
        "Chuỗi": ic.series, "Kỳ hạn": ic.horizon.map(HORIZONS), "Số dòng": ic.rows.map(vn_number),
        "Số phiên trễ (theo AIC)": ic.lags_aic, "ΔAIC": ic.d_aic.map(lambda v: vn_number(v, 1)),
        "ΔBIC": ic.d_bic.map(lambda v: vn_number(v, 1)), "Kết luận": ic.verdict}), hide_index=True, height=36 * (len(ic) + 1) + 3)
    useful = lambda h: ", ".join(ic[(ic.horizon == h) & (ic.d_bic < -2)].series) or "không chuỗi nào"  # noqa: E731
    st.caption(f"Theo BIC, chuỗi có ích ở phiên kế tiếp: {useful(1)}; sau 7 phiên: {useful(7)}. "
               "Mức đọc: ΔBIC dưới −2 là có bằng chứng, dưới −10 là rất mạnh. Kỳ hạn 7 phiên chỉ lấy mỗi 7 phiên "
               "một dòng để các khoảng 7 phiên không chồng nhau. AIC và BIC đo độ khớp trên dữ liệu 2020–2025; "
               "khả năng dự báo năm sau được kiểm tra ở phần kiểm tra cuốn chiếu bên dưới.")


def render_feature_selection():
    page_header(TITLE, "Kiểm tra xem thời tiết và giá xăng dầu có giúp dự báo giá tốt hơn không, "
                       "bằng cùng mô hình và cùng quy trình kiểm tra cuốn chiếu như trang dự báo.")
    base = ML_ROOT / "feature_ablation"
    try:
        results = pd.read_csv(base / "results.csv")
        by_fold = pd.read_csv(base / "results_by_fold.csv")
        corr = pd.read_csv(base / "correlations.csv")
        cov = pd.read_csv(base / "coverage.csv")
    except OSError:
        st.info("Chưa có kết quả. Chạy `python -m src.ml.feature_ablation --inputs <thư mục export_inputs> "
                "--fuel-csv output/fuel/petrolimex_fuel_prices.csv`.")
        return
    # base and domestic come from the weather run; the fuel run repeats base on the same rows
    summary = results[(results.experiment == "weather_yearly") | (results.feature_set == "base+fuel")]
    get = lambda h, m, s: summary.query("horizon == @h and model == @m and feature_set == @s").iloc[0]  # noqa: E731

    st.subheader("Kết luận")
    ridge = {s: get(1, "ridge_ecm", s) for s in SETS}
    better = [s for s in SETS if s != "base" and ridge[s].vs_base_pct > 0 and ridge[s].dm_p_vs_base < 0.05]
    st.markdown(
        f"Với Ridge‑ECM, mô hình đang dùng, sai số trung bình dự báo phiên kế tiếp giai đoạn 2023–2026 là "
        f"**{vn_number(ridge['base'].mae)} đ/kg** với bộ đặc trưng hiện tại. "
        + ("**Không bộ nào có thêm thời tiết hoặc xăng dầu tốt hơn có ý nghĩa thống kê**: bỏ hai nhóm này thì "
           "dự báo bằng hoặc tốt hơn." if not better else
           "Có bộ tốt hơn có ý nghĩa thống kê: " + ", ".join(SETS[s] for s in better) + ".")
        + "\n\n"
        f"- **Giữ giá London.** Bỏ London: {effect(ridge['domestic'])}. Đây là nguồn thông tin chính của dự báo.\n"
        f"- **Không dùng thời tiết.** Thêm thời tiết: Ridge‑ECM {effect(ridge['base+weather'])} ở phiên kế tiếp, "
        f"{effect(get(7, 'ridge_ecm', 'base+weather'))} sau 7 phiên.\n"
        f"- **Không dùng xăng dầu.** Thêm xăng dầu: Ridge‑ECM {effect(ridge['base+fuel'])} ở phiên kế tiếp, "
        f"{effect(get(7, 'ridge_ecm', 'base+fuel'))} sau 7 phiên; XGBoost {effect(get(1, 'xgboost', 'base+fuel'))}.\n\n"
        "Thêm một nguồn chỉ đáng khi nó làm sai số giảm có ý nghĩa. Thời tiết và xăng dầu không đạt điều đó, "
        "trong khi phải duy trì thêm bộ thu thập (giá xăng dầu còn phải đọc từ ảnh), nên mô hình bỏ qua cả hai.")

    s = summary[summary.model == "ridge_ecm"]
    fig = px.bar(s.assign(set=s.feature_set.map(SETS), h=s.horizon.map(HORIZONS)), x="set", y="mae", color="set",
                 facet_col="h", facet_col_spacing=.09, category_orders={"set": list(SETS.values())}, text_auto=",.0f",
                 labels={"set": "", "mae": "MAE (đ/kg)", "h": ""},
                 title="Ridge‑ECM: sai số trung bình 2023–2026 theo bộ đặc trưng (thấp hơn là tốt hơn)")
    fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
    fig.update_yaxes(matches=None, showticklabels=True)
    fig.update_xaxes(tickangle=0, tickvals=list(SETS.values()),
                     ticktext=[v.replace(" + ", " +<br>").replace(" (", "<br>(") for v in SETS.values()])
    fig.update_layout(showlegend=False)
    chart_card(fig, key="feature_summary")

    st.subheader("Dữ liệu ứng viên")
    st.dataframe(pd.DataFrame({
        "Nguồn": cov.source, "Từ ngày": pd.to_datetime(cov["from"]).dt.strftime("%d/%m/%Y"),
        "Đến ngày": pd.to_datetime(cov["to"]).dt.strftime("%d/%m/%Y"), "Số dòng": cov.rows.map(vn_number),
        "Phiên giá có dữ liệu": cov.match_pct.map(pct)}), hide_index=True)
    st.caption("Thời tiết có đủ từng ngày từ năm 2000 cho cả bốn tỉnh. Giá xăng dầu là giá bán lẻ Vùng 1 của "
               "Petrolimex, đọc từ các thông cáo điều chỉnh giá từ 2019 (khớp 100% với BBW trên các ngày trùng nhau). "
               "Mọi giá trị thời tiết và xăng dầu lấy đến ngày trước phiên báo giá, để không dùng thông tin chưa có.")

    st.subheader("Tương quan với biến động giá sau đó")
    c = corr.assign(feature_name=corr.feature.map(FEATURES), horizon_name=corr.horizon.map(HORIZONS))
    fig = px.bar(c, x="corr", y="feature_name", color="group", facet_col="horizon_name", orientation="h",
                 labels={"corr": "Hệ số tương quan", "feature_name": "", "group": "Nhóm", "horizon_name": ""},
                 title="Tương quan của từng đặc trưng với biến động giá nội địa, dữ liệu 2020–2025")
    fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
    fig.update_layout(height=520)
    chart_card(fig, key="feature_corr")
    top = lambda g: corr[corr.group == g].loc[lambda d: d["corr"].abs().idxmax()]  # noqa: E731
    lon, wea, fue = top("London"), top("Thời tiết"), top("Xăng dầu")
    st.caption(f"{FEATURES[lon.feature]} có tương quan {vn_number(lon['corr'], 2)} với biến động giá nội địa "
               f"{HORIZONS[lon.horizon].lower()}, cao hơn hẳn mọi đặc trưng khác. Tương quan lớn nhất của thời tiết "
               f"chỉ là {vn_number(wea['corr'], 2)} ({FEATURES[wea.feature].lower()}, {HORIZONS[wea.horizon].lower()}), "
               f"của xăng dầu là {vn_number(fue['corr'], 2)}. Tương quan chỉ là bước sàng lọc; "
               "kết luận dựa vào kiểm tra cuốn chiếu.")

    render_information_criteria()

    st.subheader("Chi tiết kiểm tra cuốn chiếu")
    for exp, title in [("weather_yearly", "Thời tiết · kiểm tra theo năm 2023–2026"),
                       ("fuel_yearly", "Xăng dầu · kiểm tra theo năm 2023–2026")]:
        r = results[results.experiment == exp]
        st.markdown(f"**{title}**")
        st.dataframe(pd.DataFrame({
            "Kỳ hạn": r.horizon.map(HORIZONS), "Mô hình": r.model.map(MODELS),
            "Bộ đặc trưng": r.feature_set.map(SETS), "Số lượt dự báo": r.rows.map(vn_number),
            "MAE (đ/kg)": r.mae.map(vn_number), "So với bộ đang dùng": r.vs_base_pct.map(pct),
            "p": r.dm_p_vs_base.map(p_text), "Kết luận": r.apply(verdict, axis=1),
        }), hide_index=True)
    st.caption("Mỗi năm, mô hình được huấn luyện lại trên dữ liệu trước năm đó rồi dự báo cả năm. "
               "p là kiểm định Diebold–Mariano so với bộ đang dùng; p < 0,05 nghĩa là khác biệt khó do ngẫu nhiên.")

    f = by_fold[(by_fold.model == "ridge_ecm") & ((by_fold.experiment == "weather_yearly") | (by_fold.feature_set == "base+fuel"))
                & (by_fold.feature_set != "domestic")]
    fig = px.bar(f.assign(set=f.feature_set.map(SETS), h=f.horizon.map(HORIZONS)), x="fold", y="mae",
                 color="set", barmode="group", facet_col="h", facet_col_spacing=.09, category_orders={"set": list(SETS.values())[1:]},
                 labels={"fold": "Năm kiểm tra", "mae": "MAE (đ/kg)", "set": "", "h": ""},
                 title="Ridge‑ECM: sai số theo từng năm")
    fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
    fig.update_yaxes(matches=None, showticklabels=True)
    chart_card(fig, key="feature_folds")
    st.caption(f"Không vẽ bộ Chỉ giá nội địa để giữ thang đo; sai số của bộ đó cao hơn "
               f"{pct(-ridge['domestic'].vs_base_pct)} ở phiên kế tiếp.")
