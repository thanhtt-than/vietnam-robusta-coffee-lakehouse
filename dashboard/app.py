"""Vietnam Robusta Coffee Lakehouse — Streamlit Dashboard.

Reads local Parquet exports written by dashboard/export_marts.py.
Does not modify Iceberg, Nessie, or MinIO.
"""
from __future__ import annotations

import os
from pathlib import Path
import pandas as pd
import plotly.express as px

import streamlit as st

from dashboard_layout import CHERRY, DISPLAY, LABELS, LEAF, chart_card, load_style, market_strip, page_header, vn_number
from factor_forecast import TITLE as FACTOR_TITLE, render_factor_forecast
from feature_selection import TITLE as FEATURE_TITLE, render_feature_selection
from data_marts import GOLD_MARTS, INTERNATIONAL, PRICE_WEATHER, SUPPLY_DEMAND
from price_dashboard import TITLE, render_price_dashboard

st.set_page_config(page_title="Theo dõi cà phê Robusta", page_icon="☕", layout="wide", initial_sidebar_state="auto")
DATA_DIR = Path(os.environ.get("ROBUSTA_DASHBOARD_DATA", Path(__file__).resolve().parent / "data"))
LOGO = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 196 40"><g transform="rotate(28 20 20)">
<ellipse cx="20" cy="20" rx="12" ry="16.5" fill="#C0392F"/><path d="M20 3.5c-6 7 6 11 0 16.5s6 9.5 0 16.5" fill="none"
stroke="#FFE3DC" stroke-width="2.2"/></g><text x="46" y="27.5" font-family="Be Vietnam Pro,Segoe UI,Arial,sans-serif"
font-size="20" font-weight="700" fill="{color}">Cà phê Robusta</text></svg>"""
NAMES = {
    "So sánh thị trường": None,
    "Theo dõi thị trường": None,
    "Tổng quan": PRICE_WEATHER,
    "Xu hướng giá": PRICE_WEATHER,
    "Nội địa & London": INTERNATIONAL,
    "Cung & cầu": SUPPLY_DEMAND,
    "Thời tiết": PRICE_WEATHER,
    "Truyền dẫn giá & tỷ giá": INTERNATIONAL,
    "Phòng biểu đồ": None,
    FACTOR_TITLE: None,
    TITLE: None,
}

load_style()

@st.cache_data(show_spinner="Đang tải dữ liệu Parquet…", ttl=120)
def read_mart(name: str) -> pd.DataFrame:
    path = DATA_DIR / name
    if not path.is_dir() or not list(path.glob("*.parquet")):
        raise FileNotFoundError(f"Không tìm thấy dữ liệu: {path}. Hãy chạy dashboard/export_marts.py trước.")
    df = pd.read_parquet(path)
    for col in (
        "market_date", "fx_observation_date", "fuel_effective_date",
        "diesel_quote_date", "futures_trade_date",
        "target_next_1_obs_date", "target_next_7_obs_date",
    ):
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce")
    return df

def n(value, digits=0):
    return vn_number(value, digits)

def numeric(df, *cols):
    df = df.copy()
    for c in cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df

def view_chart(fig, key=None, area=False):
    fig.update_layout(margin=dict(l=0, r=0, t=35, b=0), legend_title_text="", hovermode="x unified")
    chart_card(fig, key=key, config={"displayModeBar": False}, area=area)


def view_chart_pair(*figures, area=False):
    """Two charts side by side; area shades the left one."""
    for i, (column, figure) in enumerate(zip(st.columns(2), figures)):
        with column:
            view_chart(figure, area=area and i == 0)


def signed_bars(fig):
    fig.update_traces(marker_color=[LEAF if v >= 0 else CHERRY for v in fig.data[0].y])
    return fig


def change(value):
    """Metric delta text; Streamlit reads the leading sign for its colour and arrow."""
    return None if pd.isna(value) else ("" if round(value, 2) == 0 else "-" if value < 0 else "+") + n(abs(value), 2) + "%"

def time_filter(df, title="Khoảng thời gian"):
    if "market_date" not in df.columns or df.empty: return df
    df = df.loc[df.market_date.notna()].copy()
    if df.empty:
        st.info("Không có ngày hợp lệ trong bản xuất dữ liệu.")
        st.stop()
    lo, hi = df.market_date.min().date(), df.market_date.max().date()
    if lo == hi: return df
    picked = filter_panel.date_input(title, value=(lo, hi), min_value=lo, max_value=hi, key="date_range_"+page, width=275, format="DD/MM/YYYY")
    if not isinstance(picked, (tuple, list)) or len(picked) != 2:
        st.info("Vui lòng chọn đủ ngày bắt đầu và kết thúc.")
        st.stop()
    a, b = sorted(picked)
    return df.loc[df.market_date.between(pd.Timestamp(a), pd.Timestamp(b))].copy()

def choices(df, col, title, key, prefer=None):
    vals = sorted(df[col].dropna().astype(str).unique().tolist())
    if not vals:
        st.warning(f"Không có dữ liệu cho bộ lọc {title}.")
        st.stop()
    default = prefer if prefer in vals else vals[0]
    if len(vals) == 1 and col in ("price_series_key", "series_code"):
        return vals[0]  # an internal series id with one value is noise for the reader
    return filter_panel.selectbox(title, vals, index=vals.index(default), key=key, width=220,
                                  format_func=lambda v: DISPLAY.get(v, v))


def filters_source_province(df, source_col="source_family", province_col="province", key_prefix=""):
    if source_col in df.columns:
        source = choices(df, source_col, "Nguồn giá cà phê", key_prefix + "source", prefer="bbw_coffee")
        df = df[df[source_col].astype(str) == source].copy()
    if province_col in df.columns:
        province = choices(df, province_col, "Tỉnh", key_prefix + "province", prefer="DAK_LAK")
        df = df[df[province_col].astype(str) == province].copy()
    return df

def require_data(df):
    if df.empty:
        st.warning("Không có bản ghi trong phạm vi lọc.")
        st.stop()


def require_columns(df, required, mart_label):
    missing = [c for c in required if c not in df.columns]
    if missing:
        st.error(
            f"Schema của {mart_label} không khớp với Dashboard. "
            f"Thiếu cột: {', '.join(missing)}. "
            "Hãy kiểm tra lại Data Mart và chạy export_marts.py."
        )
        st.stop()


def sum_numeric(df, col):
    if col not in df.columns:
        return float("nan")
    values = pd.to_numeric(df[col], errors="coerce")
    return values.sum(min_count=1)


def select_year(df, col, label, key):
    years = sorted(pd.to_numeric(df[col], errors="coerce").dropna().astype(int).unique().tolist())
    if not years:
        st.warning(f"Không có giá trị hợp lệ cho {label}.")
        st.stop()
    selected = filter_panel.selectbox(label, years, index=len(years)-1, key=key, width=190)
    return selected


def optional_filter(df, col, label, key, all_label="Tất cả"):
    if col not in df.columns:
        return df
    vals = sorted(df[col].dropna().astype(str).unique().tolist())
    if not vals:
        return df
    selected = filter_panel.selectbox(label, [all_label] + vals, key=key, width=220)
    if selected != all_label:
        df = df[df[col].astype(str) == selected].copy()
    return df

sections = {
    "Dự báo giá": [(TITLE, "online_prediction", "du-bao"), (FACTOR_TITLE, "ssid_chart", "khoang-gia"),
                   (FEATURE_TITLE, "checklist", "dac-trung")],
    "Giá nội địa": [("Tổng quan", "dashboard", "tong-quan"), ("Xu hướng giá", "trending_up", "xu-huong"),
                    ("Thời tiết", "rainy", "thoi-tiet"), ("Phòng biểu đồ", "insert_chart", "bieu-do")],
    "London và tỷ giá": [("Truyền dẫn giá & tỷ giá", "currency_exchange", "truyen-dan"),
                         ("Nội địa & London", "compare_arrows", "noi-dia-london")],
    "Cung và cầu": [("So sánh thị trường", "public", "thi-truong"), ("Cung & cầu", "balance", "cung-cau"),
                    ("Xuất khẩu theo tháng", "directions_boat", "xuat-khau")],
}
st.logo(LOGO.format(color="#FFFFFF"), size="large", icon_image=LOGO.format(color="#0C2E27"))
current = st.navigation({section: [st.Page(lambda: None, title=title, icon=f":material/{icon}:", url_path=path,
                                          default=title == TITLE) for title, icon, path in entries]
                         for section, entries in sections.items()}, expanded=True)
current.run()
page = current.title  # the body below renders the chosen page
try:
    market_strip(read_mart(INTERNATIONAL), {code: DISPLAY[code] for code in ("DAK_LAK", "DAK_NONG", "GIA_LAI", "LAM_DONG")})
except FileNotFoundError:
    pass  # each page reports its own missing export
if page == "Xuất khẩu theo tháng":
    from market_overview import show_trade
    page_header("Xuất khẩu Việt Nam theo tháng")
    show_trade(Path(os.getenv("ROBUSTA_ML_OUTPUT", Path(__file__).resolve().parents[1] / "output/ml")))
    st.stop()

if page == FEATURE_TITLE:
    render_feature_selection()
    st.stop()

if page == FACTOR_TITLE:
    render_factor_forecast()
    st.stop()

if page == TITLE:
    render_price_dashboard(read_mart)
    st.stop()

if page == "So sánh thị trường":
    from market_board import render_market_board

    render_market_board(read_mart)
    st.stop()

if page == "Phòng biểu đồ":
    from custom_charts import render_custom_charts

    if not any(any((DATA_DIR / mart).glob("*.parquet")) for mart in GOLD_MARTS):
        page_header("Phòng phân tích biểu đồ")
        st.info("Chưa có bản xuất Parquet để dựng biểu đồ.")
    else:
        render_custom_charts(read_mart)
    st.stop()

descriptions = {
    "Tổng quan": "Theo dõi giá thu mua gần nhất và thời tiết cùng tỉnh.",
    "Xu hướng giá": "Đường trung bình làm dịu dao động giữa các lần báo giá. Chọn một chuỗi để theo dõi cùng nguồn.",
    "Thời tiết": "Đọc lượng mưa và nhiệt độ cùng biến động giá theo ngày.",
    "Truyền dẫn giá & tỷ giá": "So sánh giá nội địa và London sau khi quy về đồng/kg.",
    "Nội địa & London": "Đối chiếu tốc độ tăng giảm giữa hai thị trường.",
    "Cung & cầu": "So sánh sản lượng, tiêu thụ và tồn kho theo quốc gia và niên vụ.",
}
page_header(page, descriptions.get(page))
try:
    df = read_mart(NAMES[page])
except FileNotFoundError:
    st.info("Chưa có bản xuất Parquet để hiển thị số liệu trên trang này.")
    st.caption(f"Bảng cần bổ sung: {NAMES[page]}")
    st.stop()
except Exception as exc:
    st.error(str(exc))
    st.stop()

filter_panel = st.container(border=True, horizontal=True, gap="medium", key="filter_panel")

if page == "Tổng quan":
    df = time_filter(df)
    require_data(df)
    df = filters_source_province(df, key_prefix="overview_")
    series = choices(df, "price_series_key", "Chuỗi giá", "overview_series")
    x = df.loc[df.price_series_key.astype(str).eq(series)]
    x = numeric(x, "coffee_price_vnd_kg", "price_change_pct", "ma7_vnd_kg",
                "temperature_mean_c", "rain_sum_mm").sort_values("market_date")
    require_data(x)
    latest = x.iloc[-1]
    a, b, c, d = st.columns(4)
    a.metric("Giá cà phê mới nhất", f"{n(latest.coffee_price_vnd_kg)} đ/kg")
    b.metric("Thay đổi giá", change(latest.price_change_pct) or "—")
    c.metric("Trung bình 7 phiên", f"{n(latest.ma7_vnd_kg)} đ/kg")
    d.metric("Ngày dữ liệu", latest.market_date.strftime("%d/%m/%Y"))
    view_chart(px.line(x, x="market_date", y=["coffee_price_vnd_kg", "ma7_vnd_kg"], render_mode="svg",
                       title="Giá cà phê và trung bình 7 phiên",
                       labels={"value": "đ/kg", "market_date": "Ngày", "variable": "Chỉ số"}), area=True)
    view_chart_pair(
        px.bar(x, x="market_date", y="rain_sum_mm", title="Lượng mưa theo ngày",
               labels={"rain_sum_mm": "mm", "market_date": "Ngày"}),
        px.line(x, x="market_date", y="temperature_mean_c", title="Nhiệt độ trung bình theo ngày",
                labels={"temperature_mean_c": "°C", "market_date": "Ngày"}),
    )

elif page == "Xu hướng giá":
    df = time_filter(df)
    df = filters_source_province(df, key_prefix="trend_")
    require_data(df)
    series = choices(df, "series_code", "Chuỗi giá", "trend_series")
    x = numeric(df[df.series_code == series], "coffee_price_vnd_kg", "ma7_vnd_kg", "ma30_vnd_kg", "price_change_pct", "volatility30_vnd_kg").sort_values("market_date")
    require_data(x)
    last = x.iloc[-1]
    a,b,c,d = st.columns(4)
    a.metric("Giá mới nhất", f"{n(last.coffee_price_vnd_kg)} đ/kg")
    b.metric("Thay đổi", change(last.price_change_pct) or "—")
    c.metric("Trung bình 30 phiên", f"{n(last.ma30_vnd_kg)} đ/kg")
    d.metric("Độ lệch chuẩn 30 phiên", f"{n(last.volatility30_vnd_kg)} đ/kg")
    view_chart_pair(
        px.line(x, x="market_date", y=["coffee_price_vnd_kg", "ma7_vnd_kg", "ma30_vnd_kg"], render_mode="svg", title="Giá cà phê và trung bình 7 / 30 phiên", labels={"value":"đ/kg", "market_date":"Ngày", "variable":"Chỉ số"}),
        signed_bars(px.bar(x, x="market_date", y="price_change_pct", title="Biến động giá (%)", labels={"market_date":"Ngày", "price_change_pct":"%"})),
        area=True,
    )

elif page == "Nội địa & London":
    df = time_filter(df)
    df = filters_source_province(df, key_prefix="futures_")
    require_data(df)
    series_key = choices(df, "price_series_key", "Chuỗi giá nội địa", "futures_series")
    x = numeric(df[df.price_series_key.astype(str) == series_key], "domestic_change_pct", "futures_avg_change_pct", "domestic_price_vnd_kg", "change_gap_percentage_points")
    require_data(x)
    st.caption("So sánh % thay đổi mỗi phiên của giá nội địa và giá London. Mức giá quy đổi cùng đơn vị đ/kg nằm ở trang Truyền dẫn giá & tỷ giá.")
    a,b,c = st.columns(3)
    last = x.sort_values("market_date").iloc[-1]
    a.metric("Giá nội địa", f"{n(last.domestic_price_vnd_kg)} đ/kg")
    b.metric("Biến động nội địa", change(last.domestic_change_pct) or "—")
    c.metric("Biến động London", change(last.futures_avg_change_pct) or "—")
    view_chart_pair(
        px.line(x.sort_values("market_date"), x="market_date", y=["domestic_change_pct", "futures_avg_change_pct"], title="% thay đổi mỗi phiên: nội địa và London", labels={"value":"%", "market_date":"Ngày", "variable":"Thị trường"}),
        px.line(x.sort_values("market_date"), x="market_date", y="change_gap_percentage_points", title="Chênh lệch biến động (điểm phần trăm)", labels={"market_date":"Ngày", "change_gap_percentage_points":"Điểm %"}),
    )

elif page == "Thời tiết":
    df = time_filter(df)
    df = filters_source_province(df, key_prefix="weather_")
    require_data(df)
    series_key = choices(df, "price_series_key", "Chuỗi giá", "weather_series")
    x = numeric(df[df.price_series_key.astype(str) == series_key], "rain_sum_mm", "temperature_mean_c", "weather_price_change_pct", "rain_price_corr30", "temperature_price_corr30").sort_values("market_date")
    require_data(x)
    a,b,c = st.columns(3)
    a.metric("Ngày có thời tiết", f"{n(x.rain_sum_mm.notna().sum())}/{n(len(x))}")
    b.metric("Nhiệt độ TB", f"{n(x.temperature_mean_c.mean(), 1)} °C")
    c.metric("Tổng lượng mưa quan sát", f"{n(x.rain_sum_mm.sum(min_count=1), 1)} mm")
    view_chart_pair(
        px.line(x, x="market_date", y=["rain_price_corr30", "temperature_price_corr30"], title="Tương quan trượt 30 phiên với biến động giá", labels={"value":"Hệ số tương quan", "market_date":"Ngày", "variable":"Chỉ số"}),
        px.scatter(x, x="rain_sum_mm", y="weather_price_change_pct", color="temperature_mean_c", title="Lượng mưa và biến động giá", labels={"rain_sum_mm":"Mưa (mm)", "weather_price_change_pct":"Biến động giá (%)", "temperature_mean_c":"Nhiệt độ (°C)"}),
    )
    st.caption("Tương quan không chứng minh quan hệ nhân quả. Những ngày thiếu thời tiết vẫn được giữ trong chuỗi giá.")


elif page == "Cung & cầu":
    required = [
        "market_year", "country_code", "country_name",
        "production_thousand_bags_60kg",
        "robusta_production_thousand_bags_60kg",
        "exports_thousand_bags_60kg",
        "domestic_consumption_thousand_bags_60kg",
        "ending_stocks_thousand_bags_60kg",
        "robusta_production_share_pct", "stock_to_use_pct",
        "supply_demand_balance_thousand_bags_60kg", "quality_status",
    ]
    require_columns(df, required, SUPPLY_DEMAND)
    df = numeric(
        df,
        "market_year", "production_thousand_bags_60kg",
        "robusta_production_thousand_bags_60kg",
        "exports_thousand_bags_60kg",
        "domestic_consumption_thousand_bags_60kg",
        "ending_stocks_thousand_bags_60kg",
        "robusta_production_share_pct", "stock_to_use_pct",
        "supply_demand_balance_thousand_bags_60kg",
    )
    year = select_year(df, "market_year", "Năm mùa vụ", "supply_demand_year")
    x = df[df.market_year == year].copy()
    x = optional_filter(x, "country_name", "Quốc gia", "supply_demand_country")
    x = optional_filter(x, "quality_status", "Trạng thái chất lượng", "supply_demand_quality")
    require_data(x)

    st.subheader(f"Cân đối cung – cầu cà phê · mùa vụ {year}")
    st.caption("Đơn vị sản lượng: nghìn bao 60 kg. Tổng KPI là tổng các quốc gia đang được chọn, không mặc định đồng nhất với số liệu tổng hợp toàn cầu.")
    production = sum_numeric(x, "production_thousand_bags_60kg")
    robusta = sum_numeric(x, "robusta_production_thousand_bags_60kg")
    exports = sum_numeric(x, "exports_thousand_bags_60kg")
    consumption = sum_numeric(x, "domestic_consumption_thousand_bags_60kg")
    stocks = sum_numeric(x, "ending_stocks_thousand_bags_60kg")

    a, b, c = st.columns(3)
    d, e, f = st.columns(3)
    a.metric("Sản lượng cà phê", n(production))
    b.metric("Sản lượng Robusta", n(robusta))
    c.metric("Xuất khẩu", n(exports))
    d.metric("Tiêu thụ nội địa", n(consumption))
    e.metric("Tồn kho cuối kỳ", n(stocks))
    if "imports_thousand_bags_60kg" in x:
        f.metric("Nhập khẩu", n(sum_numeric(x, "imports_thousand_bags_60kg")))

    top = x.sort_values("robusta_production_thousand_bags_60kg", ascending=False).head(15)
    if not top.empty:
        fig = px.bar(
            top.sort_values("robusta_production_thousand_bags_60kg"),
            x="robusta_production_thousand_bags_60kg", y="country_name",
            orientation="h", color="robusta_production_share_pct",
            color_continuous_scale=["#CDE7DB", "#3F9F80", "#0C2E27"],
            title="Top 15 quốc gia theo sản lượng Robusta",
            labels={
                "robusta_production_thousand_bags_60kg": "Nghìn bao 60 kg",
                "country_name": "Quốc gia",
                "robusta_production_share_pct": "Tỷ trọng Robusta (%)",
            },
        )
        view_chart(fig)

    left, right = st.columns(2)
    with left:
        components = x[[
            "country_name", "exports_thousand_bags_60kg",
            "domestic_consumption_thousand_bags_60kg",
        ]].melt(
            id_vars="country_name", var_name="component", value_name="thousand_bags"
        )
        components["component"] = components["component"].map({
            "exports_thousand_bags_60kg": "Xuất khẩu",
            "domestic_consumption_thousand_bags_60kg": "Tiêu thụ nội địa",
        })
        top_components = x.nlargest(12, "production_thousand_bags_60kg")["country_name"]
        components = components[components.country_name.isin(top_components)]
        view_chart(px.bar(
            components, x="country_name", y="thousand_bags", color="component",
            barmode="group", title="Xuất khẩu và tiêu thụ nội địa · nhóm sản xuất lớn",
            labels={"country_name": "Quốc gia", "thousand_bags": "Nghìn bao 60 kg", "component": "Chỉ tiêu"},
        ))
    with right:
        stock = x.sort_values("ending_stocks_thousand_bags_60kg", ascending=False).head(15)
        view_chart(px.bar(
            stock.sort_values("ending_stocks_thousand_bags_60kg"),
            x="ending_stocks_thousand_bags_60kg", y="country_name",
            orientation="h", title="Top 15 quốc gia theo tồn kho cuối kỳ",
            labels={"ending_stocks_thousand_bags_60kg": "Nghìn bao 60 kg", "country_name": "Quốc gia"},
        ))

    stock_use = x.dropna(subset=["stock_to_use_pct", "ending_stocks_thousand_bags_60kg"])
    if not stock_use.empty:
        view_chart(px.scatter(
            stock_use, x="ending_stocks_thousand_bags_60kg", y="stock_to_use_pct",
            size="production_thousand_bags_60kg", color="robusta_production_share_pct",
            hover_name="country_name", title="Mức tồn kho và tỷ lệ tồn kho/sử dụng",
            labels={
                "ending_stocks_thousand_bags_60kg": "Tồn kho cuối kỳ (nghìn bao 60 kg)",
                "stock_to_use_pct": "Stock-to-use (%)",
                "production_thousand_bags_60kg": "Sản lượng (nghìn bao 60 kg)",
                "robusta_production_share_pct": "Tỷ trọng Robusta (%)",
            },
        ))

    table_cols = [
        "country_name", "production_thousand_bags_60kg",
        "robusta_production_thousand_bags_60kg", "robusta_production_share_pct",
        "exports_thousand_bags_60kg",
        *(["imports_thousand_bags_60kg"] if "imports_thousand_bags_60kg" in x else []),
        "domestic_consumption_thousand_bags_60kg", "ending_stocks_thousand_bags_60kg", "stock_to_use_pct",
        "supply_demand_balance_thousand_bags_60kg", "quality_status",
    ]
    st.subheader("Bảng phân tích theo quốc gia")
    st.dataframe(
        x[table_cols].sort_values("robusta_production_thousand_bags_60kg", ascending=False).rename(columns=LABELS),
        width="stretch", hide_index=True,
    )
    st.caption("Stock-to-use là chỉ báo mức đệm tồn kho so với mức sử dụng; không tự nó chứng minh thiếu hụt. Các giá trị 0 cần được đọc cùng phạm vi và trạng thái dữ liệu nguồn.")


elif page == "Truyền dẫn giá & tỷ giá":
    required = [
        "market_date", "province", "price_series_key", "source_family",
        "domestic_price_vnd_kg", "futures_price_usd_per_tonne",
        "fx_currency_pair", "fx_source", "fx_rate_type",
        "fx_observation_date", "fx_rate_vnd_per_usd", "fx_age_days",
        "futures_price_vnd_per_kg",
        "basis_domestic_minus_futures_vnd_kg", "basis_pct_of_futures",
        "fx_effect_on_futures_vnd_kg", "domestic_return_pct",
        "futures_vnd_return_pct", "domestic_futures_return_gap_pp",
        "rolling30_pair_observation_count", "rolling30_corr_domestic_fx",
        "rolling30_corr_domestic_futures_vnd",
        "rolling30_beta_domestic_on_fx",
        "rolling30_beta_domestic_on_futures_vnd", "quality_status",
    ]
    require_columns(df, required, INTERNATIONAL)
    df = time_filter(df)
    df = filters_source_province(df, key_prefix="dm15_")
    series_key = choices(df, "price_series_key", "Chuỗi giá", "dm15_series")
    df = df[df.price_series_key.astype(str).eq(series_key)]
    df = numeric(
        df,
        "domestic_price_vnd_kg", "futures_price_usd_per_tonne",
        "fx_rate_vnd_per_usd", "fx_age_days", "futures_price_vnd_per_kg",
        "basis_domestic_minus_futures_vnd_kg", "basis_pct_of_futures",
        "fx_effect_on_futures_vnd_kg", "domestic_return_pct",
        "futures_vnd_return_pct", "domestic_futures_return_gap_pp",
        "rolling30_pair_observation_count", "rolling30_corr_domestic_fx",
        "rolling30_corr_domestic_futures_vnd",
        "rolling30_beta_domestic_on_fx",
        "rolling30_beta_domestic_on_futures_vnd",
    )
    require_data(df)
    x = df.sort_values(
        ["market_date", "province", "price_series_key", "source_family"]
    ).copy()
    x["series_group"] = (
        x[["province", "price_series_key", "source_family"]]
        .astype("string")
        .fillna("UNKNOWN")
        .agg(" | ".join, axis=1)
    )
    last = x.iloc[-1]

    st.subheader("Giá nội địa, giá London và tỷ giá")
    st.caption("Giá London quy đổi = USD/tấn × tỷ giá USD/VND ÷ 1.000 (đ/kg). Tỷ giá là giá đóng cửa gần nhất không sau ngày báo giá.")
    a, b, c, d = st.columns(4)
    a.metric("Giá nội địa", f"{n(last.domestic_price_vnd_kg)} đ/kg")
    b.metric("London quy đổi", f"{n(last.futures_price_vnd_per_kg)} đ/kg")
    c.metric("USD/VND", n(last.fx_rate_vnd_per_usd))
    d.metric("Chênh nội địa − London", f"{n(last.basis_domestic_minus_futures_vnd_kg)} đ/kg")

    age_text = f"{n(last.fx_age_days)} ngày" if pd.notna(last.fx_age_days) else "—"
    st.caption(
        f"Tỷ giá USD/VND ngày {last.fx_observation_date:%d/%m/%Y}, trễ {age_text} so với ngày báo giá cuối."
        if pd.notna(last.fx_observation_date) else "Bản ghi cuối chưa có tỷ giá hợp lệ."
    )

    view_chart(px.line(
        x, x="market_date",
        y=["domestic_price_vnd_kg", "futures_price_vnd_per_kg"], render_mode="svg",
        line_group="series_group",
        title="Giá nội địa và giá London quy đổi (đ/kg)",
        labels={"market_date": "Ngày", "value": "đ/kg", "variable": "Chuỗi giá"},
    ), area=True)
    left, right = st.columns(2)
    with left:
        view_chart(px.line(
            x, x="market_date", y="fx_rate_vnd_per_usd",
            line_group="series_group",
            title="Diễn biến tỷ giá USD/VND",
            labels={"market_date": "Ngày", "fx_rate_vnd_per_usd": "VND/USD"},
        ))
    with right:
        view_chart(px.line(
            x, x="market_date", y="basis_domestic_minus_futures_vnd_kg",
            line_group="series_group",
            title="Chênh lệch nội địa trừ London (đ/kg)",
            labels={"market_date": "Ngày", "basis_domestic_minus_futures_vnd_kg": "đ/kg"},
        ))

    st.subheader("Quan hệ trượt 30 phiên")
    corr_cols = ["rolling30_corr_domestic_fx", "rolling30_corr_domestic_futures_vnd"]
    beta_cols = ["rolling30_beta_domestic_on_fx", "rolling30_beta_domestic_on_futures_vnd"]
    left, right = st.columns(2)
    with left:
        view_chart(px.line(
            x, x="market_date", y=corr_cols,
            line_group="series_group",
            title="Tương quan của giá nội địa với tỷ giá và London",
            labels={"market_date": "Ngày", "value": "Hệ số tương quan", "variable": "Cặp biến"},
        ))
    with right:
        view_chart(px.line(
            x, x="market_date", y=beta_cols,
            line_group="series_group",
            title="Beta trượt: độ nhạy của giá nội địa",
            labels={"market_date": "Ngày", "value": "Beta", "variable": "Biến giải thích"},
        ))
    st.caption("Tương quan và beta tính trên 30 phiên gần nhất; không chứng minh quan hệ nhân quả.")
    dm15_cols = [
        "market_date", "province", "domestic_price_vnd_kg",
        "futures_price_usd_per_tonne", "fx_rate_vnd_per_usd", "fx_age_days",
        "futures_price_vnd_per_kg", "basis_domestic_minus_futures_vnd_kg",
        "basis_pct_of_futures", "fx_effect_on_futures_vnd_kg",
        "rolling30_corr_domestic_fx", "rolling30_corr_domestic_futures_vnd",
        "rolling30_beta_domestic_on_fx", "rolling30_beta_domestic_on_futures_vnd",
        "quality_status",
    ]
    st.subheader("Bản ghi giá và tỷ giá")
    st.dataframe(x[dm15_cols].tail(500).rename(columns=LABELS), width="stretch", hide_index=True)
