"""Local historical market indicators with source and coverage visible."""

import csv
import os
import re
from itertools import takewhile
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard_layout import page_header, style_figure
from data_marts import PRICE_WEATHER

from forward_forecasts import PROVINCE_NAMES

ROOT = Path(__file__).resolve().parents[1]
TRADE = ROOT / "infrastructure/source-data/nguoi2/trade"
MONTH = re.compile(r"(?:sơ bộ\s+)?tháng\s*0?([1-9]|1[0-2])", re.IGNORECASE)


def number(value):
    return f"{value:,.0f}".replace(",", ".")


def read_destinations(month):
    paths = list(TRADE.glob(f"Một số mặt hàng xuất khẩu*{month.year}.csv"))
    if not paths:
        return pd.DataFrame(), None
    path, = paths
    with path.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.reader(stream))
    coffee, = (i for i, row in enumerate(rows) if row and row[0].strip().casefold() == "cà phê")
    column, = (j for row in rows[:coffee] for j, cell in enumerate(row)
               if (match := MONTH.fullmatch(cell.strip())) and int(match[1]) == month.month)
    group = takewhile(lambda row: len(row) > 1 and not row[0].strip(), rows[coffee + 1:])
    records = []
    for row in group:
        market = row[1].strip()
        if not market or re.fullmatch(r"trong đó\s*:", market, re.IGNORECASE):
            continue
        values = [int("".join(cell.split())) if cell.strip() else None for cell in row[column:column + 2]]
        if len(values) != 2:
            raise ValueError(f"Thiếu cột dữ liệu cho {market}")
        records.append((market, *values))
    result = pd.DataFrame(records, columns=["Thị trường", "Lượng (tấn)", "Kim ngạch (nghìn USD)"])
    if result["Thị trường"].str.casefold().duplicated().any():
        raise ValueError("Trùng tên thị trường trong cùng tháng")
    return result, path


def show_prices(read_mart):
    try:
        quotes = read_mart(PRICE_WEATHER)
    except FileNotFoundError:
        st.info("Chưa có bản xuất Giá và thời tiết từ Gold.")
        return
    quotes = quotes.dropna(subset=["market_date", "province", "source_family", "price_series_key"]).copy()
    quotes["coffee_price_vnd_kg"] = pd.to_numeric(quotes["coffee_price_vnd_kg"], errors="coerce")
    quotes = quotes.dropna(subset=["coffee_price_vnd_kg"])
    if quotes.empty:
        st.info("Chưa có báo giá hợp lệ trong bản xuất Gold.")
        return
    provinces = sorted(quotes.province.unique(), key=lambda code: (code != "DAK_LAK", code))
    province = st.selectbox("Tỉnh", provinces, format_func=lambda code: PROVINCE_NAMES.get(code, code))
    quotes = quotes.loc[quotes.province.eq(province)]
    sources = sorted(quotes.source_family.unique(), key=lambda code: (code != "bbw_coffee", code))
    source = st.selectbox("Nguồn báo giá", sources)
    quotes = quotes.loc[quotes.source_family.eq(source)]
    series = quotes.drop_duplicates("price_series_key").set_index("price_series_key").series_code
    series_key = st.selectbox("Chuỗi giá", sorted(series.index), format_func=lambda key: str(series[key]))
    count = st.selectbox("Số báo giá gần đây", [30, 90, 180], index=1)
    frame = quotes.loc[quotes.price_series_key.eq(series_key)].sort_values("market_date").tail(count)
    if frame.empty:
        st.info("Chưa có báo giá lịch sử cho tỉnh này.")
        return
    first, last = frame.iloc[0], frame.iloc[-1]
    latest, low, high = st.columns(3)
    latest.metric("Giá cuối kỳ", f"{number(last.coffee_price_vnd_kg)} đ/kg",
                  delta=f"{last.coffee_price_vnd_kg - first.coffee_price_vnd_kg:+,.0f} đ/kg so với đầu kỳ".replace(",", "."))
    low.metric("Thấp nhất trong kỳ", f"{number(frame.coffee_price_vnd_kg.min())} đ/kg")
    high.metric("Cao nhất trong kỳ", f"{number(frame.coffee_price_vnd_kg.max())} đ/kg")
    st.caption(f"Gold · Nguồn {source} · {first.market_date:%d/%m/%Y}–{last.market_date:%d/%m/%Y} · {len(frame)} báo giá.")
    with st.container(border=True):
        st.subheader(f"Diễn biến báo giá tại {PROVINCE_NAMES.get(province, province)}")
        figure = px.line(frame, x="market_date", y="coffee_price_vnd_kg", markers=True,
                         color_discrete_sequence=["#167264"],
                         labels={"market_date": "Ngày ghi nhận", "coffee_price_vnd_kg": "Giá (đ/kg)"})
        figure.update_layout(hovermode="x unified", margin=dict(l=8, r=14, t=12, b=8))
        figure.update_traces(hovertemplate="%{x|%d/%m/%Y} · %{y:,.0f} đ/kg<extra></extra>")
        st.plotly_chart(style_figure(figure), config={"displayModeBar": False}, width="stretch")
    st.info("Chưa có số lượng mua, số lượng bán hoặc số giao dịch nội địa. Biểu đồ cho biết biến động báo giá.")


def show_trade(root):
    path = root / "ml3_offline_report/monthly_series.csv"
    if not path.is_file():
        st.info("Chưa có bảng xuất khẩu tháng đã truy nguồn trong thư mục kết quả.")
        return
    frame = pd.read_csv(path, parse_dates=["month"]).sort_values("month")
    if frame.empty:
        st.info("Bảng xuất khẩu tháng chưa có số liệu.")
        return
    chosen = st.selectbox("Tháng xuất khẩu", frame.month.iloc[::-1].tolist(),
                          format_func=lambda month: month.strftime("%m/%Y"))
    indexed = frame.set_index("month")
    current = indexed.loc[chosen]
    prior = indexed.loc[chosen - pd.DateOffset(years=1)] if chosen - pd.DateOffset(years=1) in indexed.index else None
    definitions = {
        "Khối lượng (tấn)": "quantity_tonnes",
        "Kim ngạch (nghìn USD)": "value_usd_thousand",
    }
    for slot, (label, field) in zip(st.columns(2), definitions.items()):
        yoy = None if prior is None or prior[field] == 0 else 100 * (current[field] / prior[field] - 1)
        slot.metric(label, number(current[field]), delta=None if yoy is None else f"{yoy:+.1f}% cùng kỳ năm trước")
    st.caption(f"Nguồn: {Path(current.source_path).name} · Toàn quốc · Số phát sinh tháng.")
    indicator = st.selectbox("Chỉ tiêu biểu đồ xuất khẩu", list(definitions))
    history = frame.loc[frame.month.le(chosen)].tail(36)
    with st.container(border=True):
        st.subheader("Xu hướng xuất khẩu theo tháng")
        figure = px.line(history, x="month", y=definitions[indicator], markers=True,
                         color_discrete_sequence=["#167264"], labels={"month": "Tháng", definitions[indicator]: indicator})
        figure.update_layout(hovermode="x unified", margin=dict(l=8, r=14, t=12, b=8))
        figure.update_traces(hovertemplate="%{x|%m/%Y} · %{y:,.0f}<extra></extra>")
        st.plotly_chart(style_figure(figure), config={"displayModeBar": False}, width="stretch")
    st.subheader("Các thị trường đích được thống kê")
    try:
        destinations, source = read_destinations(chosen)
    except (ValueError, OSError) as exc:
        st.warning(f"Chưa đọc được bảng thị trường đích: {exc}")
        return
    if destinations.empty:
        st.info("Chưa có dữ liệu thị trường đích cho tháng này.")
        return
    destination_indicator = "Lượng (tấn)" if definitions[indicator] == "quantity_tonnes" else indicator
    ranked = destinations.dropna(subset=[destination_indicator]).sort_values(destination_indicator)
    if not ranked.empty:
        figure = px.bar(ranked, x=destination_indicator, y="Thị trường", orientation="h",
                        color_discrete_sequence=["#167264"])
        figure.update_layout(height=max(250, 48 * len(ranked) + 85), margin=dict(l=8, r=14, t=8, b=8))
        figure.update_yaxes(title=None, automargin=True)
        st.plotly_chart(style_figure(figure), config={"displayModeBar": False}, width="stretch")
    with st.expander("Xem bảng số liệu theo thị trường"):
        st.dataframe(destinations.sort_values(destination_indicator, ascending=False), hide_index=True)
    st.caption(f"Nguồn: {source.name}. Bảng chỉ gồm các thị trường được nêu trong tệp.")


def render_market_overview(supply_demand_path, read_mart):
    page_header("Theo dõi thị trường cà phê")
    root = Path(os.environ.get("ROBUSTA_ML_OUTPUT", ROOT / "output/ml"))
    section = st.radio("Nội dung thị trường",
                       ["Giá mua bán", "Xuất khẩu và thị trường đích", "Nhập khẩu và tiêu thụ"],
                       horizontal=True, key="market_section")
    if section == "Giá mua bán":
        show_prices(read_mart)
    elif section == "Xuất khẩu và thị trường đích":
        show_trade(root)
    elif any(supply_demand_path.glob("*.parquet")):
        st.info("Có số liệu nhập khẩu và tiêu thụ theo quốc gia và niên vụ, đơn vị nghìn bao 60 kg.")
        st.button("Mở trang Cung & cầu", on_click=st.session_state.update,
                  args=({"dashboard_page": "Cung & cầu"},))
    else:
        st.info("Chưa có chuỗi nhập khẩu và tiêu thụ truy nguồn được trong bộ tệp offline đã kiểm tra.")
        st.write("Để phân tích hoặc dự báo tiêu thụ, cần số lượng tiêu thụ theo quốc gia và kỳ báo cáo. "
                 "Để theo dõi nhập khẩu, cần khối lượng và kim ngạch nhập khẩu cùng phạm vi mặt hàng.")
