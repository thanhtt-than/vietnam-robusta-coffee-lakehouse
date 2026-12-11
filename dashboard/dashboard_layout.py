"""Presentation components shared by the Streamlit dashboard pages."""

from datetime import date

import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

INK = "#1C2826"
MUTED = "#5B6B67"
GRID = "#E6EAE6"
COLORWAY = ["#0F6B5C", "#B5652A", "#3A6EA5", "#7A5C99", "#8A8F98", "#C49A2C"]
px.defaults.color_discrete_sequence = COLORWAY  # px fixes trace colors at creation, before style_figure

# Raw mart column names that reach legends, hovers and tables, in plain Vietnamese.
LABELS = {
    "coffee_price_vnd_kg": "Giá cà phê", "ma7_vnd_kg": "Trung bình 7 phiên", "ma30_vnd_kg": "Trung bình 30 phiên",
    "price_change_pct": "Thay đổi giá (%)", "volatility30_vnd_kg": "Độ lệch chuẩn 30 phiên",
    "rain_sum_mm": "Lượng mưa (mm)", "temperature_mean_c": "Nhiệt độ TB (°C)",
    "domestic_change_pct": "Nội địa (%)", "futures_avg_change_pct": "London (%)",
    "change_gap_percentage_points": "Chênh lệch (điểm %)",
    "rain_price_corr30": "Mưa ↔ giá", "temperature_price_corr30": "Nhiệt độ ↔ giá",
    "weather_price_change_pct": "Biến động giá (%)",
    "domestic_price_vnd_kg": "Giá nội địa (đ/kg)", "futures_price_vnd_per_kg": "London quy đổi (đ/kg)",
    "futures_price_usd_per_tonne": "London (USD/tấn)", "fx_rate_vnd_per_usd": "Tỷ giá USD/VND",
    "fx_age_days": "Tuổi tỷ giá (ngày)", "basis_domestic_minus_futures_vnd_kg": "Chênh nội địa − London (đ/kg)",
    "basis_pct_of_futures": "Chênh so với London (%)", "fx_effect_on_futures_vnd_kg": "Tác động tỷ giá (đ/kg)",
    "rolling30_corr_domestic_fx": "Tương quan với tỷ giá",
    "rolling30_corr_domestic_futures_vnd": "Tương quan với London",
    "rolling30_beta_domestic_on_fx": "Beta theo tỷ giá", "rolling30_beta_domestic_on_futures_vnd": "Beta theo London",
    "market_date": "Ngày", "province": "Tỉnh", "quality_status": "Chất lượng", "country_name": "Quốc gia",
    "production_thousand_bags_60kg": "Sản lượng", "robusta_production_thousand_bags_60kg": "Sản lượng Robusta",
    "robusta_production_share_pct": "Tỷ trọng Robusta (%)", "exports_thousand_bags_60kg": "Xuất khẩu",
    "imports_thousand_bags_60kg": "Nhập khẩu", "domestic_consumption_thousand_bags_60kg": "Tiêu thụ nội địa",
    "ending_stocks_thousand_bags_60kg": "Tồn kho cuối kỳ", "stock_to_use_pct": "Tồn kho / sử dụng (%)",
    "supply_demand_balance_thousand_bags_60kg": "Cân đối cung − cầu",
}


def vn_number(value, digits=0):
    """1234567.8 -> '1.234.567,8' (Vietnamese separators); NaN -> '—'."""
    if value is None or pd.isna(value):
        return "—"
    return f"{value:,.{digits}f}".translate(str.maketrans(",.", ".,"))


def page_header(title, caption=None):
    with st.container(key="dashboard_heading"):
        st.header(title)
    if caption:
        st.caption(caption)


def is_dates(values):
    if values is None or not len(values):
        return False
    first = values[0]
    return isinstance(first, (date, np.datetime64)) or pd.api.types.is_datetime64_any_dtype(np.asarray(values))


def style_figure(figure):
    """One look for every chart: light grid, Vietnamese numbers and labels, dd/mm dates."""
    figure.update_layout(
        template="plotly_white", colorway=COLORWAY, separators=",.",
        font=dict(family="Source Sans Pro, Arial, sans-serif", size=13, color=INK),
        paper_bgcolor="white", plot_bgcolor="white", hoverlabel=dict(namelength=-1, font_size=13),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, title_text=""),
    )
    figure.update_xaxes(gridcolor=GRID, linecolor=GRID, automargin=True, title_font_color=MUTED)
    figure.update_yaxes(gridcolor=GRID, linecolor=GRID, automargin=True, title_font_color=MUTED)
    for trace in figure.data:
        if trace.name in LABELS:
            trace.name = LABELS[trace.name]
        if isinstance(trace.hovertemplate, str):
            for raw, label in LABELS.items():
                trace.hovertemplate = trace.hovertemplate.replace(raw, label)
    if any(is_dates(getattr(t, "x", None)) for t in figure.data):
        figure.update_xaxes(tickformat="%m/%Y", hoverformat="%d/%m/%Y")
    return figure


def chart_card(figure, *, key=None, config=None):
    title = figure.layout.title.text
    if title:
        figure.update_layout(title_text=None)
    style_figure(figure)
    with st.container(border=True):
        if title:
            st.markdown(f"**{title}**")
        if figure.layout.margin.t is None:
            figure.update_layout(margin=dict(l=8, r=12, t=24, b=8))
        st.plotly_chart(figure, width="stretch", key=key,
                        config=config or {"displaylogo": False, "modeBarButtonsToRemove": ["lasso2d", "select2d"]})
