"""Presentation components shared by the Streamlit dashboard pages."""

from datetime import date
from html import escape
from pathlib import Path
from urllib.parse import quote

import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

INK = "#16241F"
MUTED = "#56665F"
GRID = "#E8EDE9"
LEAF = "#0F7A5F"
CHERRY = "#C0392F"
COLORWAY = [LEAF, "#C8702A", "#2F6DB0", "#7D5BA6", "#7E8A86", "#C79A1E"]
STYLE = Path(__file__).with_name("style.css")
px.defaults.color_continuous_scale = ["#CDE7DB", "#3F9F80", "#0C2E27"]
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
    "market_date": "Ngày", "market_year": "Niên vụ", "source_family": "Nguồn giá", "province": "Tỉnh", "quality_status": "Chất lượng", "country_name": "Quốc gia",
    "production_thousand_bags_60kg": "Sản lượng", "robusta_production_thousand_bags_60kg": "Sản lượng Robusta",
    "robusta_production_share_pct": "Tỷ trọng Robusta (%)", "exports_thousand_bags_60kg": "Xuất khẩu",
    "imports_thousand_bags_60kg": "Nhập khẩu", "domestic_consumption_thousand_bags_60kg": "Tiêu thụ nội địa",
    "ending_stocks_thousand_bags_60kg": "Tồn kho cuối kỳ", "stock_to_use_pct": "Tồn kho / sử dụng (%)",
    "supply_demand_balance_thousand_bags_60kg": "Cân đối cung − cầu",
}
# Raw codes in the marts, shown to the reader by name.
DISPLAY = {
    "DAK_LAK": "Đắk Lắk", "DAK_NONG": "Đắk Nông", "GIA_LAI": "Gia Lai", "LAM_DONG": "Lâm Đồng",
    "bbw_coffee": "BBW (chocaphe)", "legacy_api_json": "BBW (API cũ)", "enriched_csv": "Mendeley (lịch sử)",
}


def vn_number(value, digits=0):
    """1234567.8 -> '1.234.567,8' (Vietnamese separators); NaN -> '—'."""
    if value is None or pd.isna(value):
        return "—"
    return f"{value:,.{digits}f}".translate(str.maketrans(",.", ".,"))


def page_header(title, caption=None):
    with st.container(key="dashboard_heading", gap="xsmall"):
        st.header(title, anchor=False)
        if caption:
            st.caption(caption)


def load_style():
    st.html(f"<style>{STYLE.read_text(encoding='utf-8')}</style>")


def card_title(text):
    """Heading of a bordered card; style.css also uses it to paint that card white."""
    st.html(f'<div class="card-title">{escape(text)}</div>')


def sparkline(values, color):
    v = np.asarray(values, dtype=float)
    if len(v) < 2:
        return ""
    span = np.ptp(v) or 1
    points = " ".join(f"{x:.1f},{y:.1f}" for x, y in zip(np.linspace(1, 99, len(v)), 25 - (v - v.min()) / span * 22))
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 28" preserveAspectRatio="none"><polyline '
           f'points="{points}" fill="none" stroke="{color}" stroke-width="1.6" vector-effect="non-scaling-stroke"/></svg>')
    return f'<img alt="" src="data:image/svg+xml,{quote(svg)}">'  # st.html strips inline svg


def market_strip(frame, provinces):
    """Latest quote, change on the previous quote and last 30 quotes: four provinces, London, USD/VND."""
    frame = frame[frame.source_family.eq("bbw_coffee")].sort_values("market_date")
    daily = frame.drop_duplicates("market_date", keep="last")
    series = [(name, "đ/kg", frame.loc[frame.province.eq(code), "domestic_price_vnd_kg"]) for code, name in provinces.items()]
    series += [("London", "USD/tấn", daily.futures_price_usd_per_tonne), ("USD/VND", "đồng", daily.fx_rate_vnd_per_usd)]
    cells = []
    for name, unit, values in series:
        values = pd.to_numeric(values, errors="coerce").dropna().tail(30)
        if len(values) < 2:
            continue
        change = (values.iloc[-1] / values.iloc[-2] - 1) * 100
        way, sign = ("flat", "") if abs(change) < .005 else ("up", "▲ ") if change > 0 else ("down", "▼ ")
        color = {"up": "#7FDDB5", "down": "#FFA598", "flat": "#B9CBC4"}[way]
        cells.append(f'<div class="tick"><span class="tick-name">{escape(name)} <small>{unit}</small></span>'
                     f'<span class="tick-value">{vn_number(values.iloc[-1])}</span>'
                     f'<span class="tick-change {way}">{sign}{vn_number(abs(change), 2)}%</span>{sparkline(values, color)}</div>')
    if cells:
        st.html(f'<section class="strip" aria-label="Giá mới nhất"><div class="strip-date">Giá mới nhất '
                f'<b>{frame.market_date.max():%d/%m/%Y}</b></div><div class="strip-grid">{"".join(cells)}</div></section>')


def is_dates(values):
    if values is None or not len(values):
        return False
    first = values[0]
    return isinstance(first, (date, np.datetime64)) or pd.api.types.is_datetime64_any_dtype(np.asarray(values))


def style_figure(figure):
    """One look for every chart: light grid, Vietnamese numbers and labels, dd/mm dates."""
    figure.update_layout(
        template="plotly_white", colorway=COLORWAY, separators=",.",
        font=dict(family="Be Vietnam Pro, Segoe UI, Arial, sans-serif", size=12.5, color=INK), barcornerradius=4,
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        hoverlabel=dict(namelength=-1, font_size=13, bgcolor="white", bordercolor="#CBD6CF"),
        legend=dict(orientation="h", yanchor="bottom", y=1.08 if figure.layout.annotations else 1.02, x=0, title_text=""),
    )
    horizontal = any(getattr(t, "orientation", None) == "h" for t in figure.data if t.type == "bar")
    amounts = horizontal or any(t.type.startswith("scatter") and t.mode == "markers" and not is_dates(t.x) for t in figure.data)
    whole = dict(exponentformat="none", separatethousands=True)  # not for year axes, which would read 2.025
    figure.update_xaxes(gridcolor=GRID, showgrid=horizontal, linecolor="#CBD6CF", automargin=True,
                        title_font_color=MUTED, tickfont_color=MUTED, **(whole if amounts else {}))
    figure.update_yaxes(gridcolor=GRID, showgrid=not horizontal, zerolinecolor="#CBD6CF", automargin=True,
                        title_font_color=MUTED, tickfont_color=MUTED, **whole)
    figure.update_traces(marker_line_width=0, selector=dict(type="bar"))
    for trace in figure.data:
        if trace.type.startswith("scatter") and "lines" in (trace.mode or "") and trace.x is not None and len(trace.x) > 300:
            trace.line.width = 1.5
        if trace.name in LABELS:
            trace.name = LABELS[trace.name]
        if isinstance(trace.hovertemplate, str):
            for raw, label in LABELS.items():
                trace.hovertemplate = trace.hovertemplate.replace(raw, label)
    if any(is_dates(getattr(t, "x", None)) for t in figure.data):
        figure.update_xaxes(tickformat="%m/%Y", hoverformat="%d/%m/%Y", title_text=None)
    return figure


def soften_area(figure):
    """Fade a fill under the first line and label its last point; the axis stays cropped to the data.

    Needs SVG traces: pass render_mode="svg" to px.line, which switches to WebGL above 1000 points."""
    first = figure.data[0]
    values = pd.concat([pd.Series(np.asarray(t.y, dtype=float)) for t in figure.data]).dropna()
    last = pd.Series(np.asarray(first.y, dtype=float), index=pd.Index(first.x)).dropna()
    if last.empty:
        return
    pad = (values.max() - values.min() or 1) * .08
    color = first.line.color or COLORWAY[0]
    rgb = ",".join(str(int(color[i:i + 2], 16)) for i in (1, 3, 5))
    first.update(fill="tozeroy", line_width=2.4, fillgradient=dict(
        type="vertical", start=values.min() - pad, stop=values.max() + pad,
        colorscale=[[0, f"rgba({rgb},0)"], [1, f"rgba({rgb},.28)"]]))
    figure.update_yaxes(range=[values.min() - pad, values.max() + pad])
    figure.add_scatter(x=[last.index[-1]], y=[last.iloc[-1]], mode="markers", showlegend=False, hoverinfo="skip",
                       marker=dict(size=10, color=color, line=dict(color="white", width=2)))


def chart_card(figure, *, key=None, config=None, area=False):
    title = figure.layout.title.text
    if title:
        figure.update_layout(title_text=None)
    style_figure(figure)
    if area:
        soften_area(figure)
    with st.container(border=True):
        card_title(title or "")
        if figure.layout.margin.t is None:
            figure.update_layout(margin=dict(l=8, r=12, t=24, b=8))
        st.plotly_chart(figure, width="stretch", key=key,
                        config=config or {"displaylogo": False, "modeBarButtonsToRemove": ["lasso2d", "select2d"]})
