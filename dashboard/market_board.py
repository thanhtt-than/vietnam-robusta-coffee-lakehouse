"""Comparative coffee market overview from the local PSD dashboard export."""

import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard_layout import page_header, style_figure

from data_marts import SUPPLY_DEMAND
FIELDS = {
    "production_thousand_bags_60kg": "Sản lượng",
    "domestic_consumption_thousand_bags_60kg": "Tiêu thụ nội địa",
    "exports_thousand_bags_60kg": "Xuất khẩu",
    "imports_thousand_bags_60kg": "Nhập khẩu",
}
DEFAULTS = {"VM": "Việt Nam", "BR": "Brazil", "CO": "Colombia", "ID": "Indonesia", "ET": "Ethiopia"}
COLORS = ["#157d6c", "#406fa1", "#a46119", "#7953a3", "#9c4d5e", "#3d777b"]


def display_chart(figure, key, *, legend=False):
    style_figure(figure)
    figure.update_layout(
        height=245, margin=dict(l=8, r=12, t=28 if legend else 8, b=6),
        showlegend=legend, legend=dict(orientation="h", x=0, y=1.16, title=None),
    )
    figure.update_yaxes(automargin=True, gridcolor="rgba(125,125,125,.16)")
    figure.update_xaxes(automargin=True)
    st.plotly_chart(figure, key=key, config={"displayModeBar": False}, width="stretch")


def metric_value(value):
    if pd.isna(value):
        return "—"
    return f"{value:,.0f}".replace(",", ".")


def panel_line(frame, field, color_map):
    st.markdown(f"**{FIELDS[field]} qua các niên vụ**")
    chart = px.line(frame, x="market_year", y=field, color="Thị trường", color_discrete_map=color_map,
                    labels={"market_year": "Niên vụ", field: "Nghìn bao 60 kg"})
    chart.update_layout(hovermode="x unified")
    chart.update_traces(line_width=2.3, hovertemplate="%{y:,.0f} nghìn bao<extra>%{fullData.name}</extra>")
    chart.update_xaxes(tickformat="d")
    display_chart(chart, "board_line_" + field, legend=True)


def render_market_board(read_mart):
    with st.container(key="market_board"):
        page_header("Cung và cầu theo niên vụ", "USDA PSD · Cà phê nhân · Nghìn bao 60 kg theo niên vụ")
        try:
            data = read_mart(SUPPLY_DEMAND)
        except FileNotFoundError:
            st.info("Chưa có bản cung cầu Parquet cho trang so sánh thị trường.")
            return
        required = ["country_code", "country_name", "market_year", *FIELDS]
        if data.empty or not set(required).issubset(data.columns):
            st.info("Bản cung cầu thiếu các cột sản lượng, tiêu thụ hoặc thương mại cần cho trang này.")
            return

        data = data[required].dropna(subset=["country_code", "market_year"]).copy()
        for field in FIELDS:
            data[field] = pd.to_numeric(data[field], errors="coerce").astype(float).replace([np.inf, -np.inf], np.nan)
        data["market_year"] = data.market_year.astype(int)
        if data.empty:
            st.info("Chưa có niên vụ hợp lệ để so sánh.")
            return
        names = data.drop_duplicates("country_code", keep="last").set_index("country_code").country_name.to_dict()
        names.update({key: name for key, name in DEFAULTS.items() if key in names})
        default = [code for code in DEFAULTS if code in names]
        years = sorted(data.market_year.unique().tolist())
        with st.container(border=True):
            left, middle, right = st.columns([1.7, 1.15, 1])
            countries = left.multiselect("Quốc gia hoặc vùng", list(names), default=default or list(names)[:4],
                                         format_func=names.get, max_selections=6, key="board_countries")
            if not countries:
                st.info("Chọn ít nhất một quốc gia hoặc vùng để xem biểu đồ.")
                return
            if len(years) > 1:
                start, end = middle.slider("Khoảng niên vụ", years[0], years[-1],
                                           (max(years[0], min(2000, years[-1])), years[-1]), key="board_period")
            else:
                start = end = years[0]
                middle.write(f"Niên vụ {start}")
            selected = data.loc[data.country_code.isin(countries) & data.market_year.between(start, end)].copy()
            selected["Thị trường"] = selected.country_code.map(names)
            complete = selected.dropna(subset=list(FIELDS)).groupby("market_year").country_code.nunique()
            common = complete.loc[complete.eq(len(countries))].index.tolist()
            options = sorted(selected.market_year.unique(), reverse=True)
            if not options:
                st.info("Khoảng niên vụ này chưa có dữ liệu cho các thị trường đã chọn.")
                return
            reference_year = right.selectbox("Niên vụ đối chiếu", options,
                                             index=options.index(max(common)) if common else 0, key="board_year")

        selected = selected.sort_values("market_year")
        current = selected.loc[selected.market_year.eq(reference_year)].copy()
        coverage = current.dropna(subset=list(FIELDS)).country_code.nunique()
        focus = "VM" if "VM" in current.country_code.values else current.country_code.iloc[0]
        st.caption(f"Chỉ tiêu của **{names[focus]}**, niên vụ **{reference_year}** · "
                   f"{coverage}/{len(countries)} thị trường có đủ bốn chỉ tiêu ở niên vụ đối chiếu.")
        values = current.loc[current.country_code.eq(focus)].iloc[0]
        for slot, (field, label) in zip(st.columns(4), FIELDS.items()):
            slot.metric(label, metric_value(values[field]))

        color_map = {names[code]: color for code, color in zip(countries, COLORS)}
        a, b = st.columns(2)
        with a, st.container(border=True):
            panel_line(selected, "production_thousand_bags_60kg", color_map)
        with b, st.container(border=True):
            panel_line(selected, "domestic_consumption_thousand_bags_60kg", color_map)
        a, b = st.columns(2)
        with a, st.container(border=True):
            st.markdown(f"**Xếp hạng xuất khẩu · {reference_year}**")
            field = "exports_thousand_bags_60kg"
            ranked = current.dropna(subset=[field]).sort_values(field)
            if ranked.empty:
                st.info("Chưa có số liệu xuất khẩu cho lựa chọn này.")
            else:
                chart = px.bar(ranked, x=field, y="Thị trường", orientation="h", color="Thị trường",
                               color_discrete_map=color_map, labels={field: "Nghìn bao 60 kg"})
                chart.update_yaxes(title=None)
                chart.update_xaxes(rangemode="tozero")
                display_chart(chart, "board_exports")
        with b, st.container(border=True):
            st.markdown(f"**Nhập khẩu và tiêu thụ · {reference_year}**")
            x, y, size = "imports_thousand_bags_60kg", "domestic_consumption_thousand_bags_60kg", "production_thousand_bags_60kg"
            points = current.dropna(subset=[x, y, size])
            points = points.loc[points[size].ge(0)]
            if points.empty:
                st.info("Chưa có số liệu để đối chiếu nhập khẩu và tiêu thụ.")
            else:
                chart = px.scatter(points, x=x, y=y, color="Thị trường", size=size if points[size].max() > 0 else None, size_max=34,
                                   hover_name="Thị trường", color_discrete_map=color_map,
                                   labels={x: "Nhập khẩu (nghìn bao)", y: "Tiêu thụ (nghìn bao)", size: "Sản lượng"})
                chart.update_traces(marker_sizemin=7)
                display_chart(chart, "board_imports")
                st.caption("Mỗi điểm là một thị trường. Càng sang phải, lượng nhập khẩu càng lớn. Điểm lớn thể hiện sản lượng cao.")
        with st.expander("Xem và tải số liệu đã lọc"):
            table = current[["Thị trường", "market_year", *FIELDS]].rename(columns={"market_year": "Niên vụ", **FIELDS})
            st.dataframe(table, hide_index=True)
            st.download_button("Tải CSV niên vụ", table.to_csv(index=False).encode("utf-8-sig"),
                               file_name=f"thi-truong-ca-phe-{reference_year}.csv", mime="text/csv")
