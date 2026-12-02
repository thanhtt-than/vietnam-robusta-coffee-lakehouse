"""Presentation components shared by the Streamlit dashboard pages."""

import streamlit as st


def page_header(title, caption=None):
    with st.container(key="dashboard_heading"):
        st.title(title)
    if caption:
        st.caption(caption)


def chart_card(figure, *, key=None, config=None):
    title = figure.layout.title.text
    if title:
        figure.update_layout(title_text=None)
    with st.container(border=True):
        if title:
            st.markdown(f"**{title}**")
        figure.update_xaxes(automargin=True)
        figure.update_yaxes(automargin=True)
        if figure.layout.margin.t is None:
            figure.update_layout(margin=dict(l=8, r=12, t=24, b=8))
        st.plotly_chart(figure, width="stretch", key=key, config=config)
