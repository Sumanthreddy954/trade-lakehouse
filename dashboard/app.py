"""Streamlit dashboard. Reads finished results and never writes to them.

Colours are in style.css and .streamlit/config.toml. Visitors choose System, Light or Dark in
Streamlit's menu.
"""

import sqlite3
import subprocess

import duckdb
import newest_code
import streamlit as st

newest_code.use()  # before anything of our own is imported

import ui  # noqa: E402

from lakehouse.ingest import IngestError  # noqa: E402

st.set_page_config(page_title="Trade reporting lakehouse", layout="wide")
ui.load_style()

pages = {
    "overview": st.Page("views/overview.py", title="Overview", default=True),
    "time_travel": st.Page("views/time_travel.py", title="Time travel"),
    "data_quality": st.Page("views/data_quality.py", title="Data quality"),
    "live_breaks": st.Page("views/live_breaks.py", title="Live breaks"),
    "how_it_works": st.Page("views/how_it_works.py", title="How it works"),
}
page = st.navigation(list(pages.values()), position="hidden")
st.session_state.pages = pages
ui.page_links(pages, page)

with st.container(key="page"):
    try:
        if page not in (pages["live_breaks"], pages["how_it_works"]):  # these need no database
            ui.build_sample()
            ui.choose_source()
        page.run()
    except (duckdb.Error, sqlite3.Error, IngestError, FileNotFoundError,
            subprocess.CalledProcessError) as exc:
        ui.unreadable(exc, "Build the sample data again, then reload this page:", "lakehouse demo")
