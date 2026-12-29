"""What every page shares: the data source, the page links and the cards."""

from html import escape
from pathlib import Path

import streamlit as st

from lakehouse import ingest, report, sample, transform
from lakehouse.config import SOURCES, Paths

REPO = "https://github.com/Sumanthreddy954/trade-lakehouse"
ASSETS = {"RATES": "Rates", "FOREX": "Foreign exchange", "COMMODITIES": "Commodities",
          "CREDITS": "Credit", "EQUITIES": "Equities"}
CURRENCIES = {"USD": "US dollar", "EUR": "Euro", "GBP": "Pound sterling", "INR": "Indian rupee",
              "JPY": "Japanese yen"}


def build_sample() -> None:
    _build_sample(transform.code_version())


@st.cache_resource(show_spinner="Building the sample data. This happens once and takes about a "
                                "minute.")
def _build_sample(code_version: str) -> None:
    """The online server keeps its files when new code arrives, so an older database must go."""
    paths = Paths.for_source("sample")
    if not transform.is_current(paths):
        sample.generate(paths)
        ingest.ingest_all(paths)
        transform.run_dbt(paths)


def page_links(pages: dict, current) -> None:
    """All five links, on every screen size. Streamlit's own top menu first measures its links, so
    it is empty in a hidden tab, and on a phone it hides them behind a button."""
    with st.container(key="nav", horizontal=True, vertical_alignment="center"):
        for page in pages.values():
            if page == current:
                st.container(key="here", width="content").page_link(page)
            else:
                st.page_link(page)


def choose_source() -> None:
    """Only a computer that has loaded real files offers a choice. The online app never does."""
    available = [s for s in SOURCES if Paths.for_source(s).database.exists()]
    current = st.session_state.get("source", available[0])
    if len(available) > 1:
        current = st.segmented_control(
            "Data", available, default=current, required=True,
            format_func={"sample": "Synthetic", "real": "Real public"}.get)
    st.session_state.source = current


def paths() -> Paths:
    return Paths.for_source(st.session_state.source)


def connect():
    return report.connect(paths())


def draw(picture: str) -> None:
    """Show a picture from lakehouse.pictures. st.html would remove every <svg>; this keeps it."""
    st.markdown(f'<div class="pic">{picture}</div>', unsafe_allow_html=True)


def data_label() -> str:
    if st.session_state.source == "sample":
        return "The data shown here is synthetic"
    return "Real public data, on this computer only"


def intro(text: str) -> None:
    """The line under a page title, with what kind of data the page shows."""
    st.html(f'<div class="by sub"><span>{escape(text)}</span><span>{data_label()}</span></div>')


def card(name: str, title: str = "", text: str = "", height: str = "content"):
    """A white box, or a grey one in the dark theme. style.css knows it by its key."""
    box = st.container(key=f"card-{name}", height=height)
    if title:
        body = f'<h2>{escape(title)}</h2>' + (f'<p class="m">{escape(text)}</p>' if text else "")
        box.html(body)
    return box


def asset(name: str) -> str:
    return ASSETS.get(name, name.capitalize())


def group(asset_class: str, currency: str) -> str:
    return f"{CURRENCIES.get(currency, currency)} {asset(asset_class).lower()} trades"


def day(value) -> str:
    return f"{value.day} {value:%b %Y}"


def unreadable(exc: Exception, advice: str, command: str) -> None:
    st.error("The data for this page could not be read. The other pages may still work.",
             icon=":material/error:")
    st.markdown(advice)
    st.code(command, language=None)
    st.html(f'<p class="m">Reason: {type(exc).__name__}</p>')


def no_trades() -> None:
    st.info("There are no trades yet. Load some files, then reload this page.",
            icon=":material/info:")
    st.stop()


def load_style() -> None:
    st.html(Path(__file__).with_name("style.css"))
