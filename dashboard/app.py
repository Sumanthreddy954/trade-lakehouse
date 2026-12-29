"""Streamlit dashboard. Reads the finished Gold tables and never writes to them."""

import plotly.express as px
import streamlit as st

from lakehouse import ingest, report, sample, transform
from lakehouse.config import SOURCES, Paths

INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
PALETTE = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"]

st.set_page_config(page_title="Trade reporting lakehouse", layout="wide")


@st.cache_resource(show_spinner="Building the sample database (first visit only)...")
def build_sample() -> None:
    paths = Paths.for_source("sample")
    if not paths.database.exists():
        sample.generate(paths)
        ingest.ingest_all(paths)
        transform.run_dbt(paths)


def query(sql: str, **params):
    with report.connect(paths) as con:
        return con.execute(sql, params or None).df()


def style(fig, y_title: str):
    fig.update_layout(
        height=320, margin=dict(l=0, r=0, t=10, b=0), plot_bgcolor="white",
        paper_bgcolor="white", font=dict(color=MUTED),
        legend=dict(orientation="h", y=1.12, title=""),
        hovermode="x unified", bargap=0.35, bargroupgap=0.06,
    )
    fig.update_xaxes(title="", showgrid=False)
    fig.update_yaxes(title=y_title, gridcolor=GRID, zeroline=False)
    return fig


build_sample()
available = [s for s in SOURCES if Paths.for_source(s).database.exists()]
st.title("Derivatives trade reporting")
source = st.sidebar.radio("Data", available, format_func=str.capitalize)
paths = Paths.for_source(source)
if source == "sample":
    st.caption("Synthetic trades, made to demonstrate the pipeline. Not market data.")

totals = report.summary(paths)
# A horizontal container wraps on narrow screens, where fixed columns would cut numbers off.
with st.container(horizontal=True, horizontal_alignment="distribute"):
    for label, key in [
        ("Rows received", "source_rows"), ("Accepted", "accepted"),
        ("Quarantined", "quarantined"), ("Duplicates", "duplicates"),
        ("Unexplained rows", "breaks"),
    ]:
        st.metric(label, f"{totals[key]:,}", width="content")

st.header("What did we know on a given day?")
days = query("SELECT DISTINCT valid_from::DATE AS d FROM gold.fct_trade_versions ORDER BY d")["d"]
days = [d.date() for d in days]
day = st.select_slider("Show active trades as known at the end of", days, value=days[-1]) if len(
    days) > 1 else days[0]
known = query(report.AS_OF_SQL, day=day)
known["notional"] = known["notional"].astype(float)
st.dataframe(
    known, hide_index=True, width="stretch",
    column_config={
        "asset_class": "Asset class", "currency": "Currency",
        "trades": st.column_config.NumberColumn("Active trades", format="localized"),
        "notional": st.column_config.NumberColumn("Notional (own currency)", format="localized"),
    },
)

st.header("New trades per day")
activity = query("""SELECT report_date, asset_class, sum(new_trades)::INT AS new_trades
                    FROM gold.rpt_daily_activity GROUP BY ALL ORDER BY ALL""")
activity["report_date"] = activity["report_date"].dt.strftime("%d %b")
assets = sorted(activity["asset_class"].unique())
fig = px.bar(activity, x="report_date", y="new_trades", color="asset_class", barmode="group",
             color_discrete_map=dict(zip(assets, PALETTE, strict=False)))
fig.update_xaxes(type="category")
st.plotly_chart(style(fig, "Trades"), width="stretch")

st.header("How much did reported figures change later?")
left, right = st.columns(2)
asset = left.selectbox("Asset class", assets)
choices = query("SELECT DISTINCT currency FROM gold.rpt_restatements "
                "WHERE asset_class = $a AND currency IS NOT NULL ORDER BY 1", a=asset)["currency"]
currency = right.selectbox("Currency", choices)
changes = query("""
    SELECT report_date, trades, trades_changed_later, original_notional::DOUBLE AS original,
           correction_change::DOUBLE AS corrections, error_change::DOUBLE AS errors,
           lifecycle_change::DOUBLE AS lifecycle, current_notional::DOUBLE AS current
    FROM gold.rpt_restatements WHERE asset_class = $a AND currency = $c ORDER BY 1""",
    a=asset, c=currency)
changes["report_date"] = changes["report_date"].dt.strftime("%d %b")
longer = changes.rename(columns={"original": "First reported", "current": "Known now"}).melt(
    "report_date", ["First reported", "Known now"], "Figure", "notional")
fig = px.bar(longer, x="report_date", y="notional", color="Figure", barmode="group",
             color_discrete_sequence=PALETTE)
fig.update_xaxes(type="category")
st.plotly_chart(style(fig, f"Notional ({currency})"), width="stretch")
with st.expander("See what caused each change"):
    labels = {
        "trades": "Trades", "trades_changed_later": "Changed later",
        "original": "First reported", "corrections": "Corrections", "errors": "Errors",
        "lifecycle": "Lifecycle", "current": "Known now",
    }
    st.dataframe(
        changes, hide_index=True, width="stretch",
        column_config={"report_date": "Report date"} | {
            name: st.column_config.NumberColumn(label, format="localized")
            for name, label in labels.items()
        },
    )

st.header("Why rows were quarantined")
quality = query("""SELECT replace(reason, '_', ' ') AS reason, sum(failures)::INT AS failures
                   FROM gold.rpt_data_quality GROUP BY 1 ORDER BY 2""")
if quality.empty:
    st.success("No rows failed a rule.")
else:
    fig = px.bar(quality, x="failures", y="reason", orientation="h", text="failures",
                 color_discrete_sequence=PALETTE)
    fig.update_traces(textfont_color=INK, textposition="outside", cliponaxis=False)
    style(fig, "").update_layout(hovermode="closest")
    fig.update_xaxes(showticklabels=False)
    fig.update_yaxes(showgrid=False)
    st.plotly_chart(fig, width="stretch")
