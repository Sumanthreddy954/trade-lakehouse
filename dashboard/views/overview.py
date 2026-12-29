from datetime import timedelta

import streamlit as st
import ui

from lakehouse import pictures, report, results
from lakehouse.live import matcher, recording
from lakehouse.wording import brief, left_out, short, two_sides

pages = st.session_state.pages
measured = results.load()
real, kafka, recovery = measured["real_data"], measured["kafka_test"], measured["recovery"]


@st.cache_resource(show_spinner=False)
def recorded():
    return recording.replay()[0]


with ui.connect() as con:
    # The same example every time, if the data has it. Otherwise the busiest group of the first day.
    group = con.execute("""
        SELECT report_date, asset_class, currency FROM gold.rpt_restatements
        WHERE currency IS NOT NULL
        ORDER BY report_date, (asset_class = 'RATES' AND currency = 'USD') DESC, trades DESC
        LIMIT 1""").fetchone()
    if not group:
        ui.no_trades()
    day, asset, currency = group
    latest = con.execute("SELECT max(valid_from) FROM gold.fct_trade_versions").fetchone()[0]
    figures = report.then_and_now(con, day, asset, currency, latest)
    trade = report.trades_of_group(con, day, asset, currency)[0][0]
    versions = report.trade_history(con, trade)

# Ask about the middle of the longest time one amount stood. An ended trade is only a zero.
ends = [v.known_from for v in versions[1:]] + [latest]
longest = max(range(len(versions)),
              key=lambda i: (versions[i].amount > 0, ends[i] - versions[i].known_from))
start = versions[longest].known_from
asked = start + timedelta(days=(ends[longest] - start).days // 2)

with st.container(key="hero"):
    words, picture = st.columns([1, 1.12], gap="medium", vertical_alignment="center")
    with words:
        st.title("Trade reports change. This shows what we knew, and when.", anchor=False)
        st.html("<p>Every correction, change and error is kept, so any past report can be repeated "
                "and explained.</p>")
        with st.container(horizontal=True, vertical_alignment="center"):
            if st.button("Pick a day"):
                st.switch_page(pages["time_travel"])
            st.html(f'<a href="{ui.REPO}" target="_blank">Code on GitHub</a>', width="content")
    with picture:
        ui.draw(pictures.timeline(versions, latest, asked))

st.html('<div class="by"><span>Built by <b>M Sumanth Reddy</b> with Python, SQL, dbt, DuckDB, '
        f"Airflow, Kafka and Docker</span><span>{ui.data_label()}</span></div>")

left, right = st.columns([7, 5], gap="small")
with left, ui.card(
        "then-now",
        f"{day.day} {day:%B} was reported as {short(figures.original)}. "
        f"Today it is {short(figures.current)}.",
        f"{ui.group(asset, currency)}. "
        + brief(figures.corrections, figures.errors, figures.ended, figures.lifecycle),
        "stretch"):
    ui.draw(pictures.bridge(figures, currency, "Known now"))
    if missing := left_out(figures.unknown_then, figures.unknown_now, "Known now"):
        st.html(f'<p class="m">{missing}</p>')
    st.page_link(pages["time_travel"], label="Explore in Time travel →")
with right, ui.card("stops", f"Force-stopped {recovery['forced_stops']} times, nothing lost",
                    "Each block is one forced stop of the live detector.", "stretch"):
    others = recovery["forced_stops"] - recovery["while_saving"]
    ui.draw(pictures.blocks(
        recovery["forced_stops"], recovery["while_saving"],
        f"{recovery['forced_stops']} forced stops, {recovery['while_saving']} of them while saving")
        + pictures.key([(f"{recovery['while_saving']} while saving", "acc"),
                        (f"{others} at other moments", "grey")]))
    st.html(f'<p class="m"><b style="color:var(--ink)">{recovery["median_s"]} s</b> typical time '
            "to recover</p>")
    st.page_link(pages["how_it_works"], label="See how it recovers →")

found = (f"all {kafka['found']}" if kafka["found"] == kafka["planted"]
         else f"{kafka['found']} of {kafka['planted']}")
left, right = st.columns([5, 7], gap="small")
with left, ui.card("real", f"{real['rows']:,} real rows, "
                   + ("all explained" if not real["unexplained"]
                      else f"{real['unexplained']:,} not explained"),
                   "Public swap trades, tested on my laptop and not shown online.", "stretch"):
    ui.draw(pictures.split_bar([
        ("Accepted", real["accepted"], "acc"), ("Set aside", real["set_aside"], "amb"),
        ("Duplicates", real["duplicates"], "grey"), ("Missing", real["unexplained"], "red")]))
    st.html(f'<p class="m">{real["accepted"]:,} accepted, {real["set_aside"]:,} set aside with a '
            f'reason, {real["unexplained"]:,} missing</p>')
    st.page_link(pages["data_quality"], label="See the checks →")
with right, ui.card("breaks", "Two systems, one trade, two answers",
                    f"The live detector found {found} planted breaks in the full Kafka test.",
                    "stretch"):
    store = recorded()
    mismatched = [b for b in store.breaks() if b.kind == matcher.MISMATCHED]
    example = min(mismatched, key=lambda b: ("direction" not in b.details, b.opened_at, b.trade_id))
    st.html(pictures.two_answers(two_sides(example, store.copies(example.trade_id))[:1],
                                 pictures.tag("Mismatched", "amb")))
    st.page_link(pages["live_breaks"], label="Open Live breaks →")
