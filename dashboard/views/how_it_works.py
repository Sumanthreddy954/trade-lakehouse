import streamlit as st
import ui

from lakehouse import pictures, results
from lakehouse.live.matcher import Rules
from lakehouse.pictures import Node

recovery = results.load()["recovery"]

st.title("How it works", anchor=False)
st.html('<div class="by sub"><span>Trade reports change after they are sent. This project keeps '
        f'every version. <a href="{ui.REPO}" target="_blank">See the code on GitHub</a></span>'
        "</div>")

with ui.card("daily", "Every day: from files to answers",
             "Each file is loaded once, even if it arrives twice."):
    ui.draw(pictures.flow([
        Node("Trade files", "New reports and\ncorrections", "Zip and CSV", (0, 0), (0, 0)),
        Node("Bronze", "Rows as received", "Python, Parquet", (1, 0), (0, 1)),
        Node("Silver", "Checked, and linked\nto their trade", "dbt and SQL", (2, 0), (0, 2)),
        Node("Gold", "Every version of\nevery trade", "dbt, DuckDB", (3, 0), (0, 3)),
        Node("This dashboard", "Any past day,\nexplained", "Streamlit", (4, 0), (0, 4)),
        Node("Set aside", "Rows that break a\nrule, with the reason", "dbt and SQL",
             (2, 1), (1, 2)),
    ], [(0, 1), (1, 2), (2, 3), (3, 4), (2, 5)],
        "Python loads the trade files into Bronze. dbt checks and links the rows in Silver, sets "
        "aside rows that break a rule, and keeps every version in Gold in DuckDB. This Streamlit "
        "dashboard reads Gold. Airflow in Docker starts these steps every day.",
        band="Airflow in Docker starts these steps daily"))

with ui.card("live", "Live: two systems, compared as trades arrive",
             f"Both sides must arrive within {Rules().time_limit_ms // 1000} seconds and agree."):
    ui.draw(pictures.flow([
        Node("Front office", "Sends its trades\n(synthetic)", "Python", (0, 0), (0, 0)),
        Node("Back office", "Sends its trades\n(synthetic)", "Python", (0, 1), (1, 0)),
        Node("Message log", "One shared clock\nfor both systems", "Kafka in Docker",
             (1, 0.5), (0.5, 1)),
        Node("Detector", "Compares the two\nsides of each trade", "Python", (2, 0.5), (0.5, 2)),
        Node("Saved results", "Trades, breaks and\nreading position", "SQLite",
             (3, 0.5), (0.5, 3)),
        Node("Live breaks", "What still needs\nsomebody", "Streamlit", (4, 0.5), (0.5, 4)),
    ], [(0, 2), (1, 2), (2, 3), (3, 4), (4, 5)],
        "The front office and the back office send trades to Kafka in Docker. The Python detector "
        "compares both sides and saves trades, breaks and its reading position in SQLite. The Live "
        "breaks page, made with Streamlit, reads them."))

left, right = st.columns(2, gap="small")
with left, ui.card("recovery", "How it recovers from a crash", height="stretch"):
    st.html('<p class="p">Trades, breaks and the reading position are saved together, or not at '
            "all. After a crash the detector reads on from the saved position, so nothing is lost "
            f"or counted twice. In a test with {recovery['forced_stops']} forced stops it was "
            f"typically back in {recovery['median_s']} s, and at most in "
            f"{recovery['longest_s']} s.</p>")
with right, ui.card("limits", "What it does not do", height="stretch"):
    st.html('<p class="p">Online it uses synthetic trades only. It compares two systems with one '
            "reader, and sends no alerts. Kafka does not run online, so the Live breaks page shows "
            "a recording there.</p>")

with ui.card("words", "Words used here"):
    st.html(pictures.table(["Word", "Meaning"], [
        ["Notional", "The size of a trade, on which payments are calculated"],
        ["Correction", "A new message that replaces a wrong value"],
        ["Reported in error", "A message saying the trade should never have been reported"],
        ["Break", "A trade that two systems do not agree on"],
    ], set(), "Words"))
