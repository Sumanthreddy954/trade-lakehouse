"""Open and resolved breaks: from the detector on this computer, or from the recording."""

import sqlite3
import time
from contextlib import closing
from html import escape

import streamlit as st
import ui

from lakehouse import pictures, results
from lakehouse.config import live_folder
from lakehouse.live import matcher, recording
from lakehouse.live.storage import SqliteStore
from lakehouse.wording import SYSTEM, duration, resolution, two_sides

KINDS = {  # label and tone. Red and amber only for breaks that still need somebody.
    matcher.MISSING: ("Missing", "red"),
    matcher.MISMATCHED: ("Mismatched", "amb"),
    matcher.CONFLICTING_DUPLICATE: ("Sent twice, differs", "amb"),
    matcher.LATE: ("Late", "calm"),
    matcher.DUPLICATE: ("Sent twice, same values", "calm"),
}
PAGE_SIZE = 10
STALE_MS = 15_000


def note(text: str) -> None:
    st.html(f'<p class="m">{escape(text)}</p>')


def filtered(breaks: list, key: str) -> list:
    counts = {kind: sum(b.kind == kind for b in breaks) for kind in KINDS}
    options = ["all"] + [kind for kind in KINDS if counts[kind]]
    chosen = st.pills(
        "Show", options, default="all", required=True, key=key, label_visibility="collapsed",
        format_func=lambda k: f"All {len(breaks)}" if k == "all" else f"{KINDS[k][0]} {counts[k]}")
    return [b for b in breaks if chosen in ("all", b.kind)]


def show_open(store, breaks: list) -> None:
    if not breaks:
        st.html(pictures.tag("No open breaks", "calm"))
        note("Both systems agree on every trade received so far.")
        return
    shown = filtered(sorted(breaks, key=lambda b: (b.opened_at, b.trade_id)), "open_kind")
    note("Oldest first")
    limit = st.session_state.setdefault("open_limit", PAGE_SIZE)
    cards = []
    for found in shown[:limit]:
        tag = pictures.tag(*KINDS[found.kind])
        open_for = duration(store.checked_until - found.opened_at)
        answers = pictures.two_answers(two_sides(found, store.copies(found.trade_id)), tag)
        cards.append(f'<div class="break"><div><h3>{escape(found.trade_id)}</h3>'
                     f'<p class="m">Open for {open_for}</p><div class="small">{tag}</div></div>'
                     f"<div>{answers}</div></div>")
    st.html("".join(cards))
    if len(shown) > limit and st.button(f"Show {min(PAGE_SIZE, len(shown) - limit)} more"):
        st.session_state.open_limit = limit + PAGE_SIZE
        st.rerun()


def show_resolved(breaks: list) -> None:
    if not breaks:
        note("Nothing has been resolved yet. A late trade moves here when it arrives.")
        return
    shown = filtered(sorted(breaks, key=lambda b: (-b.resolved_at, b.trade_id)), "resolved_kind")
    note("Latest first" + (f". The latest 100 of {len(shown):,}" if len(shown) > 100 else ""))
    st.html(pictures.table(
        ["Trade", "What happened", "How it was resolved", "Was open for"],
        [[b.trade_id, pictures.tag(*KINDS[b.kind]), resolution(b),
          duration(b.resolved_at - b.opened_at)] for b in shown[:100]],
        {"Was open for"}, "Resolved breaks"))


def show(store) -> None:
    breaks = store.breaks()
    waiting = [b for b in breaks if b.resolved_at is None]
    done = [b for b in breaks if b.resolved_at is not None]
    first, second = st.tabs([f"Open {len(waiting):,}", f"Resolved {len(done):,}"], key="state")
    with first:
        show_open(store, waiting)
    with second:
        show_resolved(done)


@st.cache_resource(show_spinner="Replaying the recording...")
def recorded():
    return recording.replay()


def show_detector(store) -> None:
    if not store.checked_until:
        st.warning("The detector has not finished its first check. Is Kafka running?",
                   icon=":material/warning:")
        return
    silent_for = int(time.time() * 1000) - store.checked_until
    if silent_for > STALE_MS:
        st.warning(f"The detector has not checked for {duration(silent_for)}. Start it with "
                   "`lakehouse live watch`. These are its last results.",
                   icon=":material/warning:")
    heard = store.last_arrivals()
    note(" ".join(
        f"{name}: last trade received {duration(store.checked_until - heard[system])} before "
        "the last check." if system in heard else f"{name}: nothing received yet."
        for system, name in SYSTEM.items()))
    show(store)


@st.fragment(run_every=2)
def show_live(path) -> None:
    try:  # here and not in app.py: Streamlit runs this part again on its own
        with closing(SqliteStore.read_only(path)) as store:
            show_detector(store)
    except sqlite3.Error as exc:
        ui.unreadable(exc, "Start the detector again, then reload this page:",
                      "lakehouse live watch")


st.title("Two systems, one trade, two answers", anchor=False)
database = live_folder() / "breaks.sqlite"
source = "recording"
if database.exists():  # only on a computer where the detector has run
    source = st.segmented_control(
        "Source", ["live", "recording"], default="live", required=True,
        format_func={"live": "Live on this computer", "recording": "Recorded demo"}.get)
if source == "live":
    note("Live, with synthetic data. Each card is one trade the two systems do not agree on.")
    show_live(database)
else:
    replayed, file = recorded()
    seconds = file["length"] // 1000
    kafka = results.load()["kafka_test"]
    ui.card("about", "Recorded demo, synthetic data",
            f"Two invented systems sent {len(file['messages'])} messages through Kafka. This page "
            f"replays that {seconds}-second recording with the live detector's own rules, and "
            f"shows how things stood at the end: {len(file['planted'])} breaks were planted, and "
            f"{len(replayed.breaks())} were found. The full Kafka test was larger: "
            f"{kafka['messages']} messages and {kafka['planted']} planted breaks.")
    show(replayed)
