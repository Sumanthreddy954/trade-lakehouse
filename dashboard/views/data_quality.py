import streamlit as st
import ui

from lakehouse import pictures, report, results

REASONS = {  # rule: what is wrong, why it matters
    "missing_dissemination_id": ("No message ID", "It cannot be told apart from other messages"),
    "missing_original_id": ("No original ID on a change", "We cannot tell which trade it changes"),
    "unknown_action_type": ("Unknown action", "We do not know what to do with it"),
    "missing_currency": ("No currency", "The amount has no meaning"),
    "invalid_notional": ("Notional missing or not valid", "There is nothing to add up"),
    "invalid_event_timestamp": ("Event time not readable", "The order of events is lost"),
    "execution_after_report_date": ("Executed after the report date",
                                    "A trade cannot be reported before it happens"),
    "expiration_before_effective": ("Ends before it starts", "The dates contradict each other"),
}

totals = report.summary(ui.paths())
missing = totals["breaks"]
st.title(f"{missing:,} rows are not accounted for." if missing
         else "Every row we received is accounted for.", anchor=False)
checked = "the one file" if totals["files"] == 1 else f"each of the {totals['files']:,} files"
ui.intro(f"Checked for {checked}. The build fails if a single row goes "
         "missing.")

with ui.card("rows"):
    parts = [("Accepted", totals["accepted"], "acc"), ("Set aside", totals["quarantined"], "amb"),
             ("Duplicates", totals["duplicates"], "grey")]
    if missing:
        parts.append(("Unexplained", missing, "red"))
    sums = [("Received", totals["source_rows"], "")] + [
        (f"{'=' if i == 0 else '+'} {name.lower()}", count, color)
        for i, (name, count, color) in enumerate(parts)]
    ui.draw('<div class="sum">' + "".join(
        f"<div><span>{name}</span><b>{count:,}</b></div>" for name, count, _ in sums) + "</div>"
        + pictures.split_bar(parts)
        + pictures.key([(name, color) for name, _, color in parts]))
    st.html(pictures.tag(f"{missing:,} rows unexplained", "red") if missing
            else pictures.tag("0 rows unexplained", "calm"))

real = results.load()["real_data"]
if st.session_state.source == "sample":
    with ui.card("real", f"The same check on {real['rows']:,} real public rows",
                 f"{real['accepted']:,} accepted, {real['set_aside']:,} set aside, "
                 f"{real['unexplained']:,} unexplained. Tested on my laptop, and not shown "
                 "online."):
        pass

with ui.connect() as con:
    reasons = con.execute("SELECT reason, sum(failures)::INT FROM gold.rpt_data_quality "
                          "GROUP BY 1 ORDER BY 2 DESC, 1").fetchall()
    files = con.execute("""
        SELECT report_date, asset_class, source_rows, accepted_rows, quarantined_rows,
               duplicate_rows, row_break
        FROM gold.rpt_reconciliation ORDER BY row_break <> 0 DESC, 1, 2""").fetchall()
    unknown = con.execute("SELECT count(*) FROM gold.fct_trade_versions WHERE is_current "
                          "AND trade_status = 'ACTIVE' AND is_notional_unknown").fetchone()[0]

if reasons:
    both = sum(n for _, n in reasons) != totals["quarantined"]
    with ui.card("reasons", f"Why {totals['quarantined']:,} rows were set aside",
                 "They are kept with their reason, not deleted."
                 + (" A row that breaks two rules is listed under both." if both else "")):
        st.html(pictures.table(
            ["What is wrong", "Why it matters", "Rows"],
            [[*REASONS.get(r, (r.replace("_", " ").capitalize(), "")), f"{n:,}"]
             for r, n in reasons], {"Rows"}, "Reasons"))
else:
    ui.card("reasons", "No rows were set aside", "No row broke a rule.")

FIRST = 10


def switch():
    st.session_state.all_files = not st.session_state.get("all_files")


whole = len(files) <= FIRST or st.session_state.get("all_files", False)
shown = files if whole else files[:FIRST]
who = "No open trade has" if not unknown else (
    "1 open trade has" if unknown == 1 else f"{unknown:,} open trades have")
with ui.card("unknown", f"{who} an unknown amount",
             "The file has no amount, or says that it is not available yet. Such a trade is kept, "
             "and every total leaves it out until the amount arrives." if unknown else
             "A trade without an amount, or with one that is not available yet, is counted here."):
    pass

which = ("The only file" if len(files) == 1
         else f"{'All' if whole else f'The first {FIRST} of'} {len(files)} files")
order = (". Those with missing rows come first, then the oldest." if missing
         else "." if len(files) == 1 else ", oldest first.")
with ui.card("files", "File by file", which + order):
    names = ["Received", "Accepted", "Set aside", "Duplicates", "Unexplained"]
    st.html(pictures.table(
        ["Report date", "Asset class", *names],
        [[ui.day(row[0]), ui.asset(row[1]), *(f"{n:,}" for n in row[2:])] for row in shown],
        set(names), "Row counts for each file", whole=True))
    if len(files) > FIRST:
        st.button(f"Show only {FIRST}" if whole else f"Show all {len(files)} files",
                  on_click=switch)
