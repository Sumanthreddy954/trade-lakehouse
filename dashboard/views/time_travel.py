from datetime import timedelta

import streamlit as st
import ui

from lakehouse import pictures, report, results
from lakehouse.wording import exact, explain, left_out, short

st.title("What did we report, and what do we know now?", anchor=False)
ui.intro("Choose a group of trades and a day. Every figure below follows.")

with ui.connect() as con:
    def column(sql: str, **values) -> list:
        return [row[0] for row in con.execute(sql, values or None).fetchall()]

    days = column("SELECT DISTINCT report_date FROM gold.rpt_restatements "
                  "WHERE currency IS NOT NULL ORDER BY 1")
    if not days:
        ui.no_trades()
    with ui.card("choices"):
        first, second, third, fourth = st.columns([1, 1, 1, 1.5])
        day = first.selectbox("Reported on", days, format_func=ui.day)
        assets = column("SELECT DISTINCT asset_class FROM gold.rpt_restatements WHERE report_date ="
                        " $day AND currency IS NOT NULL ORDER BY asset_class DESC", day=day)
        asset = second.selectbox("Asset class", assets, format_func=ui.asset)
        currencies = column("SELECT currency FROM gold.rpt_restatements WHERE report_date = $day "
                            "AND asset_class = $asset AND currency IS NOT NULL "
                            "ORDER BY currency = 'USD' DESC, currency", day=day, asset=asset)
        currency = third.selectbox("Currency", currencies)
        counts = dict(report.trades_of_group(con, day, asset, currency))
        trade = fourth.selectbox(
            "Trade to follow", list(counts),
            format_func=lambda t: f"{t} ({counts[t]} version{'' if counts[t] == 1 else 's'})",
            help="Up to 50 trades, those that changed on the most days first.")

        latest = column("SELECT max(valid_from) FROM gold.fct_trade_versions")[0]
        known_on = latest
        if latest > day:
            known_on = st.select_slider(
                "What did we know at the end of this day?",
                [day + timedelta(days=n) for n in range((latest - day).days + 1)],
                value=latest, format_func=ui.day)
        else:
            st.html('<p class="m">This is the latest day, so nothing can have changed yet.</p>')

    versions = report.trade_history(con, trade)
    picture = pictures.timeline(versions, latest, known_on, width=800)
    ui.draw(f'<div class="panel">{picture}</div>')

    now_label = "Known now" if known_on == latest else f"Known {known_on.day} {known_on:%b}"
    figures = report.then_and_now(con, day, asset, currency, known_on)
    who = (f"The one {ui.group(asset, currency).removesuffix('s')}" if figures.trades == 1
           else f"All {figures.trades:,} {ui.group(asset, currency)}")
    when = "Today it is" if known_on == latest else f"On {known_on.day} {known_on:%B} it was"
    with ui.card("then-now", f"{day.day} {day:%B} was reported as {short(figures.original)}. "
                             f"{when} {short(figures.current)}.",
                 f"{who} first reported that day. "
                 "A trade counts as zero from the day it ends."):
        ui.draw(pictures.bridge(figures, currency, now_label))
        st.markdown(explain(figures.corrections, figures.errors, figures.ended,
                            figures.lifecycle))
        if missing := left_out(figures.unknown_then, figures.unknown_now, now_label):
            st.html(f'<p class="m">{missing}</p>')
        amount = f"Amount, {currency}"

        def change(value):
            return ("+" if value > 0 else "") + exact(value)

        st.html(pictures.table(["Step", "What it means", amount], [
            ["Reported then", "The total at the end of the first day", exact(figures.original)],
            ["Corrections", "A wrong value was replaced", change(figures.corrections)],
            ["Errors", "The trade should never have been reported", change(figures.errors)],
            ["Ended", "The trade is over, so it counts as zero", change(figures.ended)],
            ["Real changes", "The trade itself changed. Nothing was wrong",
             change(figures.lifecycle)],
            [now_label, "The sum of the rows above", exact(figures.current)],
        ], {amount}, "Exact amounts"))

    with ui.card("versions", f"Every version of trade {trade}",
                 "All of them are kept, so any past answer can be repeated."):
        rows = []
        for number, version in enumerate(versions):
            text = pictures.event(version)
            if number == 0:
                text = "First reported"
            elif version.action in pictures.MISTAKES:
                text = pictures.tag(text, "amb")
            rows.append([ui.day(version.known_from), text,
                         pictures.amount_in_full(version)])
        st.html(pictures.table(["Known from", "What happened", "Notional"], rows, {"Notional"},
                               "Versions of the trade"))

    with ui.card("speed"):
        measured = results.load()
        speed, large = measured["as_of_ms"], measured["large_sample"]
        next_best = min(speed["correlated_subquery"], speed["window_function"])
        st.html(f'<h2>A past answer in {speed["stored_date_ranges"]} ms</h2><p class="m">Measured '
                f'on my laptop with synthetic data: {large["trade_versions"]:,} trade versions. '
                f'The next best method took {next_best} ms.</p>')

    with st.expander(f"All active trades, as known at the end of {ui.day(known_on)}"):
        known = con.execute(report.AS_OF_SQL, {"day": known_on}).fetchall()
        st.html(pictures.table(
            ["Asset class", "Trades", "Left out, amount unknown", "Notional"],
            [[ui.asset(row[0]), f"{row[2]:,}", f"{row[4]:,}", exact(row[3], row[1] or "")]
             for row in known],
            {"Trades", "Left out, amount unknown", "Notional"}, "All active trades"))
