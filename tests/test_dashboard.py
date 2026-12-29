import json
import re
import shutil
import sys
import time
import tomllib
from datetime import timedelta
from html import unescape

import duckdb
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from lakehouse import report, results
from lakehouse.config import REPO_ROOT
from lakehouse.live import recording
from lakehouse.live.matcher import SYSTEMS, Matcher
from lakehouse.live.storage import SqliteStore
from lakehouse.wording import brief, duration, exact, explain, short, signed, two_sides

DASHBOARD = REPO_ROOT / "dashboard"
PAGES = ["overview", "time_travel", "data_quality", "live_breaks", "how_it_works"]


@pytest.fixture
def folder(built, tmp_path, monkeypatch):
    """What the online app has: the finished sample, and no Kafka library."""
    shutil.copytree(built[0].base, tmp_path / "sample")
    monkeypatch.setenv("LAKEHOUSE_DATA", str(tmp_path))
    monkeypatch.syspath_prepend(str(DASHBOARD))
    monkeypatch.setitem(sys.modules, "confluent_kafka", None)
    for name in ("broker", "consumer", "commands"):
        monkeypatch.delitem(sys.modules, f"lakehouse.live.{name}", raising=False)
    return tmp_path


def open_page(name):
    app = AppTest.from_file(str(DASHBOARD / "app.py"), default_timeout=60).run()
    if name != "overview":
        app.switch_page(f"views/{name}.py").run()
    assert not app.exception
    return app


def ask(folder, sql, *values):
    with duckdb.connect(str(folder / "sample" / "lakehouse.duckdb"), read_only=True) as con:
        return con.execute(sql, values).fetchall()


def html(app):
    return "\n".join([m.value for m in app.markdown] + [e.proto.body for e in app.get("html")])


def text(app):
    """The words on the page, without the names that pictures carry for hovering."""
    page = re.sub(r"<title>.*?</title>", "", html(app))
    return " ".join(unescape(re.sub(r"<[^>]+>", " ", page)).split())


def rows(app, label):
    """The rows of the table with this name."""
    table = re.search(rf'aria-label="{label}"><table>.*?<tbody>(.*?)</tbody>', html(app), re.S)[1]
    return [[unescape(re.sub(r"<[^>]+>", "", cell)) for cell in re.findall("<td.*?</td>", row)]
            for row in re.findall("<tr>.*?</tr>", table)]


def test_a_database_built_by_older_code_is_built_again(folder):
    """The online server keeps its files when a new version arrives. Version 1 left a database
    without the tables that version 2 reads."""
    database = folder / "sample" / "lakehouse.duckdb"
    with duckdb.connect(str(database)) as con:
        con.execute("DROP TABLE gold.fct_notional_changes")
    (folder / "sample" / "built_by.txt").unlink(missing_ok=True)
    app = open_page("overview")
    assert not app.error
    assert "Reported then" in text(app)
    finished = database.stat().st_mtime_ns
    st.cache_resource.clear()  # as after a restart
    assert not open_page("overview").error
    assert database.stat().st_mtime_ns == finished, "it was built again without a reason"


@pytest.mark.parametrize("name", PAGES)
def test_every_page_works_without_kafka(folder, name):
    app = open_page(name)
    assert app.title
    assert not app.error


def test_overview_matches_the_database_and_the_results_file(folder):
    app = open_page("overview")
    day, original, corrections, errors, ended, lifecycle, current = ask(folder, """
        SELECT report_date, original_notional, correction_change, error_change, ended_change,
               lifecycle_change, current_notional
        FROM gold.rpt_restatements WHERE asset_class = 'RATES' AND currency = 'USD'
        ORDER BY report_date LIMIT 1""")[0]
    page = text(app)
    assert (f"{day.day} {day:%B} was reported as {short(original)}. Today it is {short(current)}. "
            f"US dollar rates trades. {brief(corrections, errors, ended, lifecycle)}") in page
    assert (f"Reported then {short(original)} Corrections {signed(corrections)} "
            f"Errors {signed(errors)} Ended {signed(ended)} Real changes {signed(lifecycle)} "
            f"Known now {short(current)}") in page
    measured = results.load()
    stops, real = measured["recovery"], measured["real_data"]
    assert f"Force-stopped {stops['forced_stops']} times" in page
    assert f"{stops['while_saving']} while saving" in page
    assert f"{stops['forced_stops'] - stops['while_saving']} at other moments" in page
    assert f"{stops['median_s']} s typical time to recover" in page
    assert f"{real['rows']:,} real rows, all explained" in page
    assert f"{real['accepted']:,} accepted, {real['set_aside']:,} set aside" in page
    assert f"found all {measured['kafka_test']['planted']} planted breaks" in page
    assert "Built by M Sumanth Reddy" in page and "github.com/Sumanthreddy954" in html(app)
    assert "The data shown here is synthetic" in page


def test_overview_timeline_shows_a_trade_from_the_database(folder):
    page = text(open_page("overview"))
    day, amount = re.search(r"what did we know on (.+?)\? (\S+) for this one trade", page).groups()
    known = {(f"{d.day} {d:%B}", short(n)) for d, n in ask(folder, """
        SELECT day::DATE, effective_notional
        FROM gold.fct_trade_versions, generate_series(DATE '2026-01-01', DATE '2026-02-28',
                                                      INTERVAL 1 DAY) AS days(day)
        WHERE valid_from <= day AND (valid_to IS NULL OR valid_to > day)""")}
    assert (day, amount) in known
    assert amount != "0"  # an ended trade is a poor first example


def test_time_travel_figures_match_the_gold_report_for_every_group(folder):
    groups = ask(folder, """
        SELECT report_date, asset_class, currency, trades, original_notional, correction_change,
               error_change, ended_change, lifecycle_change, current_notional
        FROM gold.rpt_restatements WHERE currency IS NOT NULL""")
    assert len(groups) > 10
    latest = ask(folder, "SELECT max(valid_from) FROM gold.fct_trade_versions")[0][0]
    with duckdb.connect(str(folder / "sample" / "lakehouse.duckdb"), read_only=True) as con:
        for day, asset, currency, *figures in groups:
            found = report.then_and_now(con, day, asset, currency, latest)
            assert [found.trades, found.original, found.corrections, found.errors,
                    found.ended, found.lifecycle, found.current] == figures


def test_time_travel_shows_the_chosen_group_and_day(folder):
    app = open_page("time_travel")
    day, asset, currency = ask(folder, """
        SELECT report_date, asset_class, currency FROM gold.rpt_restatements
        WHERE currency IS NOT NULL AND asset_class <> 'RATES' AND correction_change <> 0
          AND report_date < (SELECT max(report_date) FROM gold.rpt_restatements)
        ORDER BY ALL LIMIT 1""")[0]
    app.selectbox[0].set_value(day).run()
    app.selectbox[1].set_value(asset).run()
    app.selectbox[2].set_value(currency).run()
    latest = ask(folder, "SELECT max(valid_from) FROM gold.fct_trade_versions")[0][0]
    days = [day + timedelta(days=n) for n in range((latest - day).days + 1)]
    for known_on in days:
        app.select_slider[0].set_value(known_on).run()
        assert not app.exception
        # An independent way to the same figure: the versions in force at the end of that day.
        known = ask(folder, """
            WITH firsts AS (
                SELECT trade_id, min(valid_from) AS day
                FROM gold.fct_trade_versions WHERE NOT is_orphan GROUP BY 1)
            SELECT coalesce(sum(v.effective_notional), 0)
            FROM gold.fct_trade_versions v JOIN firsts USING (trade_id)
            WHERE firsts.day = ? AND v.asset_class = ? AND v.currency = ? AND NOT v.is_orphan
              AND v.valid_from <= ? AND (v.valid_to IS NULL OR v.valid_to > ?)""",
                    day, asset, currency, known_on, known_on)[0][0]
        page = text(app)
        when = "Today it is" if known_on == latest else f"On {known_on.day} {known_on:%B} it was"
        assert f"{when} {short(known)}." in page
        assert rows(app, "Exact amounts")[-1][2] == exact(known)
        assert f"what did we know on {known_on.day} {known_on:%B}?" in page  # the timeline


def test_time_travel_shows_each_step_exactly(folder):
    app = open_page("time_travel")
    steps = ask(folder, """
        SELECT original_notional, correction_change, error_change, ended_change,
               lifecycle_change, current_notional
        FROM gold.rpt_restatements WHERE asset_class = 'RATES' AND currency = 'USD'
        ORDER BY report_date LIMIT 1""")[0]
    shown = [row[2].lstrip("+") for row in rows(app, "Exact amounts")]
    assert shown == [exact(n) for n in steps]
    assert explain(*steps[1:5]).replace("**", "") in text(app).replace("**", "")
    speed = results.load()["as_of_ms"]["stored_date_ranges"]
    assert re.search(rf"in {speed} ms Measured on my laptop with synthetic data", text(app))


def test_time_travel_follows_one_trade(folder):
    app = open_page("time_travel")
    trade = app.selectbox[3].value
    history = ask(folder, """
        SELECT effective_notional, currency, is_notional_unknown AND trade_status = 'ACTIVE'
        FROM gold.fct_trade_versions WHERE trade_id = ? ORDER BY version_number""", trade)
    assert len(history) > 1
    assert [row[2] for row in rows(app, "Versions of the trade")] == [
        "Unknown" if unknown else exact(n, c or "") for n, c, unknown in history]


def test_an_unknown_amount_is_said_to_be_unknown(folder):
    """The official code is all nines. No page may show it as a number."""
    trade, day, asset, currency = ask(folder, """
        SELECT trade_id, first_reported_on, asset_class, currency FROM gold.fct_notional_changes
        WHERE unknown_change = -1 ORDER BY ALL LIMIT 1""")[0]
    app = open_page("time_travel")
    app.selectbox[0].set_value(day).run()
    app.selectbox[1].set_value(asset).run()
    app.selectbox[2].set_value(currency).run()
    app.selectbox[3].set_value(trade).run()
    app.select_slider[0].set_value(day).run()
    assert f"what did we know on {day.day} {day:%B}? Unknown for this one trade" in text(app)
    history = rows(app, "Versions of the trade")
    assert history[0][2] == "Unknown" and history[1][2].endswith(f" {currency}")
    then = ask(folder, """
        SELECT trades_unknown_then FROM gold.rpt_restatements
        WHERE report_date = ? AND asset_class = ? AND currency = ?""", day, asset, currency)[0][0]
    assert f"Left out because the amount is unknown: {then} trade" in text(app)
    count = ask(folder, """SELECT count(*) FROM gold.fct_trade_versions
                WHERE is_current AND trade_status = 'ACTIVE' AND is_notional_unknown""")[0][0]
    assert count > 0
    assert f"{count} open trades have an unknown amount" in text(open_page("data_quality"))
    for page in [app, *map(open_page, PAGES)]:
        assert not re.search(r"99,?999,?999,?999,?999|100,?000,?000,?000,?000|100,000,000T",
                             html(page))


def test_data_quality_matches_the_database(folder):
    app = open_page("data_quality")
    received, accepted, aside, duplicates, unexplained = ask(folder, """
        SELECT sum(source_rows), sum(accepted_rows), sum(quarantined_rows), sum(duplicate_rows),
               sum(abs(row_break)) FROM gold.rpt_reconciliation""")[0]
    page = text(app)
    assert (f"Received {received:,} = accepted {accepted:,} + set aside {aside:,} "
            f"+ duplicates {duplicates:,}") in page
    assert (f'aria-label="{accepted:,} accepted, {aside:,} set aside, {duplicates:,} '
            'duplicates"') in html(app)
    assert received == accepted + aside + duplicates
    assert unexplained == 0
    assert "0 rows unexplained" in text(app)
    shown = sorted(int(row[2].replace(",", "")) for row in rows(app, "Reasons"))
    assert shown == sorted(n for _, n in ask(
        folder, "SELECT reason, sum(failures)::INT FROM gold.rpt_data_quality GROUP BY 1"))
    count = ask(folder, "SELECT count(*) FROM gold.rpt_reconciliation")[0][0]
    assert count > 10 == len(rows(app, "Row counts for each file"))
    assert f"The first 10 of {count} files, oldest first." in page
    assert f"for each of the {count} files" in page
    show = next(b for b in app.button if b.label == f"Show all {count} files")
    show.click().run()
    assert f"All {count} files, oldest first." in text(app)
    files = rows(app, "Row counts for each file")
    assert len(files) == count
    assert sum(int(row[2].replace(",", "")) for row in files) == received


def test_data_quality_keeps_the_counts_apart_and_says_when_rows_are_missing(folder):
    with duckdb.connect(str(folder / "sample" / "lakehouse.duckdb")) as con:
        con.execute("""
            CREATE TABLE gold.changed AS
            SELECT * REPLACE (100 AS source_rows, 80 AS accepted_rows, 11 AS quarantined_rows,
                              7 AS duplicate_rows, 2 AS row_break)
            FROM gold.rpt_reconciliation LIMIT 1""")
        kind = con.execute("SELECT table_type FROM information_schema.tables WHERE "
                           "table_name = 'rpt_reconciliation'").fetchone()[0]
        con.execute(f"DROP {'VIEW' if kind == 'VIEW' else 'TABLE'} gold.rpt_reconciliation")
        con.execute("ALTER TABLE gold.changed RENAME TO rpt_reconciliation")
    app = open_page("data_quality")
    assert ("Received 100 = accepted 80 + set aside 11 + duplicates 7 + unexplained 2"
            ) in text(app)
    assert app.title[0].value == "2 rows are not accounted for."
    assert "2 rows unexplained" in text(app)
    assert not any("Show all" in b.label for b in app.button)  # one file: nothing is hidden


def test_a_file_with_missing_rows_is_never_hidden(folder):
    with duckdb.connect(str(folder / "sample" / "lakehouse.duckdb")) as con:
        con.execute("""
            CREATE TABLE gold.changed AS SELECT * REPLACE (
                CASE WHEN source_file = max(source_file) OVER () THEN 3 ELSE 0 END AS row_break)
            FROM gold.rpt_reconciliation""")
        con.execute("DROP TABLE gold.rpt_reconciliation")
        con.execute("ALTER TABLE gold.changed RENAME TO rpt_reconciliation")
    app = open_page("data_quality")
    assert rows(app, "Row counts for each file")[0][-1] == "3"
    assert "files. Those with missing rows come first, then the oldest." in text(app)


def test_one_file_and_one_trade_are_not_called_all(folder):
    with duckdb.connect(str(folder / "sample" / "lakehouse.duckdb")) as con:
        con.execute("DELETE FROM gold.rpt_reconciliation WHERE source_file <> ("
                    "SELECT min(source_file) FROM gold.rpt_reconciliation)")
        keep = con.execute("""
            SELECT trade_id FROM gold.fct_notional_changes WHERE currency = 'USD'
            AND step = 'reported' AND change > 0 ORDER BY 1 LIMIT 1""").fetchone()[0]
        for table in ("fct_notional_changes", "fct_trade_versions"):
            con.execute(f"DELETE FROM gold.{table} WHERE trade_id <> ?", [keep])
        con.execute("DELETE FROM gold.rpt_restatements WHERE (report_date, asset_class, currency) "
                    "NOT IN (SELECT first_reported_on, asset_class, currency "
                    "FROM gold.fct_notional_changes)")
    quality = text(open_page("data_quality"))
    assert "Checked for the one file" in quality and "The only file" in quality
    assert "No open trade has an unknown amount" in quality and "Such a trade" not in quality
    travel = text(open_page("time_travel"))
    assert "All 1 " not in travel and "trade first reported that day" in travel


def test_the_recording_gives_exactly_the_planted_breaks():
    store, recorded = recording.replay()
    assert {(b.trade_id, b.kind, b.system) for b in store.breaks()} == {
        tuple(planted) for planted in recorded["planted"]}
    assert len(store.breaks()) == len(recorded["planted"]) > 0


def test_live_breaks_shows_the_recording_online(folder):
    app = open_page("live_breaks")
    breaks = recording.replay()[0].breaks()
    waiting = sum(b.resolved_at is None for b in breaks)
    assert [t.label for t in app.tabs] == [f"Open {waiting}", f"Resolved {len(breaks) - waiting}"]
    page = text(app)
    assert "Recorded demo, synthetic data" in page
    planted = results.load()["kafka_test"]["planted"]
    assert f"{planted} planted breaks" in page
    assert " ago" not in page
    assert len(rows(app, "Resolved breaks")) == len(breaks) - waiting
    assert html(app).count('class="break"') == 10


def test_live_breaks_shows_both_answers_oldest_first(folder):
    app = open_page("live_breaks")
    store, _ = recording.replay()
    waiting = sorted((b for b in store.breaks() if b.resolved_at is None),
                     key=lambda b: (b.opened_at, b.trade_id))[:10]
    cards = html(app).split('class="break"')[1:]
    for found, card in zip(waiting, cards, strict=True):
        assert found.trade_id in card
        for left, left_value, right, right_value in two_sides(found, store.copies(found.trade_id)):
            for part in (left, left_value, right, right_value):
                assert part in card


def live_database(folder, checked_until):
    """The recording, as the detector would have saved it on this computer."""
    recorded = json.loads(recording.FILE.read_text(encoding="utf-8"))
    start = checked_until - recorded["length"]
    (folder / "live").mkdir()
    store = SqliteStore(folder / "live" / "breaks.sqlite")
    matcher = Matcher(store)
    with store.transaction():
        for system, partition, offset, at, payload in recorded["messages"]:
            matcher.receive(system, partition, offset, start + at, payload.encode())
        matcher.check_missing(checked_until)
    counts, heard = store.counts(), store.last_arrivals()
    store.close()
    return counts, heard


def test_live_breaks_shows_the_detector_on_this_computer(folder):
    now = int(time.time() * 1000)
    (waiting, done), heard = live_database(folder, now)
    app = open_page("live_breaks")
    assert [t.label for t in app.tabs] == [f"Open {waiting}", f"Resolved {done}"]
    assert set(heard) == set(SYSTEMS)
    assert f"last trade received {duration(now - heard['front_office'])} before" in text(app)
    assert not app.warning


def test_live_breaks_warns_when_the_detector_has_stopped(folder):
    live_database(folder, int(time.time() * 1000) - 600_000)
    assert "has not checked for 10 min" in open_page("live_breaks").warning[0].value


def test_a_broken_database_gives_a_clear_message(folder):
    (folder / "sample" / "lakehouse.duckdb").write_bytes(b"not a database" * 100)
    app = open_page("overview")
    assert "could not be read" in app.error[0].value
    assert "lakehouse demo" in app.code[0].value
    assert not open_page("live_breaks").error


def test_a_broken_live_database_gives_a_clear_message(folder):
    (folder / "live").mkdir()
    (folder / "live" / "breaks.sqlite").write_bytes(b"not a database" * 100)
    app = open_page("live_breaks")
    assert "could not be read" in app.error[0].value
    assert not app.exception


def test_a_detector_that_never_finished_a_check_shows_no_results(folder):
    (folder / "live").mkdir()
    SqliteStore(folder / "live" / "breaks.sqlite").close()
    app = open_page("live_breaks")
    assert "has not finished its first check" in app.warning[0].value
    assert not app.tabs and "Both systems agree" not in text(app)


@pytest.mark.parametrize("name", ["overview", "time_travel"])
def test_pages_without_trades_say_so(folder, name):
    with duckdb.connect(str(folder / "sample" / "lakehouse.duckdb")) as con:
        for table in ("fct_trade_versions", "fct_notional_changes", "rpt_restatements"):
            con.execute(f"CREATE TABLE empty AS SELECT * FROM gold.{table} LIMIT 0")
            kind = con.execute("SELECT table_type FROM information_schema.tables "
                               f"WHERE table_name = '{table}'").fetchall()[0][0]
            con.execute(f"DROP {'VIEW' if kind == 'VIEW' else 'TABLE'} gold.{table}")
            con.execute(f"CREATE TABLE gold.{table} AS SELECT * FROM empty")
            con.execute("DROP TABLE empty")
    app = open_page(name)
    assert "There are no trades yet" in app.info[0].value
    assert not app.exception


def test_the_theme_follows_the_visitor_and_brings_its_own_fonts():
    config = tomllib.loads((REPO_ROOT / ".streamlit" / "config.toml").read_text(encoding="utf-8"))
    theme = config["theme"]
    assert "base" not in theme  # setting it would force light or dark on everybody
    assert theme["light"].keys() == theme["dark"].keys()
    for face in theme["fontFaces"]:
        assert (DASHBOARD / face["url"].removeprefix("app/")).is_file()
    assert "SIL Open Font License" in (
        DASHBOARD / "static" / "IBMPlexSans-LICENSE.txt").read_text(encoding="utf-8")


def test_streamlit_and_the_style_sheet_use_the_same_colours():
    theme = tomllib.loads((REPO_ROOT / ".streamlit" / "config.toml").read_text())["theme"]
    css = (DASHBOARD / "style.css").read_text(encoding="utf-8")
    for option, name in {"primaryColor": "acc", "backgroundColor": "bg", "textColor": "ink",
                         "secondaryBackgroundColor": "soft", "borderColor": "line",
                         "grayTextColor": "mut", "orangeBackgroundColor": "ambs"}.items():
        light, dark = re.search(rf"--{name}: light-dark\((#\w+), (#\w+)\)", css).groups()
        assert theme["light"][option].lower() == light
        assert theme["dark"][option].lower() == dark


def test_dark_backgrounds_are_neutral():
    css = (DASHBOARD / "style.css").read_text(encoding="utf-8")
    for name in ("bg", "card", "soft", "line", "hero", "hl", "seg", "grey"):
        dark = re.search(rf"--{name}: light-dark\(#\w+, #(\w+)\)", css)[1]
        assert dark[:2] == dark[2:4] == dark[4:], name
