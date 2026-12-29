import csv
import io
import shutil
import zipfile
from collections import defaultdict
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from lakehouse import ingest, pictures, report, transform
from lakehouse.benchmark import benchmark
from lakehouse.config import REQUIRED_COLUMNS, Paths
from lakehouse.sample import BAD_ROW_REASONS, business_days

# CFTC technical specification for parts 43 and 45, footnote 50: the amount is not available.
UNKNOWN = "99,999,999,999,999,999,999.99999"


def query(paths, sql):
    with report.connect(paths) as con:
        return con.execute(sql).fetchall()


def test_finds_exactly_the_planted_defects(built):
    paths, truth = built
    found = dict(query(
        paths, "SELECT reason, sum(failures)::INT FROM gold.rpt_data_quality GROUP BY 1"))
    assert found == truth["quarantined"]
    assert set(found) == set(BAD_ROW_REASONS)
    summary = report.summary(paths)
    assert summary["duplicates"] == truth["duplicates"]
    assert summary["source_rows"] == truth["rows"]
    assert summary["breaks"] == 0


def test_real_world_cases_survive_to_gold(built):
    """Shapes first seen in the public files: valid rows that are easy to lose or misread."""
    paths, truth = built
    names_itself, closed, changed_after = query(paths, """
        SELECT count(*) FILTER (WHERE m.message_id = m.original_message_id),
               count(*) FILTER (WHERE f.is_current AND f.trade_status = 'TERMINATED'
                                AND f.event_at < f.valid_from - INTERVAL 1 YEAR
                                AND f.notional = 0),
               count(*) FILTER (WHERE f.is_current AND f.trade_status = 'TERMINATED'
                                AND f.action_type = 'MODI' AND f.notional > 0)
        FROM gold.fct_trade_versions f JOIN silver.message_outcomes m USING (message_id)
        WHERE m.outcome = 'accepted'""")[0]
    # A trade whose currency changed: on its first day, or on a later one.
    moved = dict(query(paths, """
        WITH v AS (SELECT *, min(valid_from) OVER (PARTITION BY trade_id) AS first_day
                   FROM gold.fct_trade_versions)
        SELECT last_day > first_day, count(*) FROM (
            SELECT first_day, max(valid_from) AS last_day FROM v
            GROUP BY trade_id, first_day HAVING count(DISTINCT currency) > 1)
        GROUP BY 1"""))
    revived = query(paths, """
        SELECT count(*) FROM gold.fct_trade_versions
        WHERE is_current AND action_type = 'REVI' AND trade_status = 'ACTIVE'""")[0][0]
    # The end of a trade came with an unknown amount and no currency. It must not be set aside.
    ended_unknown = query(paths, f"""
        SELECT count(*) FROM gold.fct_trade_versions f JOIN silver.message_outcomes m
            ON f.message_id = m.message_id AND m.outcome = 'accepted'
        WHERE f.is_current AND f.trade_status = 'TERMINATED' AND m.currency IS NULL
          AND m.notional_raw = '{UNKNOWN}'""")[0][0]
    became_known = query(paths, """
        SELECT count(*) FROM (
            SELECT is_notional_unknown, effective_notional,
                   lag(is_notional_unknown) OVER trade AS was
            FROM gold.fct_trade_versions
            WINDOW trade AS (PARTITION BY trade_id ORDER BY version_number))
        WHERE was AND NOT is_notional_unknown AND effective_notional > 0""")[0][0]
    assert truth["real_world_cases"] == {
        "ended_with_unknown_amount": ended_unknown, "unknown_amount_became_known": became_known,
        "names_itself": names_itself, "closed_with_old_event_time": closed,
        "changed_after_ending": changed_after, "currency_corrected_same_day": moved[False],
        "currency_corrected_later": moved[True], "ended_then_brought_back": revived}
    assert all(truth["real_world_cases"].values())


def steps_worked_out_by_hand(paths, known_on):
    """The same report as the pages show, built in Python from the accepted messages. It shares no
    SQL with the models. An amount belongs to one trade and one currency, and to nothing else."""
    messages = defaultdict(list)
    for trade, *message in query(paths, """
            SELECT c.trade_id, m.report_date, m.message_id::HUGEINT, m.action_type, m.asset_class,
                   m.currency, m.notional_raw
            FROM silver.message_outcomes m JOIN silver.message_chains c USING (message_id)
            WHERE m.outcome = 'accepted'"""):
        messages[trade].append(message)
    groups = defaultdict(lambda: defaultdict(int))
    for history in messages.values():
        history.sort()
        first_day = history[0][0]
        if history[0][2] not in ("NEWT", "PRTO") or first_day > known_on:
            continue
        state, held = "open", {}  # held: currency -> amount
        in_doubt = False
        for day, _, action, asset, currency, written in history:
            if day > known_on:
                break
            before, was = held, state
            state = {"TERM": "ended", "EROR": "error", "REVI": "open"}.get(action, state)
            amount = Decimal((written or "0").replace(",", "").rstrip("+"))
            no_amount = written in (None, UNKNOWN)
            held = {currency: amount if state == "open" and not no_amount else Decimal(0)}
            was_in_doubt, in_doubt = in_doubt, state == "open" and no_amount
            if "error" in (state, was):
                step = "error"
            elif "ended" in (state, was):
                step = "ended"
            else:
                step = "correction" if action == "CORR" else "real"
            for name in {*before, *held}:
                change = held.get(name, 0) - before.get(name, 0)
                groups[first_day, asset, name]["then" if day == first_day else step] += change
                groups[first_day, asset, name]["now"] += change
            # No synthetic trade changes currency while its amount is unknown.
            for when in ("unknown now", *(["unknown then"] if day == first_day else [])):
                groups[first_day, asset, currency][when] += in_doubt - was_in_doubt
    return {key: dict(steps) for key, steps in groups.items() if any(steps.values())}


@pytest.mark.parametrize("day", business_days(6))
def test_every_step_is_right_for_every_group_and_day(built, day):
    paths, _ = built
    expected = steps_worked_out_by_hand(paths, day)
    assert expected
    found = {}
    with report.connect(paths) as con:
        groups = con.execute("SELECT DISTINCT report_date, asset_class, currency "
                             "FROM gold.rpt_restatements WHERE report_date <= ?", [day]).fetchall()
        for group in groups:
            f = report.then_and_now(con, *group, day)
            assert f.original + f.corrections + f.errors + f.ended + f.lifecycle == f.current
            found[group] = {"then": f.original, "correction": f.corrections, "error": f.errors,
                            "ended": f.ended, "real": f.lifecycle, "now": f.current,
                            "unknown then": f.unknown_then, "unknown now": f.unknown_now}
    for group in expected.keys() | {g for g, steps in found.items() if any(steps.values())}:
        assert found[group] == {step: expected.get(group, {}).get(step, 0)
                                for step in found[group]}, group


def test_an_ended_trade_counts_as_zero_from_the_day_it_ends(built):
    counted = query(built[0], """
        SELECT trade_status, count(*), sum(effective_notional), sum(notional)
        FROM gold.fct_trade_versions WHERE trade_status <> 'ACTIVE' GROUP BY 1""")
    assert {status for status, *_ in counted} == {"ERRORED", "TERMINATED"}
    assert all(total == 0 and reported > 0 for _, _, total, reported in counted)


def test_the_code_for_an_unknown_amount_never_reaches_a_total(built):
    paths, _ = built
    assert query(paths, f"""SELECT count(*) FROM silver.message_outcomes
                            WHERE notional_raw = '{UNKNOWN}'""")[0][0] > 0
    for table in ("silver.message_outcomes", "gold.fct_trade_versions"):
        assert query(paths, f"SELECT max(notional) FROM {table}")[0][0] < 10**12
    left_out = query(paths, """
        SELECT sum(trades_unknown_now), (SELECT count(*) FROM gold.fct_trade_versions
            WHERE is_current AND trade_status = 'ACTIVE' AND is_notional_unknown AND NOT is_orphan)
        FROM gold.rpt_restatements""")[0]
    assert left_out[0] == left_out[1] > 0
    as_of = report.as_of(paths, business_days(6)[-1])
    assert sum(row[4] for row in as_of) == left_out[1]


def test_as_of_matches_a_database_that_never_saw_the_future(built, tmp_path):
    """Rebuild using only files up to a day. History must give the same answer."""
    full, _ = built
    day = business_days(6)[2]
    past = Paths(tmp_path / "past")
    past.landing.mkdir(parents=True)
    for file in full.landing.glob("*.zip"):
        if ingest.parse_name(file.name)[1] <= day:
            shutil.copy(file, past.landing)
    ingest.ingest_all(past)
    transform.run_dbt(past, "run")

    expected = query(past, """
        SELECT asset_class, currency, count(*), sum(effective_notional),
               sum(is_notional_unknown::INT)
        FROM gold.fct_trade_versions WHERE is_current AND trade_status = 'ACTIVE'
        GROUP BY ALL ORDER BY ALL""")
    assert expected
    assert report.as_of(full, day) == expected
    assert report.as_of(full, business_days(6)[-1]) != expected


def test_running_again_changes_nothing(built):
    paths, _ = built
    sql = "SELECT * EXCLUDE (source_file) FROM gold.fct_trade_versions ORDER BY message_id"
    before = query(paths, sql)
    assert {r.status for r in ingest.ingest_all(paths)} == {"skipped"}
    transform.run_dbt(paths, "run")
    assert query(paths, sql) == before


def test_benchmark_queries_agree(built):
    rows, timings = benchmark(built[0], runs=1)
    assert rows > 0 and len(timings) == 3


def load(folder, header, rows, asset="RATES"):
    """Send a few rows with invented values through the whole pipeline."""
    paths = Paths(folder)
    paths.landing.mkdir()
    write_day(paths, header, rows, asset, "2026_02_02")
    ingest.ingest_all(paths)
    transform.run_dbt(paths)
    return paths


def write_day(paths, header, rows, asset, day):
    text = io.StringIO()
    writer = csv.DictWriter(text, header, restval="")
    writer.writeheader()
    writer.writerows(rows)
    with zipfile.ZipFile(paths.landing / f"CFTC_CUMULATIVE_{asset}_{day}.zip", "w") as archive:
        archive.writestr("data.csv", text.getvalue())


def test_a_blank_amount_is_left_out_and_counted_not_read_as_zero(tmp_path):
    days = {  # day: message, the trade it is about, action, amount, currency, quantity
        "2026_02_02": [("21", "", "NEWT", "100", "USD", ""), ("22", "", "NEWT", "200", "USD", ""),
                       ("23", "", "NEWT", "", "USD", "5"), ("24", "", "NEWT", "400", "USD", "")],
        "2026_02_03": [("31", "21", "MODI", "", "", ""), ("32", "22", "TERM", "", "", ""),
                       ("34", "24", "EROR", "", "", "")],
        "2026_02_04": [("41", "21", "MODI", "70", "USD", ""), ("42", "22", "REVI", "", "", "")],
    }
    paths = Paths(tmp_path)
    paths.landing.mkdir()
    for day, messages in days.items():
        write_day(paths, REQUIRED_COLUMNS, [{
            "Dissemination Identifier": key, "Original Dissemination Identifier": trade,
            "Action type": action, "Asset Class": "IR", "Notional amount-Leg 1": amount,
            "Notional currency-Leg 1": currency, "Notional quantity-Leg 1": quantity,
            "Event timestamp": f"{day.replace('_', '-')}T10:00:00Z"}
            for key, trade, action, amount, currency, quantity in messages], "RATES", day)
    ingest.ingest_all(paths)
    transform.run_dbt(paths)
    assert query(paths, "SELECT outcome, count(*) FROM silver.message_outcomes GROUP BY 1") == [
        ("accepted", 9)]

    # Trades, total, and how many trades that total leaves out.
    first, second, third = (date(2026, 2, day) for day in (2, 3, 4))
    assert report.as_of(paths, first) == [("RATES", "USD", 4, 700, 1)]
    assert report.as_of(paths, second) == [("RATES", "USD", 2, 0, 2)]
    assert report.as_of(paths, third) == [("RATES", "USD", 3, 70, 2)]
    with report.connect(paths) as con:
        then_and_now = [report.then_and_now(con, first, "RATES", "USD", day)
                        for day in (first, second, third)]
        history = [[pictures.amount_in_full(v) for v in report.trade_history(con, trade)]
                   for trade in ("21", "22", "23", "24")]
    assert then_and_now == [
        report.ThenAndNow(4, 700, 0, 0, 0, 0, 700, unknown_then=1, unknown_now=1),
        report.ThenAndNow(4, 700, 0, -400, -200, -100, 0, unknown_then=1, unknown_now=2),
        report.ThenAndNow(4, 700, 0, -400, -200, -30, 70, unknown_then=1, unknown_now=2)]
    assert history == [["100 USD", "Unknown", "70 USD"], ["200 USD", "0", "Unknown"], ["Unknown"],
                       ["400 USD", "0"]]


def test_only_the_exact_official_code_means_that_an_amount_is_unknown(tmp_path):
    written = {  # message ID: amount as written, currency, action
        "11": (UNKNOWN, "USD", "NEWT"),
        "12": ("99999999999999999999.99999", "USD", "NEWT"),
        "13": (UNKNOWN, "", "TERM"),  # must not be set aside: the ending would be lost
        "14": ("99,999,999,999", "USD", "NEWT"),
        "15": ("99,999,999,999,999,999,999.9999", "USD", "NEWT"),
        "16": ("99,999,999,999,999,999,999", "USD", "NEWT"),
        "17": ("", "USD", "NEWT"),
        "18": ("", "USD", "NEWT"),  # its quantity is the code
    }
    paths = load(tmp_path, REQUIRED_COLUMNS, [{
        "Dissemination Identifier": key, "Action type": action, "Asset Class": "IR",
        "Original Dissemination Identifier": "11" if action == "TERM" else "",
        "Event timestamp": "2026-02-02T10:00:00Z", "Notional amount-Leg 1": amount,
        "Notional currency-Leg 1": currency,
        "Notional quantity-Leg 1": UNKNOWN if key == "18" else ""}
        for key, (amount, currency, action) in written.items()])
    found = {row[0]: row[1:] for row in query(paths, """
        SELECT message_id, outcome, is_notional_unknown, notional
        FROM silver.message_outcomes""")}
    assert found == {
        "11": ("accepted", True, None),
        "12": ("accepted", True, None),
        "13": ("accepted", True, None),
        "14": ("accepted", False, 99_999_999_999),
        "15": ("accepted", False, Decimal("99999999999999999999.9999")),
        "16": ("accepted", False, 99_999_999_999_999_999_999),
        "17": ("quarantined", False, None),
        "18": ("accepted", False, None),
    }
    assert query(paths, "SELECT max(quantity) FROM silver.message_outcomes") == [(None,)]
    assert query(paths, "SELECT trade_status FROM gold.fct_trade_versions "
                        "WHERE trade_id = '11' AND is_current") == [("TERMINATED",)]


def test_full_public_column_layout_flows_to_gold(tmp_path):
    """The public files have over 100 columns. Values here are invented."""
    header = (Path(__file__).parent / "full_header.txt").read_text().splitlines()
    paths = load(tmp_path, header, [{
        "Dissemination Identifier": "1000000000000000001", "Action type": "NEWT",
        "Event timestamp": "2026-02-02T10:00:00Z", "Asset Class": "CO",
        "Product name": "Commodity:Energy:Oil:Swap",
        "Effective Date": "2026-02-04", "Expiration Date": "2026-03-04",
        "Notional amount-Leg 1": "1,234,000", "Notional currency-Leg 1": "USD",
        "Notional quantity-Leg 1": "10",
    }], "COMMODITIES")
    assert report.as_of(paths, date(2026, 2, 2)) == [("COMMODITIES", "USD", 1, 1_234_000, 0)]
