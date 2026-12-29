import csv
import io
import shutil
import zipfile
from datetime import date
from pathlib import Path

from lakehouse import ingest, report, transform
from lakehouse.benchmark import benchmark
from lakehouse.config import Paths
from lakehouse.sample import BAD_ROW_REASONS, business_days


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
    names_itself, closed = query(paths, """
        SELECT count(*) FILTER (WHERE m.message_id = m.original_message_id),
               count(*) FILTER (WHERE f.is_current AND f.trade_status = 'TERMINATED'
                                AND f.event_at < f.valid_from - INTERVAL 1 YEAR
                                AND f.notional = 0)
        FROM gold.fct_trade_versions f JOIN silver.message_outcomes m USING (message_id)
        WHERE m.outcome = 'accepted'""")[0]
    assert truth["real_world_cases"] == {
        "names_itself": names_itself, "closed_with_old_event_time": closed}
    assert names_itself > 0 and closed > 0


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
        SELECT asset_class, currency, count(*), sum(effective_notional)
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


def test_full_public_column_layout_flows_to_gold(tmp_path):
    """The public files have over 100 columns. Values here are invented."""
    header = (Path(__file__).parent / "full_header.txt").read_text().splitlines()
    row = dict.fromkeys(header, "")
    row.update({
        "Dissemination Identifier": "1000000000000000001", "Action type": "NEWT",
        "Event timestamp": "2026-02-02T10:00:00Z", "Asset Class": "CO",
        "Product name": "Commodity:Energy:Oil:Swap",
        "Effective Date": "2026-02-04", "Expiration Date": "2026-03-04",
        "Notional amount-Leg 1": "1,234,000", "Notional currency-Leg 1": "USD",
        "Notional quantity-Leg 1": "10",
    })
    paths = Paths(tmp_path)
    paths.landing.mkdir()
    text = io.StringIO()
    writer = csv.DictWriter(text, header)
    writer.writeheader()
    writer.writerow(row)
    name = "CFTC_CUMULATIVE_COMMODITIES_2026_02_02.zip"
    with zipfile.ZipFile(paths.landing / name, "w") as archive:
        archive.writestr("data.csv", text.getvalue())
    ingest.ingest_all(paths)
    transform.run_dbt(paths)
    assert report.as_of(paths, date(2026, 2, 2)) == [("COMMODITIES", "USD", 1, 1_234_000)]
