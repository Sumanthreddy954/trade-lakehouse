import duckdb
import pytest

from lakehouse.config import REQUIRED_COLUMNS
from lakehouse.ingest import IngestError, ingest_file, parse_name

HEADER = ",".join(REQUIRED_COLUMNS)


def line(**values):
    return ",".join(values.get(c.replace(" ", "_"), "") for c in REQUIRED_COLUMNS)


def parquet_files(folder):
    return list(folder.rglob("*.parquet"))


def test_same_file_twice_is_loaded_once(write_zip, tmp_path):
    path = write_zip(f"{HEADER}\n{line(Action_type='NEWT')}\n")
    bronze = tmp_path / "bronze"
    assert ingest_file(path, bronze).status == "loaded"
    assert ingest_file(path, bronze).status == "skipped"
    assert len(parquet_files(bronze)) == 1


def test_changed_file_for_same_day_keeps_both_versions(write_zip, tmp_path):
    bronze = tmp_path / "bronze"
    ingest_file(write_zip(f"{HEADER}\n{line(Action_type='NEWT')}\n"), bronze)
    ingest_file(write_zip(f"{HEADER}\n{line(Action_type='CORR')}\n"), bronze)
    assert len(parquet_files(bronze)) == 2


def test_bronze_keeps_text_exactly_as_received(write_zip, tmp_path):
    row = ",".join(
        {"Notional amount-Leg 1": '"250,000,000+"', "Dissemination Identifier": "007"}.get(c, "")
        for c in REQUIRED_COLUMNS
    )
    ingest_file(write_zip(f"{HEADER}\n{row}\n"), tmp_path / "bronze")
    found = duckdb.sql(
        f"""SELECT "Dissemination Identifier", "Notional amount-Leg 1"
            FROM read_parquet('{(tmp_path / "bronze").as_posix()}/*/*/*.parquet')"""
    ).fetchall()
    assert found == [("007", "250,000,000+")]


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("a,b\n1,2\n", "missing required columns"),
        (f"{HEADER}\nonly,three,values\n", "line 2 has 3 values"),
        ("", "empty file"),
    ],
)
def test_broken_file_is_refused_and_loads_nothing(write_zip, tmp_path, text, message):
    with pytest.raises(IngestError, match=message):
        ingest_file(write_zip(text), tmp_path / "bronze")
    assert parquet_files(tmp_path / "bronze") == []


def test_half_downloaded_zip_is_refused(tmp_path):
    path = tmp_path / "CFTC_CUMULATIVE_RATES_2026_01_05.zip"
    path.write_bytes(b"PK\x03\x04 cut off")
    with pytest.raises(IngestError, match="not a readable zip"):
        ingest_file(path, tmp_path / "bronze")


def test_file_name_must_match():
    assert parse_name("CFTC_CUMULATIVE_FOREX_2026_01_05.ZIP")[0] == "FOREX"
    with pytest.raises(IngestError):
        parse_name("trades.zip")
