import hashlib
import zipfile

import duckdb
import pytest

from lakehouse import ingest, results, sample
from lakehouse.config import Paths


def test_sample_files_are_identical_on_every_platform(tmp_path):
    """Bronze recognises a file by its bytes. If Windows and Linux wrote different bytes, a data
    folder shared with Docker would hold every synthetic trade twice.

    If you change the generated rows on purpose, update the hash.
    """
    paths = Paths(tmp_path)
    sample.generate(paths, days=2, trades_per_day=20, seed=7)
    content = b"".join(p.read_bytes() for p in sorted(paths.landing.glob("*.zip")))
    assert hashlib.sha256(content).hexdigest() == (
        "3aa16402d8345454cf269ff4a54855951e6382e10a15cc67825e82490497196c"
    )


def loaded_rows(paths):
    files = f"{paths.bronze.as_posix()}/*/*/*.parquet"
    return duckdb.sql(f"SELECT count(*) FROM read_parquet('{files}')").fetchall()[0][0]


def test_a_code_update_never_mixes_old_and_new_sample_files(tmp_path):
    """Once, a new version of the code wrote the same rows with other bytes. Bronze took them for
    new files, and the demo showed every trade twice."""
    paths = Paths(tmp_path)
    truth = sample.generate(paths, days=2, trades_per_day=20)
    for path in paths.landing.glob("*.zip"):  # the same rows, as older code would have written them
        with zipfile.ZipFile(path) as archive:
            name, content = archive.namelist()[0], archive.read(archive.namelist()[0])
        with zipfile.ZipFile(path, "w", zipfile.ZIP_STORED) as archive:
            archive.writestr(name, content)
    extra = paths.landing / "CFTC_CUMULATIVE_RATES_2025_12_31.zip"
    extra.write_bytes(path.read_bytes())  # a day that the new code no longer makes
    ingest.ingest_all(paths)

    sample.generate(paths, days=2, trades_per_day=20)
    ingest.ingest_all(paths)
    assert loaded_rows(paths) == truth["rows"]


def test_the_default_sample_always_has_the_same_rows_and_is_loaded_once(tmp_path):
    paths = Paths(tmp_path)
    demo = results.load()["demo_sample"]
    for _ in range(2):
        truth = sample.generate(paths)
        assert truth["rows"] == demo["rows"]
        assert sum(truth["quarantined"].values()) == demo["set_aside"]
        assert truth["duplicates"] == demo["duplicates"]
        loaded = ingest.ingest_all(paths)
    assert {r.status for r in loaded} == {"skipped"}
    assert loaded_rows(paths) == demo["rows"] == (
        demo["accepted"] + demo["set_aside"] + demo["duplicates"])


def test_the_sample_generator_refuses_the_real_data_folder(tmp_path):
    paths = Paths(tmp_path / "real")
    kept = paths.landing / "CFTC_CUMULATIVE_RATES_2026_01_05.zip"
    kept.parent.mkdir(parents=True)
    kept.write_bytes(b"downloaded")
    with pytest.raises(ValueError, match="real"):
        sample.generate(paths)
    assert kept.read_bytes() == b"downloaded"
