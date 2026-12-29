import zipfile

import pytest

from lakehouse import ingest, sample, transform
from lakehouse.config import Paths


@pytest.fixture(scope="session")
def built(tmp_path_factory):
    """One small sample, run through the whole pipeline and shared by the tests."""
    paths = Paths(tmp_path_factory.mktemp("full"))
    truth = sample.generate(paths, days=6, trades_per_day=60, seed=7)
    ingest.ingest_all(paths)
    transform.run_dbt(paths)
    return paths, truth


@pytest.fixture
def write_zip(tmp_path):
    def write(text: str, name: str = "CFTC_CUMULATIVE_RATES_2026_01_05.zip"):
        path = tmp_path / name
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("data.csv", text)
        return path

    return write
