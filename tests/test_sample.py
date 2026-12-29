import hashlib

from lakehouse import sample
from lakehouse.config import Paths


def test_sample_files_are_identical_on_every_platform(tmp_path):
    """Bronze recognises a file by its bytes. If Windows and Linux wrote different bytes, a data
    folder shared with Docker would hold every synthetic trade twice.

    If you change the generated rows on purpose, raise sample.VERSION and update the hash.
    """
    paths = Paths(tmp_path)
    sample.generate(paths, days=2, trades_per_day=20, seed=7)
    content = b"".join(p.read_bytes() for p in sorted(paths.landing.glob("*.zip")))
    assert hashlib.sha256(content).hexdigest() == (
        "1e9bd1ae52effbfdd72771d0d7911a588c01fd6aa81635289595e58e2b3f7f2a"
    )
