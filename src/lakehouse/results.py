"""The measured results. docs/results.json is the only place they are written down."""

import json

from lakehouse.config import REPO_ROOT

FILE = REPO_ROOT / "docs" / "results.json"


def load() -> dict:
    return json.loads(FILE.read_text(encoding="utf-8"))
