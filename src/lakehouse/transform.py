"""Run dbt in its own process, pointed at one source's Bronze folder and database."""

import hashlib
import os
import subprocess
import sys
from pathlib import Path

from lakehouse.config import REPO_ROOT, Paths

BUILT_BY = "built_by.txt"  # next to the database: the version of the code that built it


def code_version(root: Path = REPO_ROOT) -> str:
    """Changes whenever the code that decides what is in the database changes."""
    files = [path for folder in ("models", "macros") for path in (root / "dbt" / folder).rglob("*")
             if path.suffix in (".sql", ".yml")]
    files += [Path(__file__).with_name(name) for name in ("sample.py", "ingest.py")]
    text = hashlib.sha256()
    for path in sorted(files, key=lambda path: path.name):
        text.update(path.read_bytes().replace(b"\r\n", b"\n"))  # Git may change line endings
    return text.hexdigest()


def is_current(paths: Paths) -> bool:
    note = paths.base / BUILT_BY
    return paths.database.exists() and note.exists() and note.read_text() == code_version()


def run_dbt(paths: Paths, *args: str) -> None:
    paths.base.mkdir(parents=True, exist_ok=True)
    env = os.environ | {
        "LAKEHOUSE_DB": paths.database.as_posix(),
        "LAKEHOUSE_BRONZE": paths.bronze.as_posix(),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        # Windows log files default to a code page that cannot hold every character dbt prints.
        "PYTHONIOENCODING": "utf-8",
    }
    project = REPO_ROOT / "dbt"
    subprocess.run(
        # Not "-m dbt.cli.main": dbt imports that module itself, so Python would warn.
        [sys.executable, "-c", "from dbt.cli.main import cli; cli()", *(args or ("build",)),
         "--project-dir", str(project), "--profiles-dir", str(project)],
        env=env, cwd=project, check=True,
    )
    if not args:  # a full build that passed its checks
        (paths.base / BUILT_BY).write_text(code_version())
