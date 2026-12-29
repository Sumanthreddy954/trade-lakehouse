"""Run dbt in its own process, pointed at one source's Bronze folder and database."""

import os
import subprocess
import sys

from lakehouse.config import REPO_ROOT, Paths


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
