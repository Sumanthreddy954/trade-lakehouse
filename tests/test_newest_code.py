import os
import subprocess
import sys
import textwrap

from lakehouse.config import REPO_ROOT


def test_a_running_server_uses_new_code_and_otherwise_keeps_what_it_has(tmp_path):
    """Streamlit watches only the dashboard folder. After an update, the online server had the new
    pages, but still the old package in memory."""
    package = tmp_path / "lakehouse"
    package.mkdir()
    for name in ("__init__.py", "report.py"):
        (package / name).write_text("ANSWER = 'old'\n")
    program = textwrap.dedent("""
        import os, sys, time
        from pathlib import Path
        import newest_code
        from lakehouse import report
        newest_code.use()
        from lakehouse import report
        kept = report
        newest_code.use()
        from lakehouse import report
        assert report is kept, "nothing changed, so nothing should be loaded again"
        changed = Path(report.__file__)
        changed.write_text("ANSWER = 'the new one'")
        os.utime(changed, (time.time() + 5, time.time() + 5))
        newest_code.use()
        from lakehouse import report
        print(report.ANSWER)
    """)
    done = subprocess.run(
        [sys.executable, "-c", program], capture_output=True, text=True, cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(
            [str(tmp_path), str(REPO_ROOT / "dashboard")])})
    assert done.stdout.strip() == "the new one", done.stderr
