import shutil

from streamlit.testing.v1 import AppTest

from lakehouse.config import REPO_ROOT


def test_dashboard_runs_without_errors(built, tmp_path, monkeypatch):
    shutil.copytree(built[0].base, tmp_path / "sample")
    monkeypatch.setenv("LAKEHOUSE_DATA", str(tmp_path))
    app = AppTest.from_file(str(REPO_ROOT / "dashboard" / "app.py"), default_timeout=60).run()
    assert not app.exception
    assert app.metric[4].value == "0"
