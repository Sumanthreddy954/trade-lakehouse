import shutil

from lakehouse import transform


def test_the_code_version_follows_the_rules_and_not_the_line_endings(tmp_path):
    shutil.copytree(transform.REPO_ROOT / "dbt" / "models", tmp_path / "dbt" / "models")
    model = next((tmp_path / "dbt" / "models").rglob("fct_trade_versions.sql"))
    lines = model.read_bytes().replace(b"\r\n", b"\n")
    model.write_bytes(lines)
    before = transform.code_version(tmp_path)
    model.write_bytes(lines.replace(b"\n", b"\r\n"))  # what Git writes on Windows
    assert transform.code_version(tmp_path) == before
    model.write_bytes(lines + b"-- changed\n")
    assert transform.code_version(tmp_path) != before
