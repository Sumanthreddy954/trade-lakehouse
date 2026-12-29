"""docs/results.json is the only source of measured numbers. The documents must repeat it."""

import os
import subprocess
import sys

import pytest

from lakehouse import results, transform
from lakehouse.config import REPO_ROOT, Paths

measured = results.load()


def test_readme_shows_the_measured_results():
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    large, speed = measured["large_sample"], measured["as_of_ms"]
    demo, real = measured["demo_sample"], measured["real_data"]
    for line in (
        f"{large['files']} files, {large['rows']:,} rows.",
        f"| Load all files to Bronze | {large['load_s']} s |",
        f"| Build Silver and Gold, and run all dbt checks | {large['build_s']} s |",
        f"| Load again with nothing new | {large['reload_s']} s |",
        f"over {large['trade_versions']:,} synthetic trade versions",
        f"| Correlated subquery | {speed['correlated_subquery']:,} ms |",
        f"| Window function | {speed['window_function']:,} ms |",
        f"**{speed['stored_date_ranges']:,} ms**",
        f"between {speed['stored_date_ranges_fastest']} and "
        f"{speed['stored_date_ranges_slowest']} ms",
        f"creates {demo['rows']:,} synthetic rows",
        f"| {real['rows']:,} | {real['accepted']:,} | {real['set_aside']} | {real['duplicates']} | "
        f"{real['unexplained']} |",
        f"{real['unknown_amounts']} rows",
        f"{real['blank_amounts']} more rows",
        "https://cftc.gov/media/9921/Part43_45TechnicalSpecification12132023CLEAN/download",
    ):
        assert line in readme


def test_learning_guide_shows_the_measured_results():
    guide = (REPO_ROOT / "docs" / "LEARNING_GUIDE.md").read_text(encoding="utf-8")
    speed = measured["as_of_ms"]
    guide = " ".join(guide.split())
    assert (f"on synthetic data it took {speed['stored_date_ranges']} ms, against "
            f"{speed['correlated_subquery']} ms and {speed['window_function']:,} ms") in guide
    real, stops = measured["real_data"], measured["recovery"]
    lost = real["names_itself"] + real["rows_after_those"]
    for words in (
        f"{real['names_itself']} of {real['rows']:,} rows did it",
        f"they and {real['rows_after_those']} rows that followed them",
        f"{real['wrong_status_by_event_time']} of {real['trades']:,} trades would end with the "
        "wrong status",
        f"{real['late_after_ending']} trades received such a late change",
        f"found {lost} lost rows",
        f"killed {stops['forced_stops']} times, {stops['while_saving']} of them while saving",
        f"typically back in {stops['median_s']} seconds",
        f"I killed the detector {stops['forced_stops']} times, {stops['while_saving']} of them",
    ):
        assert words in guide, words
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert f"because {lost} valid rows were missing" in readme


def test_readme_shows_the_live_results():
    readme = " ".join((REPO_ROOT / "README.md").read_text(encoding="utf-8").split())
    kafka, stops = measured["kafka_test"], measured["recovery"]
    assert (f"{kafka['messages']} messages for {kafka['trades']} synthetic trades, "
            f"{kafka['planted']} planted breaks") in readme
    assert f"| Planted breaks found | {kafka['found']} of {kafka['planted']} |" in readme
    assert f"| Breaks reported that were not planted | {kafka['not_planted']} |" in readme
    assert (f"| Forced stops of the detector | {stops['forced_stops']}, of which "
            f"{stops['while_saving']} while saving |") in readme
    assert (f"| Time to recover | typically {stops['median_s']} s, "
            f"at most {stops['longest_s']} s |") in readme


def test_readme_counts_the_tests_that_exist(tmp_path, capfd):
    pytest.importorskip("confluent_kafka", reason="without it, some tests cannot be listed")
    counts = measured["tests"]
    listed = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider"],
        cwd=REPO_ROOT, env=os.environ | {"KAFKA_TEST_SERVER": "only-listing"},
        capture_output=True, text=True).stdout
    assert listed.count("::") == counts["pytest"]
    assert listed.count("test_kafka.py::") == counts["kafka"]
    capfd.readouterr()
    transform.run_dbt(Paths(tmp_path), "ls", "-q", "--resource-type", "test",
                      "--resource-type", "unit_test")
    assert len(capfd.readouterr().out.split()) == counts["dbt"]
    readme = " ".join((REPO_ROOT / "README.md").read_text(encoding="utf-8").split())
    assert (f"{counts['pytest']} pytest tests, {counts['kafka']} of them with a real Kafka, and "
            f"{counts['dbt']} dbt checks on each build") in readme


def test_the_real_rows_add_up():
    real = measured["real_data"]
    assert real["rows"] == (real["accepted"] + real["set_aside"] + real["duplicates"]
                            + real["unexplained"])
