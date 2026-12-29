"""docs/results.json is the only source of measured numbers. The documents must repeat it."""

from lakehouse import results
from lakehouse.config import REPO_ROOT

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
        "https://cftc.gov/media/9921/Part43_45TechnicalSpecification12132023CLEAN/download",
    ):
        assert line in readme


def test_learning_guide_shows_the_measured_results():
    guide = (REPO_ROOT / "docs" / "LEARNING_GUIDE.md").read_text(encoding="utf-8")
    speed = measured["as_of_ms"]
    guide = " ".join(guide.split())
    assert (f"on synthetic data it took {speed['stored_date_ranges']} ms, against "
            f"{speed['correlated_subquery']} ms and {speed['window_function']:,} ms") in guide
    assert f"of {measured['real_data']['rows']:,} rows" in guide


def test_the_real_rows_add_up():
    real = measured["real_data"]
    assert real["rows"] == (real["accepted"] + real["set_aside"] + real["duplicates"]
                            + real["unexplained"])
