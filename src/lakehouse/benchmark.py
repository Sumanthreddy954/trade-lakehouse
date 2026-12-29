"""Time one as-of question three ways. All three must return the same answer."""

import statistics
import time

from lakehouse.config import Paths
from lakehouse.report import connect

QUERIES = {
    "correlated subquery": """
        SELECT v.asset_class, v.currency, count(*), sum(v.effective_notional),
               sum(v.is_notional_unknown::INT)
        FROM gold.fct_trade_versions v
        WHERE v.trade_status = 'ACTIVE' AND v.version_number = (
            SELECT max(x.version_number) FROM gold.fct_trade_versions x
            WHERE x.trade_id = v.trade_id AND x.valid_from <= $day)
        GROUP BY ALL ORDER BY ALL""",
    "window function": """
        SELECT asset_class, currency, count(*), sum(effective_notional),
               sum(is_notional_unknown::INT) FROM (
            SELECT * FROM gold.fct_trade_versions WHERE valid_from <= $day
            QUALIFY row_number() OVER (PARTITION BY trade_id ORDER BY version_number DESC) = 1
        ) WHERE trade_status = 'ACTIVE' GROUP BY ALL ORDER BY ALL""",
    "SCD2 date range": """
        SELECT asset_class, currency, count(*), sum(effective_notional),
               sum(is_notional_unknown::INT)
        FROM gold.fct_trade_versions
        WHERE valid_from <= $day AND (valid_to IS NULL OR valid_to > $day)
          AND trade_status = 'ACTIVE' GROUP BY ALL ORDER BY ALL""",
}


def benchmark(paths: Paths, runs: int = 15) -> tuple[int, dict[str, float]]:
    timings, answers = {}, []
    with connect(paths) as con:
        rows, day = con.execute(
            "SELECT count(*), max(valid_from) FROM gold.fct_trade_versions").fetchone()
        for name, sql in QUERIES.items():
            answers.append(con.execute(sql, {"day": day}).fetchall())  # also warms the cache
            samples = []
            for _ in range(runs):
                start = time.perf_counter()
                con.execute(sql, {"day": day}).fetchall()
                samples.append((time.perf_counter() - start) * 1000)
            timings[name] = statistics.median(samples)
    if any(a != answers[0] for a in answers):
        raise AssertionError("the three queries disagree")
    return rows, timings
