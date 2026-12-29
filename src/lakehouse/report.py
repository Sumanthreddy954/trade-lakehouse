"""Read-only questions asked of the finished database."""

from datetime import date

import duckdb

from lakehouse.config import Paths

# valid_to is exclusive. A version replaced on the day it arrived has
# valid_from = valid_to, so it matches no date: it was never the end-of-day truth.
AS_OF_SQL = """
SELECT asset_class, currency, count(*) AS trades, sum(effective_notional) AS notional
FROM gold.fct_trade_versions
WHERE valid_from <= $day AND (valid_to IS NULL OR valid_to > $day)
  AND trade_status = 'ACTIVE'
GROUP BY ALL ORDER BY ALL
"""


def connect(paths: Paths) -> duckdb.DuckDBPyConnection:
    if not paths.database.exists():
        raise FileNotFoundError(f"{paths.database} not found: run the pipeline first")
    return duckdb.connect(str(paths.database), read_only=True)


def as_of(paths: Paths, day: date) -> list[tuple]:
    with connect(paths) as con:
        return con.execute(AS_OF_SQL, {"day": day}).fetchall()


def summary(paths: Paths) -> dict[str, int]:
    with connect(paths) as con:
        row = con.execute("""
            SELECT count(*), sum(source_rows), sum(accepted_rows), sum(quarantined_rows),
                   sum(duplicate_rows), sum(abs(row_break))
            FROM gold.rpt_reconciliation""").fetchone()
    names = ("files", "source_rows", "accepted", "quarantined", "duplicates", "breaks")
    return dict(zip(names, map(int, row), strict=True))
