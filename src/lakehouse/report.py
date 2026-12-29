"""Read-only questions asked of the finished database."""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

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

# The same split as gold.rpt_restatements, but as it was known at the end of any day.
THEN_AND_NOW_SQL = """
WITH versions AS (
    SELECT
        *,
        min(valid_from) OVER (PARTITION BY trade_id) AS report_date,
        first_value(currency) OVER trade AS first_currency,
        effective_notional - coalesce(lag(effective_notional) OVER trade, 0) AS change
    FROM gold.fct_trade_versions
    WHERE NOT is_orphan
    WINDOW trade AS (PARTITION BY trade_id ORDER BY version_number)
)
SELECT
    count(DISTINCT trade_id),
    coalesce(sum(change) FILTER (WHERE valid_from = report_date), 0),
    coalesce(sum(change) FILTER (WHERE valid_from > report_date AND action_type = 'CORR'), 0),
    coalesce(sum(change) FILTER (WHERE valid_from > report_date AND action_type = 'EROR'), 0),
    coalesce(sum(change) FILTER (
        WHERE valid_from > report_date AND action_type NOT IN ('CORR', 'EROR')), 0),
    coalesce(sum(change), 0)
FROM versions
WHERE report_date = $day AND asset_class = $asset AND first_currency = $currency
  AND valid_from <= $known_on
"""


@dataclass(frozen=True)
class Version:
    """One version of a trade. It stood from this day until the next version came."""

    known_from: date
    action: str
    amount: Decimal
    currency: str | None = None


@dataclass(frozen=True)
class ThenAndNow:
    """original + corrections + errors + lifecycle = current"""

    trades: int
    original: Decimal
    corrections: Decimal
    errors: Decimal
    lifecycle: Decimal
    current: Decimal


def then_and_now(con, day: date, asset: str, currency: str, known_on: date) -> ThenAndNow:
    return ThenAndNow(*con.execute(THEN_AND_NOW_SQL, {
        "day": day, "asset": asset, "currency": currency, "known_on": known_on}).fetchone())


def trades_of_group(con, day: date, asset: str, currency: str) -> list[tuple[str, int]]:
    """Up to 50 trades with their number of versions. Those with the most kinds of change first."""
    return con.execute("""
        SELECT trade_id, count(*) FROM (
            SELECT *, min(valid_from) OVER (PARTITION BY trade_id) AS report_date,
                   first_value(currency) OVER (PARTITION BY trade_id ORDER BY version_number) AS c
            FROM gold.fct_trade_versions WHERE NOT is_orphan)
        WHERE report_date = $day AND asset_class = $asset AND c = $currency
        GROUP BY 1 ORDER BY count(DISTINCT action_type) DESC, count(*) DESC, 1 LIMIT 50""",
        {"day": day, "asset": asset, "currency": currency}).fetchall()


def trade_history(con, trade_id: str) -> list[Version]:
    return [Version(*row) for row in con.execute(
        "SELECT valid_from, action_type, effective_notional, currency FROM gold.fct_trade_versions "
        "WHERE trade_id = $trade ORDER BY version_number", {"trade": trade_id}).fetchall()]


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
