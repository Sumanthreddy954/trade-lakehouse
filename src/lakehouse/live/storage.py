"""Keep trades, breaks and the reading position in one SQLite file, saved together or not at all.

If the program dies, the file still holds the last complete batch and the position that belongs to
it. The next run reads on from there. A message read twice has the same position, so it replaces
itself and is never counted twice.

SQLite and not DuckDB, because the dashboard must be able to read while the consumer writes.
"""

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict
from datetime import date
from decimal import Decimal
from pathlib import Path

from lakehouse.live.matcher import Break, Copy, Rules, Trade

SCHEMA = """
CREATE TABLE IF NOT EXISTS copies (
    system TEXT, kafka_partition INTEGER, kafka_offset INTEGER, arrived_at INTEGER NOT NULL,
    trade_id TEXT NOT NULL, price TEXT NOT NULL, notional TEXT NOT NULL, currency TEXT NOT NULL,
    direction TEXT NOT NULL, trade_date TEXT NOT NULL, settlement_date TEXT NOT NULL,
    PRIMARY KEY (system, kafka_partition, kafka_offset)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS copies_by_trade ON copies (trade_id);

-- Trades only one system has sent so far. Kept small, so looking for missing trades stays fast.
CREATE TABLE IF NOT EXISTS waiting (
    trade_id TEXT PRIMARY KEY, system TEXT NOT NULL, first_seen INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS waiting_by_time ON waiting (first_seen);

CREATE TABLE IF NOT EXISTS breaks (
    trade_id TEXT, kind TEXT, system TEXT, opened_at INTEGER NOT NULL, resolved_at INTEGER,
    details TEXT NOT NULL,
    PRIMARY KEY (trade_id, kind, system)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS rejected (
    system TEXT, kafka_partition INTEGER, kafka_offset INTEGER, arrived_at INTEGER NOT NULL,
    payload BLOB NOT NULL, reason TEXT NOT NULL,
    PRIMARY KEY (system, kafka_partition, kafka_offset)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS positions (
    system TEXT, kafka_partition INTEGER, next_offset INTEGER NOT NULL,
    last_arrived_at INTEGER NOT NULL,
    PRIMARY KEY (system, kafka_partition)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS settings (name TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
"""


class StorageError(Exception):
    """The file does not belong with what we are about to do. Continuing could give wrong breaks."""


class SqliteStore:
    def __init__(self, path: Path, rules: Rules | None = None):
        path.parent.mkdir(parents=True, exist_ok=True)
        # isolation_level=None: we begin and commit ourselves, in transaction().
        self._con = sqlite3.connect(path, timeout=10, isolation_level=None)
        self._con.execute("PRAGMA journal_mode = WAL")  # readers and the writer do not block
        self._con.execute("PRAGMA synchronous = FULL")  # a commit survives a power cut
        self._con.executescript(SCHEMA)
        self.keep_setting("rules", json.dumps(asdict(rules or Rules()), default=str))

    @classmethod
    def read_only(cls, path: Path) -> "SqliteStore":
        """For looking at the results while the consumer runs."""
        store = cls.__new__(cls)
        store._con = sqlite3.connect(
            f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=10, isolation_level=None)
        return store

    def close(self) -> None:
        self._con.close()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        self._con.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self._con.execute("ROLLBACK")
            raise
        self._con.execute("COMMIT")

    def _write(self, sql: str, values: tuple) -> None:
        if not self._con.in_transaction:
            raise RuntimeError("write inside transaction(), or a crash could save half a batch")
        self._con.execute(sql, values)

    def keep_setting(self, name: str, value: str) -> None:
        """Remember a value the first time. Later runs must use the same one."""
        with self.transaction():
            row = self._con.execute(
                "SELECT value FROM settings WHERE name = ?", (name,)).fetchone()
            if row is None:
                self._write("INSERT INTO settings VALUES (?, ?)", (name, value))
        if row is not None and row[0] != value:
            raise StorageError(
                f"this file was made with another value of {name}: {row[0]}, not {value}. "
                "Use the old value, or start with a new file.")

    @property
    def checked_until(self) -> int:
        row = self._con.execute(
            "SELECT value FROM settings WHERE name = 'checked_until'").fetchone()
        return int(row[0]) if row else 0

    @checked_until.setter
    def checked_until(self, value: int) -> None:
        self._write("INSERT OR REPLACE INTO settings VALUES ('checked_until', ?)", (str(value),))

    def positions(self) -> dict[tuple[str, int], int]:
        """The next offset to read, for each system and partition."""
        rows = self._con.execute("SELECT system, kafka_partition, next_offset FROM positions")
        return {(system, partition): offset for system, partition, offset in rows}

    def last_arrivals(self) -> dict[str, int]:
        """When each system was last heard."""
        return dict(self._con.execute(
            "SELECT system, max(last_arrived_at) FROM positions GROUP BY system"))

    def _advance(self, system: str, partition: int, offset: int, arrived_at: int) -> None:
        # Storing a message always moves the position, so the two cannot get out of step.
        self._write(
            """INSERT INTO positions VALUES (?, ?, ?, ?) ON CONFLICT DO UPDATE SET
               next_offset = max(next_offset, excluded.next_offset),
               last_arrived_at = max(last_arrived_at, excluded.last_arrived_at)""",
            (system, partition, offset + 1, arrived_at))

    def add_copy(self, copy: Copy) -> None:
        t = copy.trade
        self._write(
            "INSERT OR REPLACE INTO copies VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (copy.system, copy.partition, copy.offset, copy.arrived_at, t.trade_id, str(t.price),
             str(t.notional), t.currency, t.direction, str(t.trade_date), str(t.settlement_date)))
        self._advance(copy.system, copy.partition, copy.offset, copy.arrived_at)
        systems, first_seen = self._con.execute(
            "SELECT count(DISTINCT system), min(arrived_at) FROM copies WHERE trade_id = ?",
            (t.trade_id,)).fetchone()
        if systems == 1:
            self._write("INSERT OR REPLACE INTO waiting VALUES (?, ?, ?)",
                        (t.trade_id, copy.system, first_seen))
        else:
            self._write("DELETE FROM waiting WHERE trade_id = ?", (t.trade_id,))

    def copies(self, trade_id: str) -> list[Copy]:
        rows = self._con.execute(
            """SELECT system, kafka_partition, kafka_offset, arrived_at, trade_id, price, notional,
                      currency, direction, trade_date, settlement_date
               FROM copies WHERE trade_id = ?""", (trade_id,))
        return [
            Copy(system, partition, offset, arrived_at, Trade(
                trade_id, Decimal(price), Decimal(notional), currency, direction,
                date.fromisoformat(trade_date), date.fromisoformat(settlement_date)))
            for (system, partition, offset, arrived_at, trade_id, price, notional, currency,
                 direction, trade_date, settlement_date) in rows
        ]

    def one_sided(self, arrived_before: int) -> list[str]:
        """Trades only one system has sent, first seen before this time, not yet called missing."""
        rows = self._con.execute(
            """SELECT trade_id FROM waiting AS w WHERE first_seen < ? AND NOT EXISTS (
                   SELECT 1 FROM breaks AS b WHERE b.trade_id = w.trade_id AND b.kind = 'missing')
            """, (arrived_before,))
        return [trade_id for trade_id, in rows]

    def reject(self, system: str, partition: int, offset: int, arrived_at: int, payload: bytes,
               reason: str) -> None:
        self._write("INSERT OR REPLACE INTO rejected VALUES (?, ?, ?, ?, ?, ?)",
                    (system, partition, offset, arrived_at, payload, reason))
        self._advance(system, partition, offset, arrived_at)

    @property
    def rejected(self) -> dict[tuple, str]:
        rows = self._con.execute(
            "SELECT system, kafka_partition, kafka_offset, reason FROM rejected")
        return {(system, partition, offset): reason for system, partition, offset, reason in rows}

    def save_breaks(self, trade_id: str, breaks: list[Break]) -> None:
        self._write("DELETE FROM breaks WHERE trade_id = ?", (trade_id,))
        for b in breaks:
            self._write("INSERT INTO breaks VALUES (?, ?, ?, ?, ?, ?)", (
                b.trade_id, b.kind, b.system, b.opened_at, b.resolved_at, json.dumps(b.details)))

    def counts(self) -> tuple[int, int]:
        """How many breaks are open, and how many are resolved."""
        total, resolved = self._con.execute(
            "SELECT count(*), count(resolved_at) FROM breaks").fetchone()
        return total - resolved, resolved

    def breaks(self) -> list[Break]:
        rows = self._con.execute(
            """SELECT trade_id, kind, system, opened_at, resolved_at, details FROM breaks
               ORDER BY trade_id, kind, system""")
        return [Break(*row[:5], json.loads(row[5])) for row in rows]
