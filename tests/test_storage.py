import random
import sqlite3
import subprocess
import sys
from dataclasses import replace
from decimal import Decimal

import pytest

from lakehouse.live.matcher import SYSTEMS, Copy, Matcher, MemoryStore, Rules, parse
from lakehouse.live.simulate import SCENARIOS, encode, simulate
from lakehouse.live.storage import SqliteStore, StorageError

START = 1_000_000
STEP = 5_000  # how often we look for missing trades


class Crash(Exception):
    pass


def as_log(simulation):
    """What Kafka would hold: for each system, its messages in order with their arrival times."""
    return {system: [(START + m.send_at, m.payload) for m in simulation.messages
                     if m.system == system] for system in SYSTEMS}


def consume(store, log, ends_at, rng, crash_chance=0.0):
    """Read on from the saved position until everything is read and checked."""
    matcher = Matcher(store)

    def maybe_crash():
        if rng.random() < crash_chance:
            raise Crash

    while store.checked_until < ends_at:
        now = max(store.checked_until, START) + STEP
        for system, messages in log.items():
            while True:
                position = store.positions().get((system, 0), 0)
                batch = [(offset, *messages[offset]) for offset in
                         range(position, min(position + rng.randint(1, 40), len(messages)))
                         if messages[offset][0] <= now]
                if not batch:
                    break
                with store.transaction():
                    for offset, arrived_at, payload in batch:
                        matcher.receive(system, 0, offset, arrived_at, payload)
                        maybe_crash()
        with store.transaction():
            matcher.check_missing(now)
            maybe_crash()


@pytest.mark.parametrize("seed", range(3))
def test_crashes_lose_nothing_and_count_nothing_twice(tmp_path, seed):
    simulation = simulate(trades=10 * len(SCENARIOS), seed=seed)
    log, ends_at = as_log(simulation), START + simulation.ends_at
    path, rng = tmp_path / "breaks.sqlite", random.Random(seed)
    crashes = 0
    while True:
        store = SqliteStore(path)
        try:
            consume(store, log, ends_at, rng, crash_chance=0.03)
            break
        except Crash:
            crashes += 1
            store.close()
    assert crashes >= 5

    never_stopped = SqliteStore(tmp_path / "never_stopped.sqlite")
    consume(never_stopped, log, ends_at, rng)
    assert store.breaks() == never_stopped.breaks()
    assert store.rejected == never_stopped.rejected
    assert store.positions() == {(system, 0): len(log[system]) for system in SYSTEMS}
    assert {(b.trade_id, b.kind, b.system) for b in store.breaks()} == simulation.expected
    assert len(store.rejected) == simulation.unreadable
    store.close()
    never_stopped.close()


def one_trade(price="100"):
    return replace(parse(simulate(trades=1).messages[0].payload), price=Decimal(price))


def test_dying_inside_a_batch_saves_nothing_of_it(tmp_path):
    """A real process that ends without any chance to clean up."""
    path = tmp_path / "breaks.sqlite"
    script = """
import os, sys
from pathlib import Path
from lakehouse.live.matcher import Matcher
from lakehouse.live.simulate import simulate
from lakehouse.live.storage import SqliteStore
store = SqliteStore(Path(sys.argv[1]))
matcher = Matcher(store)
messages = [m for m in simulate(trades=50).messages if m.system == "front_office"]
with store.transaction():
    for offset, m in enumerate(messages[:10]):
        matcher.receive(m.system, 0, offset, 1000, m.payload)
store._con.execute("BEGIN IMMEDIATE")
for offset, m in enumerate(messages[10:20], start=10):
    matcher.receive(m.system, 0, offset, 1000, m.payload)
os._exit(9)
"""
    assert subprocess.run([sys.executable, "-c", script, str(path)]).returncode == 9
    store = SqliteStore(path)
    assert store.positions() == {("front_office", 0): 10}
    with sqlite3.connect(path) as con:
        copies, rejected = con.execute(
            "SELECT (SELECT count(*) FROM copies), (SELECT count(*) FROM rejected)").fetchone()
    con.close()
    store.close()
    assert copies + rejected == 10


def test_error_between_saving_a_trade_and_its_breaks_saves_neither(tmp_path, monkeypatch):
    store = SqliteStore(tmp_path / "breaks.sqlite")
    matcher = Matcher(store)
    payload = simulate(trades=1).messages[0].payload

    def fail(*_):
        raise Crash

    with monkeypatch.context() as patch:
        patch.setattr(store, "save_breaks", fail)
        with pytest.raises(Crash), store.transaction():
            matcher.receive("front_office", 0, 0, START, payload)
    assert store.positions() == {}
    assert store.copies(parse(payload).trade_id) == []
    store.close()


def test_unreadable_message_also_moves_the_position(tmp_path):
    """Otherwise a bad last message would be read again for ever."""
    store = SqliteStore(tmp_path / "breaks.sqlite")
    with store.transaction():
        Matcher(store).receive("back_office", 2, 7, START, b"not a trade")
    assert store.positions() == {("back_office", 2): 8}
    store.close()


def test_trade_stops_waiting_when_the_other_system_sends_it(tmp_path):
    store = SqliteStore(tmp_path / "breaks.sqlite")
    trade = one_trade()
    with store.transaction():
        store.add_copy(Copy("front_office", 0, 0, START, trade))
    assert store.one_sided(START + 1) == [trade.trade_id]
    with store.transaction():
        store.add_copy(Copy("back_office", 0, 0, START, trade))
    assert store.one_sided(START + 1) == []
    store.close()


def test_dashboard_and_consumer_do_not_block_each_other(tmp_path):
    path = tmp_path / "breaks.sqlite"
    store = SqliteStore(path)
    reader = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=0, isolation_level=None)

    def seen():
        return reader.execute("SELECT count(*) FROM copies").fetchone()[0]

    reader.execute("BEGIN")
    assert seen() == 0
    with store.transaction():
        store.add_copy(Copy("front_office", 0, 0, START, one_trade()))
        assert seen() == 0  # not saved yet
    assert seen() == 0  # saved while we were reading: we still see one consistent moment
    reader.execute("COMMIT")
    assert seen() == 1
    reader.close()
    store.close()


def test_writing_outside_a_transaction_is_refused(tmp_path):
    store = SqliteStore(tmp_path / "breaks.sqlite")
    with pytest.raises(RuntimeError, match="transaction"):
        store.add_copy(Copy("front_office", 0, 0, START, one_trade()))
    store.close()


def test_other_rules_are_refused_for_an_existing_file(tmp_path):
    """Half the breaks found with one limit and half with another would be misleading."""
    path = tmp_path / "breaks.sqlite"
    SqliteStore(path).close()
    SqliteStore(path, Rules()).close()
    with pytest.raises(StorageError, match="rules"):
        SqliteStore(path, Rules(time_limit_ms=1))


def test_amounts_are_saved_without_rounding(tmp_path):
    store = SqliteStore(tmp_path / "breaks.sqlite")
    trade = one_trade("90071992547409930.02")
    with store.transaction():
        store.add_copy(Copy("front_office", 0, 0, START, trade))
    [saved] = store.copies(trade.trade_id)
    assert saved.trade == trade
    assert saved.trade.price == Decimal("90071992547409930.02")
    assert parse(encode(saved.trade)) == trade
    store.close()


def test_both_stores_give_the_same_breaks(tmp_path):
    simulation = simulate(trades=5 * len(SCENARIOS))
    results = []
    for store in (MemoryStore(), SqliteStore(tmp_path / "breaks.sqlite")):
        matcher, offsets = Matcher(store), dict.fromkeys(SYSTEMS, 0)
        with store.transaction():
            for m in simulation.messages:
                matcher.receive(m.system, 0, offsets[m.system], START + m.send_at, m.payload)
                offsets[m.system] += 1
            matcher.check_missing(START + simulation.ends_at)
        results.append((store.breaks(), store.rejected))
    store.close()
    assert results[0] == results[1]
