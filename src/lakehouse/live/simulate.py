"""Two synthetic systems that mostly agree, with breaks planted on purpose.

Every value is random. `expected` lists the planted breaks, so tests can check that the detector
finds exactly those. Near misses are planted too: differences and delays that are allowed.
"""

import json
import random
from dataclasses import dataclass, replace
from datetime import date, timedelta
from decimal import Decimal

from lakehouse.live import matcher
from lakehouse.live.matcher import SYSTEMS, Rules, Trade

SCENARIOS = (
    "missing", "late", "duplicate", "conflicting_duplicate", "late_and_mismatched",
    "mismatched_price", "mismatched_notional", "mismatched_currency", "mismatched_direction",
    "mismatched_settlement_date", "unreadable", "almost_late", "almost_mismatched",
)


@dataclass(frozen=True)
class Message:
    send_at: int  # milliseconds after the start
    system: str
    key: str
    payload: bytes


@dataclass(frozen=True)
class Simulation:
    messages: list[Message]
    expected: set[tuple[str, str, str]]  # trade, kind of break, system
    unreadable: int
    ends_at: int  # by now every planted break can be seen


def encode(trade: Trade) -> bytes:
    return json.dumps({name: str(value) for name, value in vars(trade).items()}).encode()


def _new_trade(rng: random.Random, trade_id: str) -> Trade:
    day = date(2026, 1, 5) + timedelta(days=rng.randrange(5))
    return Trade(
        trade_id=trade_id,
        price=Decimal(rng.randint(900_000, 1_100_000)).scaleb(-4),
        notional=Decimal(rng.randint(1_000_000, 900_000_000)).scaleb(-2),
        currency=rng.choice(["USD", "EUR", "GBP", "INR"]),
        direction=rng.choice(["BUY", "SELL"]),
        trade_date=day,
        settlement_date=day + timedelta(days=2),
    )


def _change(trade: Trade, name: str) -> Trade:
    return replace(trade, **{name: {
        "price": trade.price * Decimal("1.01"),
        "notional": trade.notional + Decimal("0.02"),
        "currency": "JPY",
        "direction": "SELL" if trade.direction == "BUY" else "BUY",
        "settlement_date": trade.settlement_date + timedelta(days=1),
    }[name]})


def simulate(trades: int = 200, seed: int = 42, gap_ms: int = 100,
             rules: Rules | None = None, id_prefix: str = "T") -> Simulation:
    """Every second trade is clean; the others take the scenarios in turn.

    Late trades are half a limit too late, and almost late ones have half a limit to spare, so
    that ordinary network delay cannot turn one into the other.
    """
    rules = rules or Rules()
    rng = random.Random(seed)
    limit = rules.time_limit_ms
    messages, expected, unreadable = [], set(), 0

    for number in range(trades):
        trade = _new_trade(rng, f"{id_prefix}{number:06}")
        scenario = SCENARIOS[number // 2 % len(SCENARIOS)] if number % 2 else "clean"
        first, second = rng.sample(SYSTEMS, 2)
        start = number * gap_ms
        delay = rng.randint(0, limit // 10)
        other = trade
        plant = []

        if scenario in ("late", "late_and_mismatched"):
            delay = limit + limit // 2
            plant.append((matcher.LATE, second))
        elif scenario == "almost_late":
            delay = limit // 2
        if scenario.startswith("mismatched_"):
            other = _change(trade, scenario.removeprefix("mismatched_"))
            plant.append((matcher.MISMATCHED, ""))
        elif scenario == "late_and_mismatched":
            other = _change(trade, "price")
            plant.append((matcher.MISMATCHED, ""))
        elif scenario == "almost_mismatched":
            other = replace(trade, price=trade.price * Decimal("1.00005"),
                            notional=trade.notional + Decimal("0.01"))

        messages.append(Message(start, first, trade.trade_id, encode(trade)))
        if scenario == "missing":
            plant.append((matcher.MISSING, second))
        else:
            messages.append(Message(start + delay, second, trade.trade_id, encode(other)))
        if scenario == "duplicate":
            messages.append(Message(start + delay + 1, second, trade.trade_id, encode(other)))
            plant.append((matcher.DUPLICATE, second))
        elif scenario == "conflicting_duplicate":
            changed = encode(_change(other, "price"))
            messages.append(Message(start + delay + 1, second, trade.trade_id, changed))
            plant.append((matcher.CONFLICTING_DUPLICATE, second))
        elif scenario == "unreadable":
            messages.append(Message(start, first, trade.trade_id, b'{"trade_id": "cut off'))
            unreadable += 1
        expected.update((trade.trade_id, kind, system) for kind, system in plant)

    messages.sort(key=lambda m: m.send_at)  # keeps the order of messages sent together
    return Simulation(messages, expected, unreadable, trades * gap_ms + 2 * limit)
