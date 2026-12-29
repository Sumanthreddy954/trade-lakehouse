"""The matching rules. Nothing here knows about Kafka, files or the real clock.

Breaks are always worked out again from every copy of a trade we hold. So the answer does not
depend on the order the two systems' messages were read in, or on reading one twice.
All times are whole milliseconds, stamped by the Kafka broker when it stored the message.
"""

import json
from collections.abc import Iterable
from contextlib import nullcontext
from dataclasses import dataclass, fields
from datetime import date
from decimal import Decimal, InvalidOperation

SYSTEMS = ("front_office", "back_office")

MISSING = "missing"
LATE = "late"
MISMATCHED = "mismatched"
DUPLICATE = "duplicate"
CONFLICTING_DUPLICATE = "conflicting_duplicate"


class BadMessage(Exception):
    """The message cannot be read as a trade. It is set aside with this reason."""


@dataclass(frozen=True)
class Rules:
    time_limit_ms: int = 30_000
    price_tolerance: Decimal = Decimal("0.0001")  # 0.01% of the larger price
    notional_tolerance: Decimal = Decimal("0.01")  # in the trade's own currency


@dataclass(frozen=True)
class Trade:
    trade_id: str
    price: Decimal
    notional: Decimal
    currency: str
    direction: str
    trade_date: date
    settlement_date: date


COMPARED = tuple(f.name for f in fields(Trade) if f.name != "trade_id")


@dataclass(frozen=True)
class Copy:
    """One message. System, partition and offset identify it for ever."""

    system: str
    partition: int
    offset: int
    arrived_at: int
    trade: Trade


@dataclass(frozen=True)
class Break:
    trade_id: str
    kind: str
    system: str  # who was missing, late or repeating; empty when the two simply disagree
    opened_at: int
    resolved_at: int | None
    details: dict


def _amount(data: dict, name: str) -> Decimal:
    value = data[name]
    if not isinstance(value, str):
        raise BadMessage(f"{name} must be sent as text, so that no digits are lost")
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise BadMessage(f"{name} is not a number: {value!r}") from None
    if not number.is_finite() or number <= 0:
        raise BadMessage(f"{name} must be above zero: {value!r}")
    # Decimal keeps 28 digits when it calculates. Beyond that a comparison would be rounded, or
    # fail and stop us at the same message for ever.
    if number >= Decimal("1e18") or number.as_tuple().exponent < -10:
        raise BadMessage(f"{name} has more than 18 digits before or 10 after the point")
    return number


def _text(data: dict, name: str) -> str:
    value = data[name]
    if not isinstance(value, str) or not value.strip():
        raise BadMessage(f"{name} is empty or not text")
    value.encode()  # half of a two-part character passes as JSON, but cannot be saved
    return value.strip()


def parse(payload: bytes) -> Trade:
    try:
        data = json.loads(payload)
        if not isinstance(data, dict):
            raise BadMessage("not a JSON object")
        direction = _text(data, "direction")
        if direction not in ("BUY", "SELL"):
            raise BadMessage(f"direction must be BUY or SELL: {direction!r}")
        return Trade(
            trade_id=_text(data, "trade_id"),
            price=_amount(data, "price"),
            notional=_amount(data, "notional"),
            currency=_text(data, "currency"),
            direction=direction,
            trade_date=date.fromisoformat(_text(data, "trade_date")),
            settlement_date=date.fromisoformat(_text(data, "settlement_date")),
        )
    except KeyError as exc:
        raise BadMessage(f"missing field {exc}") from None
    except (ValueError, RecursionError) as exc:  # broken JSON, broken UTF-8 or a broken date
        raise BadMessage(f"unreadable: {exc}") from None


def _agree(name: str, a: Trade, b: Trade, rules: Rules) -> bool:
    x, y = getattr(a, name), getattr(b, name)
    if name == "price":
        return abs(x - y) <= rules.price_tolerance * max(x, y)
    if name == "notional":
        return abs(x - y) <= rules.notional_tolerance
    return x == y


def _duplicates(trade_id: str, system: str, copies: list[Copy]) -> Iterable[Break]:
    """The first copy is the one we match. A later copy never replaces it, even if it differs:
    choosing between two values is a person's decision, so we show both and leave it open."""
    first, later = copies[0], copies[1:]
    same = [c for c in later if c.trade == first.trade]
    different = [c for c in later if c.trade != first.trade]
    if same:
        # Harmless: the extra copy is ignored, so there is nothing left to fix.
        yield Break(trade_id, DUPLICATE, system, same[0].arrived_at, same[0].arrived_at,
                    {"extra_copies": len(same)})
    if different:
        changed = {}
        for name in COMPARED:
            values = [getattr(c.trade, name) for c in different]
            if any(v != getattr(first.trade, name) for v in values):
                changed[name] = {
                    "first": str(getattr(first.trade, name)), "later": [str(v) for v in values]}
        yield Break(trade_id, CONFLICTING_DUPLICATE, system, different[0].arrived_at, None, changed)


def find_breaks(copies: Iterable[Copy], checked_until: int, rules: Rules) -> list[Break]:
    """Every break of one trade.

    checked_until: we have read everything that arrived up to this time. Only then can we say
    that a trade is missing, and not merely unread.
    """
    by_system = {system: [] for system in SYSTEMS}
    for copy in sorted(copies, key=lambda c: (c.partition, c.offset)):
        by_system[copy.system].append(copy)
    trade_id = next(c[0] for c in by_system.values() if c).trade.trade_id
    breaks = [b for system, held in by_system.items() if held
              for b in _duplicates(trade_id, system, held)]

    firsts = [held[0] for held in by_system.values() if held]
    deadline = min(c.arrived_at for c in firsts) + rules.time_limit_ms
    if len(firsts) == 1:
        if checked_until > deadline:
            absent = next(s for s in SYSTEMS if s != firsts[0].system)
            breaks.append(Break(trade_id, MISSING, absent, deadline, None, {}))
        return breaks

    last = max(firsts, key=lambda c: c.arrived_at)
    if last.arrived_at > deadline:
        # This replaces "missing". It opened at the same moment, so it is one break, not two.
        breaks.append(Break(trade_id, LATE, last.system, deadline, last.arrived_at,
                            {"late_by_ms": last.arrived_at - deadline}))
    a, b = firsts
    differing = {
        name: {a.system: str(getattr(a.trade, name)), b.system: str(getattr(b.trade, name))}
        for name in COMPARED if not _agree(name, a.trade, b.trade, rules)
    }
    if differing:
        breaks.append(Break(trade_id, MISMATCHED, "", last.arrived_at, None, differing))
    return breaks


class MemoryStore:
    """Keeps everything in memory, for tests and for the online demo."""

    def __init__(self):
        self.checked_until = 0
        self.rejected: dict[tuple, str] = {}
        self._copies: dict[str, dict[tuple, Copy]] = {}
        self._breaks: dict[str, list[Break]] = {}

    def transaction(self):
        return nullcontext()  # nothing here outlives a crash, so there is nothing to protect

    def add_copy(self, copy: Copy) -> None:
        held = self._copies.setdefault(copy.trade.trade_id, {})
        held[copy.system, copy.partition, copy.offset] = copy

    def copies(self, trade_id: str) -> list[Copy]:
        return list(self._copies[trade_id].values())

    def one_sided(self, arrived_before: int) -> list[str]:
        """Trades only one system has sent, first seen before this time."""
        return [
            trade_id for trade_id, held in self._copies.items()
            if len({c.system for c in held.values()}) == 1
            and min(c.arrived_at for c in held.values()) < arrived_before
        ]

    def reject(self, system: str, partition: int, offset: int, arrived_at: int, payload: bytes,
               reason: str) -> None:
        self.rejected[system, partition, offset] = reason

    def save_breaks(self, trade_id: str, breaks: list[Break]) -> None:
        self._breaks[trade_id] = breaks

    def breaks(self) -> list[Break]:
        found = [b for held in self._breaks.values() for b in held]
        return sorted(found, key=lambda b: (b.trade_id, b.kind, b.system))


class Matcher:
    def __init__(self, store, rules: Rules | None = None):
        self.store = store
        self.rules = rules or Rules()

    def receive(self, system: str, partition: int, offset: int, arrived_at: int,
                payload: bytes) -> None:
        try:
            trade = parse(payload)
        except BadMessage as exc:
            self.store.reject(system, partition, offset, arrived_at, payload, str(exc))
            return
        self.store.add_copy(Copy(system, partition, offset, arrived_at, trade))
        self._evaluate(trade.trade_id)

    def check_missing(self, now: int) -> None:
        """Call only when every message that arrived up to `now` has been received."""
        # A clock can be set back. Going back would reopen questions already answered.
        self.store.checked_until = max(self.store.checked_until, now)
        for trade_id in self.store.one_sided(self.store.checked_until - self.rules.time_limit_ms):
            self._evaluate(trade_id)

    def _evaluate(self, trade_id: str) -> None:
        copies = self.store.copies(trade_id)
        self.store.save_breaks(
            trade_id, find_breaks(copies, self.store.checked_until, self.rules))
