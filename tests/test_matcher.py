import json
import random
from decimal import Decimal

import pytest

from lakehouse.live.matcher import (
    CONFLICTING_DUPLICATE,
    DUPLICATE,
    LATE,
    MISMATCHED,
    MISSING,
    BadMessage,
    Matcher,
    MemoryStore,
    Rules,
    parse,
)
from lakehouse.live.simulate import SCENARIOS, simulate
from lakehouse.live.storage import SqliteStore

FRONT, BACK = "front_office", "back_office"
LIMIT = Rules().time_limit_ms
START = 1_000_000


def payload(**changes) -> bytes:
    return json.dumps({
        "trade_id": "T1", "price": "100", "notional": "5000000", "currency": "USD",
        "direction": "BUY", "trade_date": "2026-01-05", "settlement_date": "2026-01-07",
    } | changes).encode()


class Feed:
    """Hands messages to a matcher and numbers them as Kafka would."""

    def __init__(self, store=None):
        self.store = store or MemoryStore()
        self.matcher = Matcher(self.store)
        self.offsets = {FRONT: 0, BACK: 0}

    def send(self, system, after=0, **changes):
        self.receive(system, self.offsets[system], START + after, payload(**changes))
        self.offsets[system] += 1

    def receive(self, system, offset, arrived_at, message):
        with self.store.transaction():
            self.matcher.receive(system, 0, offset, arrived_at, message)

    def check(self, after):
        with self.store.transaction():
            self.matcher.check_missing(START + after)

    @property
    def kinds(self):
        return [(b.kind, b.system) for b in self.store.breaks()]


@pytest.fixture(params=["memory", "sqlite"])
def feed(request, tmp_path):
    """Every rule must hold with both ways of keeping the data."""
    if request.param == "memory":
        yield Feed()
        return
    store = SqliteStore(tmp_path / "breaks.sqlite")
    yield Feed(store)
    store.close()


def test_matching_trades_have_no_break(feed):
    feed.send(FRONT)
    feed.send(BACK, after=10)
    feed.check(after=10 * LIMIT)
    assert feed.kinds == []


@pytest.mark.parametrize(("first", "second"), [(FRONT, BACK), (BACK, FRONT)])
def test_time_limit_is_exact(first, second):
    on_time, late = Feed(), Feed()
    for feed, delay in ((on_time, LIMIT), (late, LIMIT + 1)):
        feed.send(first)
        feed.send(second, after=delay)
    assert on_time.kinds == []
    assert late.kinds == [(LATE, second)]


def test_missing_only_after_the_limit_has_passed(feed):
    feed.send(FRONT)
    feed.check(after=LIMIT)
    assert feed.kinds == []
    feed.check(after=LIMIT + 1)
    assert feed.kinds == [(MISSING, BACK)]


def test_repeat_exactly_at_the_limit_does_not_make_the_other_side_missing(feed):
    feed.send(FRONT)
    feed.check(after=LIMIT)
    feed.send(FRONT, after=LIMIT)
    assert feed.kinds == [(DUPLICATE, FRONT)]


def test_missing_becomes_late_and_is_resolved_not_counted_twice(feed):
    feed.send(FRONT)
    feed.check(after=2 * LIMIT)
    [missing] = feed.store.breaks()
    assert missing.resolved_at is None
    feed.send(BACK, after=3 * LIMIT)
    [late] = feed.store.breaks()
    assert (late.kind, late.system) == (LATE, BACK)
    assert late.opened_at == missing.opened_at == START + LIMIT
    assert late.resolved_at == START + 3 * LIMIT


def test_missing_stays_open_when_the_same_system_sends_again(feed):
    feed.send(FRONT)
    feed.check(after=2 * LIMIT)
    feed.send(FRONT, after=2 * LIMIT + 1)
    assert feed.kinds == [(DUPLICATE, FRONT), (MISSING, BACK)]


def test_clock_going_back_does_not_close_a_missing_break(feed):
    feed.send(FRONT)
    feed.check(after=2 * LIMIT)
    feed.check(after=0)
    feed.send(FRONT, after=1)
    assert (MISSING, BACK) in feed.kinds


@pytest.mark.parametrize(
    ("field", "front", "back", "agrees"),
    [
        # 0.01% of 100 is exactly 0.01. With floats, 100 - 99.99 is slightly more than 0.01.
        ("price", "100", "99.99", True),
        ("price", "100", "99.9899999999", False),
        ("notional", "5000000.00", "5000000.01", True),
        ("notional", "5000000.00", "5000000.0100001", False),
        ("notional", "90071992547409930.00", "90071992547409930.02", False),
        ("currency", "USD", "EUR", False),
        ("direction", "BUY", "SELL", False),
        ("trade_date", "2026-01-05", "2026-01-06", False),
        ("settlement_date", "2026-01-07", "2026-01-08", False),
    ],
)
def test_tolerances_are_exact(feed, field, front, back, agrees):
    feed.send(FRONT, **{field: front})
    feed.send(BACK, **{field: back})
    if agrees:
        assert feed.kinds == []
    else:
        [found] = feed.store.breaks()
        assert found.kind == MISMATCHED and found.resolved_at is None
        assert found.details == {field: {FRONT: front, BACK: back}}


def test_identical_duplicate_is_reported_once_and_needs_no_action(feed):
    feed.send(FRONT, price="100")
    feed.send(FRONT, after=5, price="100.00")  # the same number, written differently
    feed.send(FRONT, after=6)
    feed.send(BACK, after=7)
    [found] = feed.store.breaks()
    assert (found.kind, found.system) == (DUPLICATE, FRONT)
    assert found.details == {"extra_copies": 2}
    assert found.opened_at == found.resolved_at == START + 5


def test_duplicate_with_other_values_shows_both_and_stays_open(feed):
    feed.send(FRONT, price="100")
    feed.send(BACK, after=1, price="100")
    feed.send(BACK, after=2, price="101", currency="EUR")
    [found] = feed.store.breaks()  # the first copy still matches, so there is no mismatch
    assert (found.kind, found.system) == (CONFLICTING_DUPLICATE, BACK)
    assert found.resolved_at is None
    assert found.details == {
        "price": {"first": "100", "later": ["101"]},
        "currency": {"first": "USD", "later": ["EUR"]},
    }


def test_conflicting_duplicate_never_replaces_the_first_copy(feed):
    """The second copy would fix the mismatch. We must not decide that silently."""
    feed.send(FRONT, price="100")
    feed.send(BACK, price="105")
    feed.send(BACK, after=1, price="100")
    assert feed.kinds == [(CONFLICTING_DUPLICATE, BACK), (MISMATCHED, "")]


def test_reading_the_same_message_again_changes_nothing(feed):
    feed.send(FRONT)
    before = feed.store.breaks()
    feed.receive(FRONT, 0, START, payload())
    assert feed.store.breaks() == before == []


@pytest.mark.parametrize(
    ("message", "reason"),
    [
        (b"not json", "unreadable"),
        (b"\xff\xfe", "unreadable"),
        (b"[]", "not a JSON object"),
        (b'{"direction": "BUY"}', "missing field"),
        (payload(price=100.1), "price must be sent as text"),
        (payload(price="NaN"), "price must be above zero"),
        (payload(notional="ten"), "notional is not a number"),
        (payload(notional="-5"), "notional must be above zero"),
        (payload(direction="HOLD"), "direction must be"),
        (payload(settlement_date="2026-02-30"), "unreadable"),
        (payload(trade_id=" "), "trade_id is empty"),
        (payload(trade_id="\ud800"), "unreadable"),  # could not be saved
        (payload(price="1E+9999999"), "price has more than"),  # could not be compared
        (payload(notional="1.00000000001"), "notional has more than"),
    ],
)
def test_unreadable_messages_are_set_aside_with_a_reason(feed, message, reason):
    with pytest.raises(BadMessage, match=reason):
        parse(message)
    feed.receive(FRONT, 0, START, message)
    assert reason in feed.store.rejected[FRONT, 0, 0]
    assert feed.kinds == []


def test_amounts_are_decimals():
    trade = parse(payload(price="0.1", notional="0.30"))
    assert isinstance(trade.price, Decimal) and isinstance(trade.notional, Decimal)
    assert trade.price * 3 == trade.notional  # not true with floats


def run(simulation, order=None):
    store = MemoryStore()
    matcher = Matcher(store)
    offsets, numbered = {FRONT: 0, BACK: 0}, []
    for message in simulation.messages:
        numbered.append((message, offsets[message.system]))
        offsets[message.system] += 1
    for message, offset in order(numbered) if order else numbered:
        matcher.receive(message.system, 0, offset, START + message.send_at, message.payload)
    matcher.check_missing(START + simulation.ends_at)
    return store


@pytest.mark.parametrize("seed", range(5))
def test_finds_exactly_the_planted_breaks(seed):
    simulation = simulate(trades=20 * len(SCENARIOS), seed=seed)
    store = run(simulation)
    assert {(b.trade_id, b.kind, b.system) for b in store.breaks()} == simulation.expected
    assert len(store.breaks()) == len(simulation.expected)
    assert {kind for _, kind, _ in simulation.expected} == {
        MISSING, LATE, MISMATCHED, DUPLICATE, CONFLICTING_DUPLICATE}
    assert len(store.rejected) == simulation.unreadable > 0


@pytest.mark.parametrize("seed", range(5))
def test_result_does_not_depend_on_which_system_is_read_first(seed):
    """Kafka keeps the order inside one topic, but not between two."""
    simulation = simulate(trades=10 * len(SCENARIOS), seed=seed)

    def reorder(numbered):
        rng = random.Random(seed)
        queues = [[n for n in numbered if n[0].system == s] for s in (FRONT, BACK)]
        while any(queues):
            queue = rng.choice([q for q in queues if q])
            for _ in range(min(len(queue), rng.randint(1, 50))):
                yield queue.pop(0)

    assert run(simulation, reorder).breaks() == run(simulation).breaks()
