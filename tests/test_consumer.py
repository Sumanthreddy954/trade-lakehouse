"""The order of one round, with a fake Kafka that lets messages arrive in the middle of it."""

import pytest
from test_matcher import BACK, FRONT, LIMIT, payload

from lakehouse.live.consumer import check_once
from lakehouse.live.matcher import LATE, MISSING, Matcher, MemoryStore


class FakeKafka:
    def __init__(self):
        self.clock = 0
        self.messages = []
        self.position = 0
        self.after_time = self.after_ends = lambda: None

    def arrive(self, system):
        self.messages.append((system, 0, len(self.messages), self.clock, payload()))

    def _then(self, name):
        action = getattr(self, name)
        setattr(self, name, lambda: None)
        action()

    def time(self):
        now = self.clock
        self._then("after_time")
        return now

    def ends(self):
        end = len(self.messages)
        self._then("after_ends")
        return end

    def read_to(self, end):
        while self.position < end:
            self.position += 1
            yield [self.messages[self.position - 1]]


@pytest.fixture
def kafka():
    return FakeKafka()


@pytest.fixture
def round_(kafka):
    store = MemoryStore()
    matcher = Matcher(store)

    def run():
        check_once(kafka, store, matcher)
        return [(b.kind, b.system, b.opened_at, b.resolved_at) for b in store.breaks()]

    return run


def test_slow_reading_does_not_make_a_trade_missing(kafka, round_):
    kafka.arrive(FRONT)
    kafka.clock = LIMIT
    kafka.arrive(BACK)
    kafka.clock = 100 * LIMIT  # both arrived in time, but we were switched off
    assert round_() == []


def test_message_arriving_on_time_just_after_we_took_the_time(kafka, round_):
    kafka.arrive(FRONT)
    kafka.clock = LIMIT
    kafka.after_time = lambda: kafka.arrive(BACK)
    assert round_() == []
    kafka.clock = 100 * LIMIT
    assert round_() == []


def test_late_message_before_we_see_the_end_is_late_and_never_missing(kafka, round_):
    kafka.arrive(FRONT)
    kafka.clock = LIMIT + 1
    kafka.after_time = lambda: kafka.arrive(BACK)
    assert round_() == [(LATE, BACK, LIMIT, LIMIT + 1)]


def test_late_message_after_we_saw_the_end_is_missing_then_late(kafka, round_):
    kafka.arrive(FRONT)
    kafka.clock = LIMIT + 1
    kafka.after_ends = lambda: kafka.arrive(BACK)
    assert round_() == [(MISSING, BACK, LIMIT, None)]
    assert round_() == [(LATE, BACK, LIMIT, LIMIT + 1)]  # the same break, now resolved


def test_time_is_taken_before_the_ends(kafka, round_):
    """The other way round, a trade that came in on time would be called missing."""
    kafka.arrive(FRONT)
    kafka.clock = LIMIT

    def arrive_and_wait():
        kafka.arrive(BACK)
        kafka.clock = 2 * LIMIT

    kafka.after_ends = arrive_and_wait
    assert round_() == []
