"""Everything that talks to Kafka: the topics, the two senders and the reader.

The SQLite file is the only record of how far we have read. Nothing is saved in Kafka, and if the
saved position is no longer there we stop, because skipping messages would give wrong breaks.
"""

import time
from collections.abc import Iterator

from confluent_kafka import (
    TIMESTAMP_LOG_APPEND_TIME,
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicCollection,
    TopicPartition,
)
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

from lakehouse.live.matcher import SYSTEMS
from lakehouse.live.simulate import Message
from lakehouse.live.storage import SqliteStore, StorageError

SERVER = "127.0.0.1:9092"
PARTITIONS = 3
TIMEOUT = 10  # seconds
SEND_TIMEOUT = 120  # a sender keeps its messages and retries while Kafka restarts
MB = 1024 * 1024

# The broker's clock stamps every message, so the two senders' own clocks do not matter.
# Kafka deletes whole segments, so a partition can hold its limit plus one segment:
# 2 topics x 3 partitions x (48 + 8) MB = 336 MB. The rest of the 1 GB is room for what arrives
# between two clean-ups.
TRADE_TOPIC = {
    "message.timestamp.type": "LogAppendTime",
    "retention.ms": "-1",
    "retention.bytes": str(48 * MB),
    "segment.bytes": str(8 * MB),
}
CLOCK_TOPIC = TRADE_TOPIC | {"retention.bytes": str(MB), "segment.bytes": str(MB)}


class KafkaUnavailable(Exception):
    """Kafka does not answer. Nothing is lost: we can try again later."""


class PositionLost(Exception):
    """Kafka no longer holds the next message we must read. A person has to decide what to do."""


def topic_name(prefix: str, name: str) -> str:
    return f"{prefix}.{name}"


def _client(server: str, **settings) -> dict:
    # Problems are raised as exceptions here, so the library need not print them as well.
    return {
        "bootstrap.servers": server, "log_level": 2, "error_cb": lambda _: None,
        "reconnect.backoff.max.ms": 1000,  # after an outage, look for Kafka every second
    } | settings


def create_topics(server: str, prefix: str) -> dict[str, str]:
    """Make the topics that do not exist yet. Returns the ID of each trade topic."""
    admin = AdminClient(_client(server))
    trades = [topic_name(prefix, system) for system in SYSTEMS]
    topics = [NewTopic(name, PARTITIONS, 1, config=TRADE_TOPIC) for name in trades]
    topics.append(NewTopic(topic_name(prefix, "clock"), 1, 1, config=CLOCK_TOPIC))
    try:
        for made in admin.create_topics(topics, request_timeout=TIMEOUT).values():
            try:
                made.result()
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
        # A new topic can stay unknown for a moment after Kafka has said that it is made.
        give_up = time.monotonic() + TIMEOUT
        while True:
            try:
                return _topic_ids(admin, trades)
            except KafkaException as exc:
                if (exc.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART
                        or time.monotonic() > give_up):
                    raise
                time.sleep(0.1)
    except KafkaException as exc:
        raise KafkaUnavailable(str(exc)) from exc


def delete_topics(server: str, prefix: str) -> None:
    names = [topic_name(prefix, name) for name in (*SYSTEMS, "clock")]
    admin = AdminClient(_client(server))  # kept in a variable: it must live until the answers come
    try:
        for future in admin.delete_topics(names).values():
            future.result()
    except KafkaException as exc:
        raise KafkaUnavailable(str(exc)) from exc


def _topic_ids(admin: AdminClient, topics: list[str]) -> dict[str, str]:
    described = admin.describe_topics(TopicCollection(topics), request_timeout=TIMEOUT)
    return {name: str(future.result().topic_id) for name, future in described.items()}


class Sender:
    """One system. Its messages are never doubled or reordered by a retry after a lost reply."""

    def __init__(self, server: str, prefix: str, system: str):
        self._topic = topic_name(prefix, system)
        self._producer = Producer(_client(server, **{
            "enable.idempotence": True, "message.timeout.ms": SEND_TIMEOUT * 1000}))
        self._failed = None
        self.first_stored_at = None  # broker time of the first message
        # Connecting takes up to a second and happens at the first message. This one is not a
        # trade, so no trade is sent late because of it.
        self._producer.produce(topic_name(prefix, "clock"), b"ready", on_delivery=self._ready)
        self.finish()

    def _ready(self, error, _) -> None:
        self._failed = error

    def _stored(self, error, message) -> None:
        if error:
            self._failed = error
        elif self.first_stored_at is None:
            self.first_stored_at = message.timestamp()[1]

    def send(self, key: str, payload: bytes) -> None:
        while True:
            try:
                self._producer.produce(self._topic, payload, key, on_delivery=self._stored)
                break
            except BufferError:  # we are faster than Kafka: wait for room
                self._producer.poll(0.1)
        self._producer.poll(0)
        self._check()

    def finish(self) -> None:
        """Return only when Kafka has stored every message."""
        if self._producer.flush(SEND_TIMEOUT + TIMEOUT):
            raise KafkaUnavailable("some messages were not stored")
        self._check()

    def _check(self) -> None:
        if self._failed:
            raise KafkaUnavailable(f"a message was not stored: {self._failed}")


def send_all(server: str, prefix: str, messages: list[Message],
             systems: tuple[str, ...] = SYSTEMS) -> int:
    """Send each message at its own time. Returns the broker's time for the first one."""
    create_topics(server, prefix)
    senders = {system: Sender(server, prefix, system) for system in systems}
    start = time.monotonic()
    for message in messages:
        if message.system not in senders:
            continue
        time.sleep(max(0, start + message.send_at / 1000 - time.monotonic()))
        senders[message.system].send(message.key, message.payload)
    for sender in senders.values():
        sender.finish()
    return min(s.first_stored_at for s in senders.values() if s.first_stored_at is not None)


class Reader:
    """Reads both trade topics from the position saved in the store."""

    def __init__(self, server: str, prefix: str, store: SqliteStore):
        self._systems = {topic_name(prefix, system): system for system in SYSTEMS}
        self._clock_topic = topic_name(prefix, "clock")
        self._ids = create_topics(server, prefix)
        self._admin = AdminClient(_client(server))
        # A topic that was deleted and made again counts from zero. An old position could then
        # look valid. The topic's ID tells the two apart. The cluster's ID would not: the image
        # gives every new Kafka the same one.
        for topic, topic_id in self._ids.items():
            try:
                store.keep_setting(f"topic {topic}", topic_id)
            except StorageError:
                raise PositionLost(f"the topic {topic} was deleted and made again") from None
        saved = store.positions()
        self._next = {
            (topic, partition): saved.get((system, partition), 0)
            for topic, system in self._systems.items() for partition in range(PARTITIONS)
        }
        self._clock = Producer(_client(server, **{
            "enable.idempotence": True, "message.timeout.ms": TIMEOUT * 1000}))
        self._consumer = Consumer(_client(server, **{
            "group.id": "break-detector",  # the library asks for a name; we save nothing under it
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "error",
        }))
        self._consumer.assign(
            [TopicPartition(topic, partition, offset)
             for (topic, partition), offset in self._next.items()])

    def __enter__(self) -> "Reader":
        return self

    def __exit__(self, *_) -> None:
        self._consumer.close()

    def time(self) -> int:
        """The broker's time now. We store a small message and read the stamp it was given."""
        answer = []
        self._clock.produce(self._clock_topic, b"", on_delivery=lambda *reply: answer.append(reply))
        self._clock.flush(TIMEOUT * 2)
        if not answer or answer[0][0]:
            raise KafkaUnavailable(str(answer[0][0]) if answer else "no reply")
        return self._stamp(answer[0][1])

    @staticmethod
    def _stamp(message) -> int:
        kind, stamp = message.timestamp()
        if kind != TIMESTAMP_LOG_APPEND_TIME:
            raise RuntimeError(f"{message.topic()} does not use the broker's clock (LogAppendTime)")
        return stamp

    def ends(self) -> dict[tuple[str, int], int]:
        """Where each partition ends now. Also checks that our next message still exists."""
        try:
            if _topic_ids(self._admin, list(self._ids)) != self._ids:
                raise PositionLost("a topic was deleted and made again")
            # All partitions in one question, on a connection of its own. The consumer's own
            # connection is busy waiting for messages, and would answer half a second later.
            first = self._offsets(OffsetSpec.earliest())
            ends = self._offsets(OffsetSpec.latest())
            for (topic, partition), position in self._next.items():
                low, high = first[topic, partition], ends[topic, partition]
                if not low <= position <= high:
                    raise PositionLost(
                        f"the next message to read is number {position} of {topic}, partition "
                        f"{partition}, but Kafka now holds {low} up to {high}")
            return ends
        except KafkaException as exc:
            raise KafkaUnavailable(str(exc)) from exc

    def _offsets(self, which: OffsetSpec) -> dict[tuple[str, int], int]:
        asked = {TopicPartition(topic, partition): which for topic, partition in self._next}
        answers = self._admin.list_offsets(asked, request_timeout=TIMEOUT)
        return {(at.topic, at.partition): future.result().offset for at, future in answers.items()}

    def read_to(self, ends: dict[tuple[str, int], int]) -> Iterator[list[tuple]]:
        """Batches of (system, partition, offset, arrived_at, payload), up to these ends."""
        quiet_since = time.monotonic()
        while any(self._next[partition] < end for partition, end in ends.items()):
            batch = []
            for message in self._consumer.consume(500, timeout=0.5):
                self._raise_error(message)
                at = message.topic(), message.partition()
                if message.offset() != self._next[at]:
                    raise PositionLost(f"expected message {self._next[at]} of {at[0]}, partition "
                                       f"{at[1]}, but got {message.offset()}")
                self._next[at] += 1
                batch.append((self._systems[at[0]], at[1], message.offset(), self._stamp(message),
                              message.value() or b""))
            if batch:
                quiet_since = time.monotonic()
                yield batch
            elif time.monotonic() - quiet_since > TIMEOUT:
                raise KafkaUnavailable("messages are waiting, but none arrive")

    @staticmethod
    def _raise_error(message) -> None:
        error = message.error()
        if error is None:
            return
        if error.code() in (KafkaError._AUTO_OFFSET_RESET, KafkaError.OFFSET_OUT_OF_RANGE):
            raise PositionLost(str(error))
        raise KafkaUnavailable(str(error))
