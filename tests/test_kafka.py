"""Tests with a real Kafka. They run only when KAFKA_TEST_SERVER says where it is."""

import json
import os
import threading
import uuid

import pytest
from test_matcher import BACK, FRONT, payload

from lakehouse.live.consumer import check_once
from lakehouse.live.matcher import SYSTEMS, Matcher, Rules
from lakehouse.live.simulate import SCENARIOS, simulate
from lakehouse.live.storage import SqliteStore

SERVER = os.environ.get("KAFKA_TEST_SERVER")
if not SERVER:
    pytest.skip("set KAFKA_TEST_SERVER to run these", allow_module_level=True)

from confluent_kafka import ConsumerGroupTopicPartitions, Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, ConfigResource  # noqa: E402

from lakehouse.live import broker  # noqa: E402
from lakehouse.live.commands import watch  # noqa: E402

RULES = Rules(time_limit_ms=2_000)  # short, so that the tests do not take minutes


@pytest.fixture
def admin():
    return AdminClient({"bootstrap.servers": SERVER})


@pytest.fixture
def prefix(admin):
    """New topics for every test, removed afterwards."""
    name = f"test-{uuid.uuid4().hex[:8]}"
    broker.create_topics(SERVER, name)
    yield name
    for future in admin.delete_topics(
            [broker.topic_name(name, t) for t in (*SYSTEMS, "clock")]).values():
        future.result()


@pytest.fixture
def store(tmp_path):
    store = SqliteStore(tmp_path / "breaks.sqlite", RULES)
    yield store
    store.close()


def send(prefix, *messages):
    for system, message in messages:
        sender = broker.Sender(SERVER, prefix, system)
        sender.send("T1", message)
        sender.finish()


def read_all(prefix, store):
    with broker.Reader(SERVER, prefix, store) as reader:
        return check_once(reader, store, Matcher(store, RULES))


def delete_before(admin, topic, partition, offset):
    [done] = admin.delete_records([TopicPartition(topic, partition, offset)]).values()
    assert done.result().low_watermark == offset


def test_finds_exactly_the_planted_breaks(prefix, store):
    simulation = simulate(trades=20 * len(SCENARIOS), gap_ms=5, rules=RULES)
    first = []
    sending = threading.Thread(
        target=lambda: first.append(broker.send_all(SERVER, prefix, simulation.messages)))
    sending.start()
    watch(SERVER, prefix, store, RULES,
          stop=lambda: first and store.checked_until > first[0] + simulation.ends_at)
    sending.join()
    assert {(b.trade_id, b.kind, b.system) for b in store.breaks()} == simulation.expected
    assert len(store.breaks()) == len(simulation.expected) > 0
    assert len(store.rejected) == simulation.unreadable
    assert sum(store.positions().values()) == len(simulation.messages)


def test_position_is_kept_in_the_database_only(prefix, store, admin):
    send(prefix, (FRONT, payload()), (BACK, payload()))
    assert read_all(prefix, store) == 2
    assert sum(store.positions().values()) == 2
    group = admin.list_consumer_group_offsets(
        [ConsumerGroupTopicPartitions("break-detector")])["break-detector"].result()
    assert [p for p in group.topic_partitions if p.topic.startswith(prefix)] == []
    assert read_all(prefix, store) == 0
    send(prefix, (FRONT, payload()))
    assert read_all(prefix, store) == 1


def test_stops_when_unread_messages_were_deleted(prefix, store, admin):
    """What Kafka does by itself when it reaches its size limit while we are off."""
    send(prefix, (FRONT, payload()))
    read_all(prefix, store)
    [(_, partition)] = store.positions()
    before = store.positions(), store.checked_until
    send(prefix, (FRONT, payload()), (FRONT, payload()))
    delete_before(admin, broker.topic_name(prefix, FRONT), partition, 2)
    with pytest.raises(broker.PositionLost, match="number 1 of .* now holds 2 up to 3"):
        read_all(prefix, store)
    assert (store.positions(), store.checked_until) == before


def test_stops_when_a_new_database_cannot_read_from_the_beginning(prefix, store, admin):
    send(prefix, (FRONT, payload()), (FRONT, payload()))
    topic = broker.topic_name(prefix, FRONT)
    with broker.Reader(SERVER, prefix, store) as reader:
        [partition] = [p for (name, p), end in reader.ends().items() if name == topic and end]
    delete_before(admin, topic, partition, 1)
    with pytest.raises(broker.PositionLost, match="number 0 of .* now holds 1 up to 2"):
        read_all(prefix, store)


def test_reading_never_jumps_over_deleted_messages(prefix, store, admin):
    """Messages can vanish after we checked the ends. Then the reading itself must stop."""
    send(prefix, *[(FRONT, payload())] * 3)
    with broker.Reader(SERVER, prefix, store) as reader:
        ends = reader.ends()
    [(topic, partition)] = [at for at, end in ends.items() if end]
    delete_before(admin, topic, partition, 2)
    with broker.Reader(SERVER, prefix, store) as reader, pytest.raises(broker.PositionLost):
        list(reader.read_to(ends))
    assert store.positions() == {}


def test_safety_settings(prefix, store, monkeypatch):
    used = {"producer": [], "consumer": []}

    def recording(kind, real):
        return lambda settings: used[kind].append(settings) or real(settings)

    monkeypatch.setattr(broker, "Producer", recording("producer", broker.Producer))
    monkeypatch.setattr(broker, "Consumer", recording("consumer", broker.Consumer))
    broker.Sender(SERVER, prefix, FRONT)
    broker.Reader(SERVER, prefix, store).__exit__()
    assert [p["enable.idempotence"] for p in used["producer"]] == [True, True]
    [consumer] = used["consumer"]
    assert consumer["enable.auto.commit"] is False
    assert consumer["enable.auto.offset.store"] is False
    assert consumer["auto.offset.reset"] == "error"


@pytest.mark.parametrize("resend", [0, 5])
def test_stops_when_a_topic_was_deleted_and_made_again(prefix, store, admin, resend):
    """With new messages the old position looks valid again. We must still notice."""
    send(prefix, (FRONT, payload()))
    read_all(prefix, store)
    topic = broker.topic_name(prefix, FRONT)
    with broker.Reader(SERVER, prefix, store) as running:
        admin.delete_topics([topic])[topic].result()
        broker.create_topics(SERVER, prefix)
        send(prefix, *[(FRONT, payload())] * resend)
        with pytest.raises(broker.PositionLost, match="deleted and made again"):
            running.ends()
    with pytest.raises(broker.PositionLost, match="deleted and made again"):
        read_all(prefix, store)


def test_sender_clock_is_ignored(prefix, store):
    producer = Producer({"bootstrap.servers": SERVER})
    producer.produce(broker.topic_name(prefix, FRONT), payload(), "T1", timestamp=1_000)
    producer.flush()
    read_all(prefix, store)
    [copy] = store.copies("T1")
    assert 0 <= store.checked_until - copy.arrived_at < 60_000


def test_empty_and_unreadable_messages_do_not_stop_the_reader(prefix, store):
    send(prefix, (FRONT, None), (FRONT, b"not a trade"), (FRONT, payload()))
    assert read_all(prefix, store) == 3
    assert len(store.rejected) == 2


def test_waits_when_kafka_does_not_answer(monkeypatch, store):
    monkeypatch.setattr(broker, "TIMEOUT", 1)
    with pytest.raises(broker.KafkaUnavailable):
        broker.Reader("127.0.0.1:1", "none", store)
    assert store.positions() == {}


def test_topics_limit_their_size_and_use_the_broker_clock(prefix, admin):
    names = [broker.topic_name(prefix, t) for t in (*SYSTEMS, "clock")]
    total = 0
    for name in names:
        [future] = admin.describe_configs(
            [ConfigResource(ConfigResource.Type.TOPIC, name)]).values()
        config = {key: entry.value for key, entry in future.result().items()}
        assert config["message.timestamp.type"] == "LogAppendTime"
        partitions = len(admin.list_topics(name, timeout=10).topics[name].partitions)
        total += partitions * (int(config["retention.bytes"]) + int(config["segment.bytes"]))
    assert total < 400 * broker.MB


def test_planted_list_can_be_saved_as_json():
    simulation = simulate(trades=30, id_prefix="R1-")
    saved = json.loads(json.dumps(sorted(simulation.expected)))
    assert {tuple(item) for item in saved} == simulation.expected
    assert all(trade.startswith("R1-") for trade, _, _ in simulation.expected)
