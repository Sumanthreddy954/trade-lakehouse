"""Tests with a real Kafka. They run only when KAFKA_TEST_SERVER says where it is."""

import json
import mmap
import os
import random
import shutil
import subprocess
import sys
import threading
import time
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
CONTAINER = os.environ.get("KAFKA_TEST_CONTAINER")  # needed only to stop and start Kafka
SECONDS = int(os.environ.get("KAFKA_TEST_SECONDS", "8"))  # how long the recovery tests send


@pytest.fixture
def admin():
    return AdminClient({"bootstrap.servers": SERVER, "log_level": 2,
                        "reconnect.backoff.max.ms": 500})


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


def test_a_sender_is_ready_before_its_first_message(prefix):
    broker.create_topics(SERVER, prefix)
    sender = broker.Sender(SERVER, prefix, FRONT)
    started = time.monotonic()
    sender.send("T1", payload())
    sender.finish()
    assert time.monotonic() - started < 0.3  # connecting alone takes longer than this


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


def test_a_round_is_fast(prefix, store):
    """It once took 3 seconds, because each question waited behind an open request."""
    with broker.Reader(SERVER, prefix, store) as reader:
        matcher = Matcher(store, RULES)
        check_once(reader, store, matcher)
        started = time.monotonic()
        for _ in range(5):
            check_once(reader, store, matcher)
        assert time.monotonic() - started < 2.5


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


# Recovery: whatever we stop, the result must be the one of a run that was never stopped.

CONSUMER = """
import mmap, sys
from contextlib import contextmanager
from pathlib import Path
from lakehouse.live.commands import watch
from lakehouse.live.matcher import Rules
from lakehouse.live.storage import SqliteStore

server, prefix, path, limit, flag_file = sys.argv[1:]
rules = Rules(time_limit_ms=int(limit))
store = SqliteStore(Path(path), rules)
file = open(flag_file, "r+b")
flag = mmap.mmap(file.fileno(), 1)
save = store.transaction

@contextmanager
def noted():  # lets the test see whether it killed us in the middle of saving
    flag[0] = 1
    with save():
        yield
    flag[0] = 0

store.transaction = noted
watch(server, prefix, store, rules, pause=0)
"""


def result(store):
    return store.breaks(), store.rejected, store.positions()


def start_sending(prefix, simulation):
    """Returns a function that tells when every planted break can be seen."""
    ready, failed = [], []

    def run():
        try:
            broker.send_all(SERVER, prefix, simulation.messages)
            ready.append(time.time() * 1000 + 2 * RULES.time_limit_ms)
        except broker.KafkaUnavailable as exc:
            failed.append(exc)

    def done(store):
        assert failed == [], "the sender gave up"
        return bool(ready) and store.checked_until > ready[0]

    threading.Thread(target=run, daemon=True).start()
    return done


def summary(name, seconds):
    seconds = sorted(seconds) or [0]
    print(f"{name}: {len(seconds)} times, median {seconds[len(seconds) // 2]:.1f} s, "
          f"longest {seconds[-1]:.1f} s")


def test_killing_the_consumer_many_times_changes_nothing(prefix, store, tmp_path):
    simulation = simulate(trades=SECONDS * 500, gap_ms=2, rules=RULES)
    path, flag_file = tmp_path / "killed.sqlite", tmp_path / "flag"
    SqliteStore(path, RULES).close()
    flag_file.write_bytes(b"\0")
    command = [sys.executable, "-c", CONSUMER, SERVER, prefix, str(path),
               str(RULES.time_limit_ms), str(flag_file)]
    rng, finished = random.Random(), threading.Event()
    recovery, in_a_batch, kills, ended_alone = [], [], [], []

    def kill_again_and_again():
        seen = SqliteStore.read_only(path)
        file = flag_file.open("r+b")
        flag = mmap.mmap(file.fileno(), 1)
        while not finished.is_set():
            before, started = seen.checked_until, time.monotonic()
            process = subprocess.Popen(command, stderr=subprocess.DEVNULL)
            end, recovered = started + rng.uniform(0.2, 3), False
            while time.monotonic() < end:
                if not recovered and seen.checked_until > before:
                    recovered = True
                    recovery.append(time.monotonic() - started)
                time.sleep(0.01)
            if len(kills) % 2:  # every second time, wait for the worst moment
                while flag[0] == 0 and time.monotonic() < end + 2:
                    pass
            if process.poll() is not None:
                ended_alone.append(process.returncode)
            process.kill()  # no warning and no chance to clean up
            process.wait()
            kills.append(seen.positions())
            in_a_batch.append(flag[0] == 1)
            flag[0] = 0
        flag.close()
        file.close()
        seen.close()

    done = start_sending(prefix, simulation)
    killer = threading.Thread(target=kill_again_and_again)
    killer.start()
    try:
        watch(SERVER, prefix, store, RULES, stop=lambda: done(store))  # this one is never stopped
    finally:
        finished.set()
        killer.join()
    killed = SqliteStore(path, RULES)
    watch(SERVER, prefix, killed, RULES, stop=lambda: done(killed))
    summary(f"{len(kills)} kills, {sum(in_a_batch)} while saving. Recovery", recovery)

    assert ended_alone == []
    assert len(kills) >= 5 and len(recovery) >= 2 and any(in_a_batch)
    assert result(killed) == result(store)
    assert {(b.trade_id, b.kind, b.system) for b in killed.breaks()} == simulation.expected
    assert sum(killed.positions().values()) == len(simulation.messages)
    killed.close()


@pytest.mark.skipif(not CONTAINER, reason="set KAFKA_TEST_CONTAINER to stop and start Kafka")
@pytest.mark.parametrize("how", ["restart", "kill"])
def test_restarting_kafka_while_messages_flow(prefix, store, tmp_path, admin, how):
    """Trades really do arrive later during an outage, so the planted list no longer applies.
    We compare with an uninterrupted reading of the same messages instead."""
    simulation = simulate(trades=SECONDS * 100, gap_ms=10, rules=RULES)
    docker = shutil.which("docker")
    outages, recovery, failed = [], [], []

    def stop_and_start():
        try:
            seen = SqliteStore.read_only(tmp_path / "breaks.sqlite")
            for _ in range(2):
                time.sleep(SECONDS / 4)
                stopped = time.monotonic()
                for step in (["restart"],) if how == "restart" else (["kill"], ["start"]):
                    subprocess.run([docker, *step, CONTAINER], check=True, capture_output=True)
                while True:
                    try:
                        admin.list_topics(timeout=1)
                        break
                    except broker.KafkaException:
                        continue
                answers, before = time.monotonic(), seen.checked_until
                outages.append(answers - stopped)
                while seen.checked_until == before:
                    assert time.monotonic() < answers + 60, "the consumer did not come back"
                    time.sleep(0.02)
                recovery.append(time.monotonic() - answers)
            seen.close()
        except BaseException as exc:
            failed.append(exc)

    done = start_sending(prefix, simulation)
    stopper = threading.Thread(target=stop_and_start)
    stopper.start()
    watch(SERVER, prefix, store, RULES,
          stop=lambda: failed or (not stopper.is_alive() and done(store)))
    assert failed == []
    summary(f"Kafka {how}: no answer", outages)
    summary("Recovery after that", recovery)

    uninterrupted = SqliteStore(tmp_path / "uninterrupted.sqlite", RULES)
    watch(SERVER, prefix, uninterrupted, RULES, stop=lambda: done(uninterrupted))
    assert result(store) == result(uninterrupted)
    # Kafka holds every message exactly once, although the senders had to retry.
    assert sum(store.positions().values()) == len(simulation.messages)
    assert len(store.rejected) == simulation.unreadable
    uninterrupted.close()
