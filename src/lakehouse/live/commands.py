"""The commands behind `lakehouse live`. Kafka is imported here only, so it stays optional."""

import json
import logging
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path

from lakehouse.config import live_folder
from lakehouse.live import consumer, recording
from lakehouse.live.matcher import SYSTEMS, Matcher, Rules
from lakehouse.live.simulate import simulate
from lakehouse.live.storage import SqliteStore, StorageError

try:
    from lakehouse.live import broker
except ModuleNotFoundError as exc:
    if exc.name != "confluent_kafka":
        raise
    sys.exit('ERROR the live commands need Kafka support: pip install -e ".[live]"')

log = logging.getLogger("lakehouse.live")

COMPOSE = "docker compose -f docker-compose.kafka.yml"
PREFIX = "trades"
DRIFT_WARNING_MS = 2_000


def database() -> Path:
    return live_folder() / "breaks.sqlite"


def planted_file() -> Path:
    return live_folder() / "planted.json"


def watch(server: str, prefix: str, store: SqliteStore, rules: Rules,
          stop: Callable[[], bool] = lambda: False, pause: float = 0.5) -> None:
    """Keep matching until stopped. If Kafka goes away, wait for it and carry on."""
    matcher = Matcher(store, rules)
    while not stop():
        try:
            with broker.Reader(server, prefix, store) as reader:
                drift = reader.time() - time.time() * 1000
                if abs(drift) > DRIFT_WARNING_MS:
                    log.warning("Kafka's clock is %.1f s away from this computer's. Breaks use "
                                "Kafka's clock only, but please sync the Windows clock.",
                                drift / 1000)
                log.info("Reading from %s. Press Ctrl+C to stop.", server)
                before = None
                while not stop():
                    count = consumer.check_once(reader, store, matcher)
                    now = store.counts()
                    if now != before:
                        log.info("%d new messages. Breaks: %d open, %d resolved.", count, *now)
                        before = now
                    time.sleep(pause)
        except broker.KafkaUnavailable as exc:
            log.warning("Kafka does not answer at %s (%s). Trying again. To start it: "
                        "%s up -d --wait", server, exc, COMPOSE)
            time.sleep(2)


def run_watch(server: str, time_limit_ms: int) -> None:
    rules = Rules(time_limit_ms=time_limit_ms)
    try:
        store = SqliteStore(database(), rules)
    except StorageError as exc:
        sys.exit(f"ERROR {exc}\nThe file is {database()}")
    try:
        watch(server, PREFIX, store, rules)
    except broker.PositionLost as exc:
        sys.exit(
            f"ERROR stopped, because {exc}.\n"
            "Messages we have not read are gone, so some breaks could be wrong. Nothing was "
            f"skipped, and the breaks found so far are still in {database()}.\n"
            f"To begin again, rename that file and empty Kafka: {COMPOSE} down -v")
    except KeyboardInterrupt:
        log.info("Stopped. The next start reads on from here.")
    finally:
        store.close()


def run_send(server: str, trades: int, gap_ms: int, time_limit_ms: int,
             only: str | None = None) -> None:
    """Send made-up trades with planted breaks, and note which breaks those are."""
    run = f"R{int(time.time())}-"  # so that a second run does not repeat the first one's trades
    simulation = simulate(trades, seed=int(time.time()), gap_ms=gap_ms,
                          rules=Rules(time_limit_ms=time_limit_ms), id_prefix=run)
    print(f"Sending {len(simulation.messages):,} messages for {trades:,} trades. This takes "
          f"about {simulation.messages[-1].send_at / 1000:.0f} s.")
    try:
        first = broker.send_all(server, PREFIX, simulation.messages, (only,) if only else SYSTEMS)
    except broker.KafkaUnavailable as exc:
        sys.exit(f"ERROR Kafka does not answer ({exc}). To start it: {COMPOSE} up -d --wait")
    if only:
        print(f"Sent {only} only, so there is no list of planted breaks to compare with.")
        return
    planted_file().parent.mkdir(parents=True, exist_ok=True)
    planted_file().write_text(json.dumps({
        "run": run, "ready_at": first + simulation.ends_at, "messages": len(simulation.messages),
        "expected": sorted(simulation.expected)}), encoding="utf-8")
    print("Done. When the last time limits have passed, run: lakehouse live compare")


def run_record(server: str) -> None:
    """Make the recording for the online page: a short run through Kafka, on topics of its own."""
    prefix = f"recording-{int(time.time())}"
    simulation = simulate(trades=120, seed=7)
    print(f"Recording {len(simulation.messages)} messages. This takes about a minute.")
    try:
        broker.send_all(server, prefix, simulation.messages)
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
            store = SqliteStore(Path(folder) / "recording.sqlite")
            with broker.Reader(server, prefix, store) as reader:
                messages = [m for batch in reader.read_to(reader.ends()) for m in batch]
            store.close()
    except broker.KafkaUnavailable as exc:
        sys.exit(f"ERROR Kafka does not answer ({exc}). To start it: {COMPOSE} up -d --wait")
    recording.save(messages, simulation.expected, simulation.ends_at)
    print(f"Saved {recording.FILE}")
    try:
        broker.delete_topics(server, prefix)
    except broker.KafkaUnavailable as exc:
        print(f"WARNING the topics {prefix}.* could not be deleted ({exc})")


def run_compare() -> None:
    """Check the breaks found in the last sent run against the planted ones."""
    if not planted_file().exists() or not database().exists():
        sys.exit("ERROR nothing to compare yet: run `live watch` and `live send` first")
    planted = json.loads(planted_file().read_text(encoding="utf-8"))
    store = SqliteStore.read_only(database())
    wait = (planted["ready_at"] - store.checked_until) / 1000
    found = [b for b in store.breaks() if b.trade_id.startswith(planted["run"])]
    store.close()
    if wait > 0:
        sys.exit(f"Not finished: the detector still has {wait:.0f} s to go. Is `live watch` on?")
    expected = {tuple(item) for item in planted["expected"]}
    seen = {(b.trade_id, b.kind, b.system) for b in found}
    print(f"{planted['messages']:,} messages, {len(expected):,} planted breaks")
    for kind in sorted({kind for _, kind, _ in expected | seen}):
        print(f"  {kind:<24}planted {sum(k == kind for _, k, _ in expected):>5}"
              f"   found {sum(k == kind for _, k, _ in seen):>5}")
    print(f"  not found: {len(expected - seen)}   not planted: {len(seen - expected)}")
    if expected != seen:
        for item in sorted(expected ^ seen)[:10]:
            print("  differs:", *item)
        sys.exit("ERROR the breaks do not match. If Kafka was stopped while the trades were being "
                 "sent, they really did arrive later, so `late` and `missing` may differ.")
    print("Exactly the planted breaks were found.")
