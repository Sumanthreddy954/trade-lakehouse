"""A short run through a real Kafka, saved as a file. The online page replays it without Kafka."""

import json
from pathlib import Path

from lakehouse.config import REPO_ROOT
from lakehouse.live.matcher import Matcher, MemoryStore

FILE = REPO_ROOT / "dashboard" / "recording.json"


def save(messages: list[tuple], planted: set[tuple], length: int, path: Path = FILE) -> None:
    start = min(arrived_at for _, _, _, arrived_at, _ in messages)
    path.write_text(json.dumps({
        "note": "Synthetic trades, recorded from Kafka with `lakehouse live record`. "
                "Times are milliseconds after the first message.",
        "length": length,
        "planted": sorted(planted),
        "messages": [[system, partition, offset, arrived_at - start, payload.decode()]
                     for system, partition, offset, arrived_at, payload in messages],
    }, indent=0) + "\n", encoding="utf-8", newline="\n")


def replay(path: Path = FILE) -> tuple[MemoryStore, dict]:
    """Run the live detector's own rules over the recording. Returns the breaks as they stood at
    the end of it."""
    recorded = json.loads(path.read_text(encoding="utf-8"))
    store = MemoryStore()
    matcher = Matcher(store)
    for system, partition, offset, arrived_at, payload in recorded["messages"]:
        matcher.receive(system, partition, offset, arrived_at, payload.encode())
    matcher.check_missing(recorded["length"])
    return store, recorded
