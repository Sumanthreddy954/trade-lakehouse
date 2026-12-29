"""Paths and the file contract. Sample and real data never share a folder or database."""

import os
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(os.environ.get("LAKEHOUSE_HOME", Path(__file__).resolve().parents[2]))
SOURCES = ("sample", "real")

# Ingestion fails if one of these is missing: the models cannot work without them.
REQUIRED_COLUMNS = (
    "Dissemination Identifier",
    "Original Dissemination Identifier",
    "Action type",
    "Event type",
    "Event timestamp",
    "Asset Class",
    "Product name",
    "Cleared",
    "Execution Timestamp",
    "Effective Date",
    "Expiration Date",
    "Notional amount-Leg 1",
    "Notional currency-Leg 1",
    "Notional quantity-Leg 1",
)
# Added as NULL when a file does not have them.
OPTIONAL_COLUMNS = ("Dissemination Timestamp", "UPI FISN", "UPI Underlier Name")


@dataclass(frozen=True)
class Paths:
    base: Path

    @classmethod
    def for_source(cls, source: str) -> "Paths":
        if source not in SOURCES:
            raise ValueError(f"source must be one of {SOURCES}, got {source!r}")
        data = Path(os.environ.get("LAKEHOUSE_DATA", REPO_ROOT / "data"))
        return cls(data / source)

    @property
    def landing(self) -> Path:
        return self.base / "landing"

    @property
    def bronze(self) -> Path:
        return self.base / "bronze"

    @property
    def database(self) -> Path:
        return self.base / "lakehouse.duckdb"
