"""Landing zip -> Bronze Parquet.

Bronze keeps every value as the text we received. The file's SHA-256 is part of its
Bronze name, so the folder itself records what is loaded: the same content is skipped,
and changed content for the same day is kept next to the old version.
"""

import csv
import hashlib
import io
import logging
import os
import re
import tempfile
import zipfile
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb

from lakehouse.config import OPTIONAL_COLUMNS, REQUIRED_COLUMNS, Paths

log = logging.getLogger(__name__)

FILE_PATTERN = re.compile(
    r"^CFTC_CUMULATIVE_(?P<asset>[A-Z]+)_(?P<day>\d{4}_\d{2}_\d{2})\.zip$", re.IGNORECASE
)


class IngestError(Exception):
    """The file breaks the contract, so none of it was loaded."""


@dataclass(frozen=True)
class Result:
    file: str
    status: str  # "loaded" or "skipped"
    rows: int


def parse_name(name: str) -> tuple[str, date]:
    match = FILE_PATTERN.match(name)
    if not match:
        raise IngestError(f"{name}: expected CFTC_CUMULATIVE_<ASSET>_<YYYY_MM_DD>.zip")
    day = datetime.strptime(match["day"], "%Y_%m_%d").date()
    return match["asset"].upper(), day


def _read_csv_member(path: Path) -> bytes:
    try:
        with zipfile.ZipFile(path) as archive:
            members = [m for m in archive.namelist() if m.lower().endswith(".csv")]
            if len(members) != 1:
                raise IngestError(f"{path.name}: expected exactly 1 CSV, found {len(members)}")
            return archive.read(members[0])
    except zipfile.BadZipFile as exc:
        raise IngestError(f"{path.name}: not a readable zip (incomplete download?)") from exc


def _inspect(name: str, payload: bytes) -> tuple[list[str], int]:
    """Count rows with Python's csv module, independently of DuckDB, to reconcile against."""
    reader = csv.reader(io.StringIO(payload.decode("utf-8-sig"), newline=""))
    header = next(reader, None)
    if not header:
        raise IngestError(f"{name}: empty file, no header")
    missing = [c for c in REQUIRED_COLUMNS if c not in header]
    if missing:
        raise IngestError(f"{name}: missing required columns {missing}")
    rows = 0
    for row in reader:
        if not row:
            continue
        if len(row) != len(header):
            raise IngestError(
                f"{name}: line {reader.line_num} has {len(row)} values, expected {len(header)}"
            )
        rows += 1
    return header, rows


def bronze_name(path: Path) -> str:
    """The content decides the name, so the same content is never loaded twice."""
    return f"{hashlib.sha256(path.read_bytes()).hexdigest()[:16]}.parquet"


def ingest_file(path: Path, bronze: Path) -> Result:
    asset, day = parse_name(path.name)
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    target = bronze / f"asset_class={asset}" / f"report_date={day}" / bronze_name(path)
    if target.exists():
        return Result(path.name, "skipped", 0)

    payload = _read_csv_member(path)
    header, expected = _inspect(path.name, payload)
    absent = [c for c in OPTIONAL_COLUMNS if c not in header]
    if absent:
        log.warning("%s: optional columns missing, filled with NULL: %s", path.name, absent)
    extra = "".join(f', CAST(NULL AS VARCHAR) AS "{c}"' for c in absent)

    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_suffix(".partial")
    with tempfile.TemporaryDirectory() as tmp:
        csv_path = Path(tmp) / "data.csv"
        csv_path.write_bytes(payload)
        con = duckdb.connect()
        try:
            con.execute("SET preserve_insertion_order = true")
            con.execute(
                f"""
                CREATE TABLE bronze AS
                SELECT *{extra},
                    row_number() OVER () AS _row_number,
                    ?::VARCHAR AS _source_file,
                    ?::VARCHAR AS _file_sha256,
                    ?::BIGINT AS _source_row_count,
                    ?::VARCHAR AS _asset_class,
                    ?::DATE AS _report_date,
                    ?::TIMESTAMP AS _ingested_at
                FROM read_csv(?, header = true, all_varchar = true, delim = ',',
                              quote = '"', escape = '"')
                """,
                [
                    path.name, sha, expected, asset, day,
                    datetime.now(UTC).replace(tzinfo=None), str(csv_path),
                ],
            )
            actual = con.execute("SELECT count(*) FROM bronze").fetchone()[0]
            if actual != expected:
                raise IngestError(f"{path.name}: CSV has {expected} rows but {actual} were read")
            con.execute(
                f"COPY bronze TO '{str(partial).replace(chr(39), chr(39) * 2)}' "
                "(FORMAT parquet, COMPRESSION zstd)"
            )
        finally:
            con.close()
    # Rename is atomic, so a crash can never leave a half-written .parquet behind.
    os.replace(partial, target)
    return Result(path.name, "loaded", actual)


def ingest_all(paths: Paths) -> list[Result]:
    files = sorted(p for p in paths.landing.glob("*") if p.suffix.lower() == ".zip")
    if not files:
        raise IngestError(f"no zip files in {paths.landing}")
    results, errors = [], []
    for path in files:
        try:
            result = ingest_file(path, paths.bronze)
            log.info("%-7s %s (%d rows)", result.status, result.file, result.rows)
            results.append(result)
        except IngestError as exc:  # one bad file must not block the others
            log.error("%s", exc)
            errors.append(str(exc))
    if errors:
        raise IngestError(f"{len(errors)} of {len(files)} files failed: " + "; ".join(errors))
    return results
