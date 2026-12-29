"""Read the replay file and fold its operations into the records that are live at one input cut."""
import csv
import hashlib
import io
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

COLUMNS = ["cursor", "operation", "record_key", "event_time_utc", "actor", "kind", "target_actor", "tag"]
OPERATIONS = ("create", "delete")
KINDS = ("post", "reply", "repost")


@dataclass(frozen=True)
class Operation:
    cursor: int
    operation: str
    key: str
    time: datetime
    actor: str
    kind: str
    target: str | None
    tag: str | None


@dataclass(frozen=True)
class Ledger:
    records: Mapping[str, Operation]
    cursor: int


def _parse(row: dict[str, str], line: int) -> Operation:
    if row["operation"] not in OPERATIONS or row["kind"] not in KINDS:
        raise ValueError(f"line {line}: unknown operation or kind")
    time = datetime.fromisoformat(row["event_time_utc"])
    if time.tzinfo is None:
        raise ValueError(f"line {line}: event time needs a time zone")
    target = row["target_actor"] or None
    if row["operation"] == "create" and (row["kind"] != "post") != (target is not None):
        raise ValueError(f"line {line}: replies and reposts name a target, posts do not")
    tag = row["tag"].strip().lower() or None
    cursor, operation, key = int(row["cursor"]), row["operation"], row["record_key"]
    return Operation(cursor, operation, key, time, row["actor"], row["kind"], target, tag)


def _read_operations(source: Iterable[str]) -> list[Operation]:
    reader = csv.DictReader(source)
    if reader.fieldnames != COLUMNS:
        raise ValueError(f"expected the columns {', '.join(COLUMNS)}")
    return [_parse(row, line) for line, row in enumerate(reader, start=2)]


def read_operations(path: Path) -> list[Operation]:
    with path.open(newline="") as source:
        return _read_operations(source)


def read_input(path: Path) -> tuple[list[Operation], str]:
    """Parse and digest one immutable raw-byte snapshot of the replay input."""
    raw = path.read_bytes()
    with io.StringIO(raw.decode("utf-8"), newline="") as source:
        operations = _read_operations(source)
    return operations, hashlib.sha256(raw).hexdigest()


def input_sha256(path: Path) -> str:
    """Digest the exact bytes of the replay input."""
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fold(operations: Iterable[Operation]) -> Ledger:
    """One record per key: retries change nothing, a delete is final, and the cursor never goes back."""
    records: dict[str, Operation] = {}
    deleted: set[str] = set()
    cursor = 0
    for operation in operations:
        cursor = max(cursor, operation.cursor)
        if operation.operation == "delete":
            deleted.add(operation.key)
            records.pop(operation.key, None)
        elif operation.key not in deleted:
            records.setdefault(operation.key, operation)
    return Ledger(records, cursor)
