"""Keep each release as one version of a node table and an edge table, recorded as a pair."""
import json
import stat
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

import polars as pl
from deltalake import DeltaTable
from deltalake.exceptions import DeltaError

from .events import Operation
from .releases import CUTS, Release, build_release

NODE_SCHEMA = pl.Schema(
    {"id": pl.Int64(), "actor": pl.String(), "talks": pl.Int64(), "previous_reach": pl.Int64(), "reach": pl.Int64(),
     "change": pl.Int64()}
)
EDGE_SCHEMA = pl.Schema(
    {"src": pl.Int64(), "dst": pl.Int64(), "kind": pl.String(), "record_key": pl.String(),
     "event_time": pl.Datetime("us", "UTC")}
)
MANIFEST = "releases.json"
MANIFEST_FORMAT = 1
_PENDING_MANIFEST = f"{MANIFEST}.tmp"

_PUBLISHED_FIELDS = frozenset(
    {"name", "through_row", "watermark", "cursor", "edges_version", "nodes_version", "trends"}
)
_MANIFEST_FIELDS = frozenset({"format", "input_sha256", "releases"})
_DIGEST_CHARS = frozenset("0123456789abcdef")
_STATE_ENTRIES = frozenset({MANIFEST, _PENDING_MANIFEST, "nodes", "edges"})


@dataclass(frozen=True)
class Published:
    name: str
    through_row: int
    watermark: str
    cursor: int
    edges_version: int
    nodes_version: int
    trends: tuple[str, ...]

    @property
    def revision(self) -> str:
        return f"e{self.edges_version}-n{self.nodes_version}"


@dataclass(frozen=True)
class Manifest:
    format_version: int
    input_sha256: str | None
    releases: tuple[Published, ...]


def actor_ids(operations: Sequence[Operation]) -> dict[str, int]:
    """Numbers in order of first appearance, so appending input never renumbers an actor."""
    ids: dict[str, int] = {}
    for operation in operations:
        for name in (operation.actor, operation.target):
            if name:
                ids.setdefault(name, len(ids))
    return ids


def node_frame(release: Release, ids: dict[str, int]) -> pl.DataFrame:
    rows = [(ids[c.actor], c.actor, c.talks, c.previous_reach, c.reach, c.change) for c in release.cards]
    return pl.DataFrame(rows, schema=NODE_SCHEMA, orient="row")


def edge_frame(release: Release, ids: dict[str, int]) -> pl.DataFrame:
    rows = [(ids[r.actor], ids[r.target], r.kind, r.key, r.time) for r in release.interactions if r.target]
    return pl.DataFrame(rows, schema=EDGE_SCHEMA, orient="row")


def _is_digest(value: str) -> bool:
    return len(value) == 64 and all(char in _DIGEST_CHARS for char in value)


def _is_regular_file(path: Path) -> bool:
    try:
        return stat.S_ISREG(path.lstat().st_mode)
    except FileNotFoundError:
        return False


def _int_field(record: dict[object, object], key: str) -> int:
    value = record.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"replay manifest has an invalid {key}")
    return value


def _str_field(record: dict[object, object], key: str, *, nonempty: bool = False) -> str:
    value = record.get(key)
    if not isinstance(value, str) or (nonempty and not value):
        raise ValueError(f"replay manifest has an invalid {key}")
    return value


def _parse_published(raw: object) -> Published:
    if not isinstance(raw, dict) or set(raw) != _PUBLISHED_FIELDS:
        raise ValueError("replay manifest has an invalid release record")
    record: dict[object, object] = raw
    raw_trends = record.get("trends")
    if not isinstance(raw_trends, list):
        raise ValueError("replay manifest has invalid trends")
    trends: list[str] = []
    for tag in raw_trends:
        if not isinstance(tag, str):
            raise ValueError("replay manifest has invalid trends")
        trends.append(tag)
    return Published(
        name=_str_field(record, "name", nonempty=True),
        through_row=_int_field(record, "through_row"),
        watermark=_str_field(record, "watermark"),
        cursor=_int_field(record, "cursor"),
        edges_version=_int_field(record, "edges_version"),
        nodes_version=_int_field(record, "nodes_version"),
        trends=tuple(trends),
    )


def _ensure_unique(entries: Sequence[Published]) -> None:
    if len({entry.name for entry in entries}) != len(entries):
        raise ValueError("replay manifest has duplicate releases")


def _parse_manifest(raw: object) -> Manifest:
    if isinstance(raw, list):
        entries = tuple(_parse_published(item) for item in raw)
        _ensure_unique(entries)
        return Manifest(0, None, entries)
    if not isinstance(raw, dict):
        raise ValueError("replay manifest must be a JSON object")
    record: dict[object, object] = raw
    if set(record) != _MANIFEST_FIELDS:
        raise ValueError("replay manifest has unknown or missing fields")
    raw_format = record.get("format")
    if not isinstance(raw_format, int) or isinstance(raw_format, bool) or raw_format != MANIFEST_FORMAT:
        raise ValueError(f"unsupported replay manifest format: {raw_format!r}")
    raw_digest = record.get("input_sha256")
    input_digest: str | None
    if raw_digest is None:
        input_digest = None
    elif isinstance(raw_digest, str) and _is_digest(raw_digest):
        input_digest = raw_digest
    else:
        raise ValueError("replay manifest has an invalid input digest")
    raw_releases = record.get("releases")
    if not isinstance(raw_releases, list):
        raise ValueError("replay manifest releases must be a list")
    entries = tuple(_parse_published(item) for item in raw_releases)
    _ensure_unique(entries)
    return Manifest(MANIFEST_FORMAT, input_digest, entries)


def read_manifest(state: Path) -> Manifest:
    manifest = state / MANIFEST
    if not manifest.exists():
        return Manifest(MANIFEST_FORMAT, None, ())
    try:
        raw: object = json.loads(manifest.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"cannot read replay manifest: {error}") from error
    return _parse_manifest(raw)


def published(state: Path) -> dict[str, Published]:
    return {entry.name: entry for entry in read_manifest(state).releases}


def _write_manifest(state: Path, manifest: Manifest) -> None:
    pending = state / _PENDING_MANIFEST
    payload = {
        "format": manifest.format_version,
        "input_sha256": manifest.input_sha256,
        "releases": [asdict(entry) for entry in manifest.releases],
    }
    pending.write_text(json.dumps(payload, indent=2) + "\n")
    pending.replace(state / MANIFEST)


def initialize_state(state: Path, input_sha256: str) -> None:
    """Commit an input identity before the first table is written."""
    if not _is_digest(input_sha256):
        raise ValueError("input digest must be a lowercase SHA-256 hex value")
    if (state / MANIFEST).exists():
        raise ValueError(f"{state} already has a replay manifest")
    state.mkdir(parents=True, exist_ok=True)
    _write_manifest(state, Manifest(MANIFEST_FORMAT, input_sha256, ()))


def _write(frame: pl.DataFrame, table: Path) -> int:
    frame.write_delta(table, mode="overwrite")
    return int(DeltaTable(str(table)).version())


def publish(
    state: Path, release: Release, ids: dict[str, int], *, input_sha256: str | None = None
) -> Published:
    """Write both tables, then record the pair; a release exists only once it is in the manifest."""
    manifest = read_manifest(state)
    if input_sha256 is not None and not _is_digest(input_sha256):
        raise ValueError("input digest must be a lowercase SHA-256 hex value")
    identity = manifest.input_sha256
    if input_sha256 is not None:
        if identity is not None and identity != input_sha256:
            raise ValueError("replay input does not match the existing state")
        identity = input_sha256
    if release.cut.name in {entry.name for entry in manifest.releases}:
        raise ValueError(f"release {release.cut.name} is already published")
    entry = Published(
        name=release.cut.name,
        through_row=release.cut.through_row,
        watermark=release.cut.watermark.isoformat(),
        cursor=release.cursor,
        edges_version=_write(edge_frame(release, ids), state / "edges"),
        nodes_version=_write(node_frame(release, ids), state / "nodes"),
        trends=release.trends,
    )
    _write_manifest(state, Manifest(MANIFEST_FORMAT, identity, (*manifest.releases, entry)))
    return entry


def _read_pinned_pair(state: Path, entry: Published) -> tuple[pl.DataFrame, pl.DataFrame]:
    try:
        nodes = pl.read_delta(str(state / "nodes"), version=entry.nodes_version)
        edges = pl.read_delta(str(state / "edges"), version=entry.edges_version)
    except (DeltaError, OSError, pl.exceptions.PolarsError, ValueError) as error:
        raise ValueError(f"release {entry.name}: cannot read pinned Delta pair: {error}") from error
    return nodes, edges


def _validate_state_entries(state: Path) -> None:
    for path in state.iterdir():
        if path.name not in _STATE_ENTRIES:
            raise ValueError(f"unknown entry {path.name!r} in replay state {state}")
        if path.name in (MANIFEST, _PENDING_MANIFEST):
            if not _is_regular_file(path):
                raise ValueError(f"{path} is not a regular file")
        elif not path.is_dir():
            raise ValueError(f"{path} is not a Delta table directory")


def validate_resume_state(
    state: Path, operations: Sequence[Operation], input_sha256: str
) -> tuple[Published, ...]:
    """Validate an interrupted replay without changing it, returning committed releases."""
    if not state.is_dir():
        raise ValueError(f"{state} is not a replay state directory")
    if not _is_digest(input_sha256):
        raise ValueError("input digest must be a lowercase SHA-256 hex value")
    _validate_state_entries(state)
    if not _is_regular_file(state / MANIFEST):
        raise ValueError(f"{state} has no replay manifest")
    manifest = read_manifest(state)
    if manifest.format_version != MANIFEST_FORMAT:
        raise ValueError(f"{state} has an unsupported replay manifest format")
    if manifest.input_sha256 is None:
        raise ValueError(f"{state} has no replay input identity")
    if manifest.input_sha256 != input_sha256:
        raise ValueError("input does not match the replay state")
    if len(manifest.releases) > len(CUTS):
        raise ValueError("replay manifest has more releases than the fixed cuts")
    ids = actor_ids(operations)
    for entry, cut in zip(manifest.releases, CUTS, strict=False):
        if entry.name != cut.name:
            raise ValueError("replay manifest releases are not a prefix of the fixed cuts")
        release = build_release(operations, cut)
        if (
            entry.through_row != cut.through_row
            or entry.watermark != cut.watermark.isoformat()
            or entry.cursor != release.cursor
            or entry.trends != release.trends
        ):
            raise ValueError(
                f"release {entry.name}: recorded cut, cursor or trends do not match the input"
            )
        nodes, edges = _read_pinned_pair(state, entry)
        if not nodes.equals(node_frame(release, ids)) or not edges.equals(edge_frame(release, ids)):
            raise ValueError(f"release {entry.name}: pinned Delta pair does not match the input")
    return manifest.releases


def load(state: Path, name: str) -> tuple[Published, pl.DataFrame, pl.DataFrame]:
    """The recorded versions of a release, never the latest table heads."""
    releases = published(state)
    if name not in releases:
        raise ValueError(f"no release {name} in {state}")
    entry = releases[name]
    nodes = pl.read_delta(str(state / "nodes"), version=entry.nodes_version)
    edges = pl.read_delta(str(state / "edges"), version=entry.edges_version)
    return entry, nodes, edges
