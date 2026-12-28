"""Keep each release as one version of a node table and an edge table, recorded as a pair."""
import json
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

import polars as pl
from deltalake import DeltaTable

from .events import Operation
from .releases import Release

NODE_SCHEMA = pl.Schema(
    {"id": pl.Int64(), "actor": pl.String(), "talks": pl.Int64(), "previous_reach": pl.Int64(), "reach": pl.Int64(),
     "change": pl.Int64()}
)
EDGE_SCHEMA = pl.Schema(
    {"src": pl.Int64(), "dst": pl.Int64(), "kind": pl.String(), "record_key": pl.String(),
     "event_time": pl.Datetime("us", "UTC")}
)
MANIFEST = "releases.json"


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


def published(state: Path) -> dict[str, Published]:
    manifest = state / MANIFEST
    if not manifest.exists():
        return {}
    entries = json.loads(manifest.read_text())
    return {e["name"]: Published(**{**e, "trends": tuple(e["trends"])}) for e in entries}


def _write(frame: pl.DataFrame, table: Path) -> int:
    frame.write_delta(table, mode="overwrite")
    return int(DeltaTable(str(table)).version())


def publish(state: Path, release: Release, ids: dict[str, int]) -> Published:
    """Write both tables, then record the pair; a release exists only once it is in the manifest."""
    releases = published(state)
    if release.cut.name in releases:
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
    pending = state / f"{MANIFEST}.tmp"
    pending.write_text(json.dumps([asdict(e) for e in (*releases.values(), entry)], indent=2) + "\n")
    pending.replace(state / MANIFEST)
    return entry


def load(state: Path, name: str) -> tuple[Published, pl.DataFrame, pl.DataFrame]:
    """The recorded versions of a release, never the latest table heads."""
    releases = published(state)
    if name not in releases:
        raise ValueError(f"no release {name} in {state}")
    entry = releases[name]
    nodes = pl.read_delta(str(state / "nodes"), version=entry.nodes_version)
    edges = pl.read_delta(str(state / "edges"), version=entry.edges_version)
    return entry, nodes, edges
