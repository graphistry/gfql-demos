"""Command line: replay the stream into releases, or query a published release again."""
import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

import polars as pl

from .events import input_sha256, read_operations
from .query import INCOMING, OUTGOING, graph, neighbors
from .releases import CUTS, build_release
from .store import actor_ids, initialize_state, load, publish, validate_resume_state

EVENTS = Path(__file__).resolve().parent / "data" / "events.csv"


def _show(state: Path, name: str, actor: str | None) -> None:
    entry, nodes, edges = load(state, name)
    if actor is None:
        # Widest observed reach, ties broken by the stable id.
        actor = nodes.sort(["reach", "id"], descending=[True, False])["actor"][0]
    match = nodes.filter(pl.col("actor") == actor)
    if match.is_empty():
        raise ValueError(f"no actor {actor} in release {name}")
    seed = match["id"][0]
    release_graph = graph(nodes, edges)
    print(f"\n[replay, synthetic] release {name}  revision {entry.revision}  watermark {entry.watermark}")
    print(f"trending: {', '.join(entry.trends) or 'nothing'}")
    with pl.Config(tbl_hide_dataframe_shape=True, tbl_hide_column_data_types=True):
        print(nodes.sort("actor").drop("id"))
    for label, cypher in (("replied to or reposted by", INCOMING), ("replied to or reposted", OUTGOING)):
        found = neighbors(release_graph, cypher, seed)
        print(f"{actor} {label}: {', '.join(f'{other} ({kind})' for other, kind in found) or 'nobody'}")


def replay(events: Path, state: Path, *, resume: bool = False) -> None:
    if resume:
        operations = read_operations(events)
        digest = input_sha256(events)
        committed = validate_resume_state(state, operations, digest)
        missing = CUTS[len(committed) :]
        if not missing:
            return
        ids = actor_ids(operations)
        for cut in missing:
            publish(state, build_release(operations, cut), ids)
            _show(state, cut.name, None)
        return
    # Anything already there, such as tables left without a manifest, would be overwritten.
    if state.exists() and (not state.is_dir() or any(state.iterdir())):
        raise ValueError(f"{state} is not an empty directory; choose an empty one")
    operations = read_operations(events)
    digest = input_sha256(events)
    initialize_state(state, digest)
    ids = actor_ids(operations)
    for cut in CUTS:
        publish(state, build_release(operations, cut), ids)
        _show(state, cut.name, None)


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="streaming_graph", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("replay", help="publish r1, r2 and r3 and show each one")
    run.add_argument("--state", type=Path, required=True, help="state directory for the Delta tables")
    run.add_argument("--events", type=Path, default=EVENTS)
    run.add_argument(
        "--resume",
        action="store_true",
        help="validate an existing interrupted state and publish only missing releases",
    )
    show = commands.add_parser("show", help="query one published release at its recorded versions")
    show.add_argument("--state", type=Path, required=True)
    show.add_argument("--release", required=True)
    show.add_argument("--actor")
    options = parser.parse_args(arguments)
    try:
        if options.command == "replay":
            replay(options.events, options.state, resume=options.resume)
        else:
            _show(options.state, options.release, options.actor)
    except (ValueError, OSError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
