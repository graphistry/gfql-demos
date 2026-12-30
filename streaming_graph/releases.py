"""Cut the stream at an input row and a watermark, and compute the cards of that cut."""
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import polars as pl

from .events import Operation, fold

WINDOW = timedelta(minutes=5)
MIN_TREND_AUTHORS = 2


@dataclass(frozen=True)
class Cut:
    name: str
    through_row: int
    watermark: datetime


CUTS = (
    Cut("r1", 10, datetime(2026, 12, 28, 12, 10, tzinfo=UTC)),
    Cut("r2", 12, datetime(2026, 12, 28, 12, 10, tzinfo=UTC)),
    Cut("r3", 12, datetime(2026, 12, 28, 12, 10, 30, tzinfo=UTC)),
)


@dataclass(frozen=True)
class Card:
    actor: str
    talks: int
    previous_reach: int
    reach: int
    outgoing: tuple[str, ...]

    @property
    def change(self) -> int:
        return self.reach - self.previous_reach


@dataclass(frozen=True)
class Release:
    cut: Cut
    cursor: int
    cards: tuple[Card, ...]
    trends: tuple[str, ...]
    interactions: tuple[Operation, ...]  # replies and reposts in the current window


_FRAME_SCHEMA = pl.Schema(
    {
        "cursor": pl.Int64(),
        "operation": pl.String(),
        "key": pl.String(),
        "event_time": pl.Datetime("us", "UTC"),
        "actor": pl.String(),
        "kind": pl.String(),
        "target": pl.String(),
        "tag": pl.String(),
    }
)


def _operations_frame(operations: Iterable[Operation]) -> pl.DataFrame:
    rows = [
        (
            operation.cursor,
            operation.operation,
            operation.key,
            operation.time,
            operation.actor,
            operation.kind,
            operation.target,
            operation.tag,
        )
        for operation in operations
    ]
    return pl.DataFrame(rows, schema=_FRAME_SCHEMA, orient="row")


def _reach_by_target(frame: pl.DataFrame, column: str) -> pl.DataFrame:
    return (
        frame.filter(pl.col("target").is_not_null() & (pl.col("actor") != pl.col("target")))
        .select("actor", "target")
        .unique()
        .group_by("target")
        .agg(pl.len().alias(column))
        .rename({"target": "actor"})
    )


def _author_counts(frame: pl.DataFrame, column: str) -> pl.DataFrame:
    return (
        frame.filter(pl.col("tag").is_not_null() & (pl.col("tag") != ""))
        .select("tag", "actor")
        .unique()
        .group_by("tag")
        .agg(pl.len().alias(column))
    )


def build_release(operations: Sequence[Operation], cut: Cut) -> Release:
    ledger = fold(operations[: cut.through_row])
    frame = _operations_frame(ledger.records.values())
    current_start = cut.watermark - WINDOW
    previous_start = cut.watermark - 2 * WINDOW
    previous = frame.filter((pl.col("event_time") >= previous_start) & (pl.col("event_time") < current_start))
    current = frame.filter((pl.col("event_time") >= current_start) & (pl.col("event_time") < cut.watermark))
    two_windows = pl.concat([previous, current])
    actors = (
        pl.concat(
            [
                two_windows.select(pl.col("actor").alias("name")),
                two_windows.select(pl.col("target").alias("name")),
            ]
        )
        .drop_nulls()
        .filter(pl.col("name") != "")
        .unique()
        .sort("name")
        .rename({"name": "actor"})
    )
    talks = (
        current.filter(pl.col("kind") != "repost")
        .group_by("actor")
        .agg(pl.len().alias("talks"))
    )
    current_reach = _reach_by_target(current, "reach")
    previous_reach = _reach_by_target(previous, "previous_reach")
    outgoing = (
        current.filter(pl.col("target").is_not_null() & (pl.col("target") != ""))
        .group_by("actor")
        .agg(pl.col("target").sort().alias("outgoing"))
    )
    current_authors = _author_counts(current, "current_authors")
    previous_authors = _author_counts(previous, "previous_authors")
    trending = (
        current_authors.filter(pl.col("current_authors") >= MIN_TREND_AUTHORS)
        .join(previous_authors, on="tag", how="left")
        .with_columns(
            pl.col("current_authors").cast(pl.Int64),
            pl.col("previous_authors").cast(pl.Int64).fill_null(0),
        )
        .with_columns((pl.col("previous_authors") - pl.col("current_authors")).alias("delta"))
        .sort(["delta", "tag"])
    )
    trends = tuple(str(tag) for tag in trending.get_column("tag").to_list())
    cards_frame = (
        actors.join(talks, on="actor", how="left")
        .join(current_reach, on="actor", how="left")
        .join(previous_reach, on="actor", how="left")
        .join(outgoing, on="actor", how="left")
        .sort("actor")
    )
    cards = tuple(
        Card(
            actor=str(actor),
            talks=int(talks_count or 0),
            previous_reach=int(previous_reach_count or 0),
            reach=int(reach_count or 0),
            outgoing=tuple(str(target) for target in (outgoing_targets or ())),
        )
        for actor, talks_count, previous_reach_count, reach_count, outgoing_targets in cards_frame.select(
            "actor", "talks", "previous_reach", "reach", "outgoing"
        ).iter_rows()
    )
    interactions = tuple(
        Operation(
            cursor=int(record_cursor),
            operation=str(record_operation),
            key=str(record_key),
            time=event_time,
            actor=str(actor),
            kind=str(kind),
            target=str(target),
            tag=None if tag is None else str(tag),
        )
        for record_cursor, record_operation, record_key, event_time, actor, kind, target, tag in (
            current.filter(pl.col("target").is_not_null() & (pl.col("target") != ""))
            .sort(["event_time", "key"])
            .select("cursor", "operation", "key", "event_time", "actor", "kind", "target", "tag")
            .iter_rows()
        )
    )
    return Release(cut, ledger.cursor, cards, tuple(trends), interactions)
