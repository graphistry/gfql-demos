"""Cut the stream at an input row and a watermark, and compute the cards of that cut."""
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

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


def _window(records: Sequence[Operation], start: datetime) -> list[Operation]:
    return [record for record in records if start <= record.time < start + WINDOW]


def _reach(records: Sequence[Operation], actor: str) -> int:
    return len({record.actor for record in records if record.target == actor and record.actor != actor})


def _authors(records: Sequence[Operation], tag: str) -> int:
    return len({record.actor for record in records if record.tag == tag})


def build_release(operations: Sequence[Operation], cut: Cut) -> Release:
    ledger = fold(operations[: cut.through_row])
    records = sorted(ledger.records.values(), key=lambda record: (record.time, record.key))
    current = _window(records, cut.watermark - WINDOW)
    previous = _window(records, cut.watermark - 2 * WINDOW)
    actors = sorted({name for record in previous + current for name in (record.actor, record.target) if name})
    cards = tuple(
        Card(
            actor,
            talks=sum(record.actor == actor and record.kind != "repost" for record in current),
            previous_reach=_reach(previous, actor),
            reach=_reach(current, actor),
            outgoing=tuple(sorted(record.target for record in current if record.actor == actor and record.target)),
        )
        for actor in actors
    )
    tags = {record.tag for record in current if record.tag}
    qualifying = [tag for tag in tags if _authors(current, tag) >= MIN_TREND_AUTHORS]
    trends = sorted(qualifying, key=lambda tag: (_authors(previous, tag) - _authors(current, tag), tag))
    interactions = tuple(record for record in current if record.target)
    return Release(cut, ledger.cursor, cards, tuple(trends), interactions)
