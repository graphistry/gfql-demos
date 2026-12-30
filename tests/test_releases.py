"""Tiny independent checks for grouped release computation."""
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

from streaming_graph.events import Operation, fold
from streaming_graph.releases import MIN_TREND_AUTHORS, WINDOW, Card, Cut, Release, build_release

WATERMARK = datetime(2026, 12, 28, 12, 10, tzinfo=UTC)
CURRENT_START = WATERMARK - WINDOW
PREVIOUS_START = WATERMARK - 2 * WINDOW
MICROSECOND = timedelta(microseconds=1)


def _op(
    cursor: int,
    key: str,
    event_time: datetime,
    actor: str,
    kind: str = "reply",
    target: str | None = None,
    tag: str | None = None,
    action: str = "create",
) -> Operation:
    return Operation(cursor, action, key, event_time, actor, kind, target, tag)


def _count_reach(records: Sequence[Operation], actor: str) -> int:
    return len({record.actor for record in records if record.target == actor and record.actor != actor})


def _count_authors(records: Sequence[Operation], tag: str) -> int:
    return len({record.actor for record in records if record.tag == tag})


def _loop_release(operations: Sequence[Operation], cut: Cut) -> Release:
    ledger = fold(operations[: cut.through_row])
    records = sorted(ledger.records.values(), key=lambda record: (record.time, record.key))
    current_start = cut.watermark - WINDOW
    previous_start = cut.watermark - 2 * WINDOW
    current = [record for record in records if current_start <= record.time < cut.watermark]
    previous = [record for record in records if previous_start <= record.time < current_start]
    actors = sorted({name for record in previous + current for name in (record.actor, record.target) if name})
    cards = tuple(
        Card(
            actor,
            talks=sum(record.actor == actor and record.kind != "repost" for record in current),
            previous_reach=_count_reach(previous, actor),
            reach=_count_reach(current, actor),
            outgoing=tuple(sorted(record.target for record in current if record.actor == actor and record.target)),
        )
        for actor in actors
    )
    tags = {record.tag for record in current if record.tag}
    qualifying = [tag for tag in tags if _count_authors(current, tag) >= MIN_TREND_AUTHORS]
    trends = tuple(
        sorted(
            qualifying,
            key=lambda tag: (_count_authors(previous, tag) - _count_authors(current, tag), tag),
        )
    )
    interactions = tuple(record for record in current if record.target)
    return Release(cut, ledger.cursor, cards, trends, interactions)


def _assert_matches(operations: Sequence[Operation], cut: Cut) -> Release:
    grouped = build_release(operations, cut)
    reference = _loop_release(operations, cut)
    assert grouped == reference, (cut, grouped, reference)
    return grouped


def _boundary_operations() -> list[Operation]:
    return [
        _op(1, "before_previous", PREVIOUS_START - MICROSECOND, "X", target="A", tag="old"),
        _op(2, "previous_start", PREVIOUS_START, "B", target="A", tag="boundary"),
        _op(3, "previous_mid", PREVIOUS_START + timedelta(minutes=1), "C", target="A", tag="boundary"),
        _op(4, "current_before", CURRENT_START - MICROSECOND, "D", target="A", tag="boundary"),
        _op(5, "current_start", CURRENT_START, "A", target="B", tag="boundary"),
        _op(6, "current_start_dup", CURRENT_START, "B", target="A", tag="boundary"),
        _op(7, "current_mid", CURRENT_START + timedelta(minutes=2), "A", target="B", tag="boundary"),
        _op(8, "watermark_before", WATERMARK - MICROSECOND, "D", target="A", tag="current_only"),
        _op(9, "watermark", WATERMARK, "E", target="A", tag="after"),
        _op(10, "past_cut", CURRENT_START + timedelta(minutes=3), "F", target="A", tag="boundary"),
    ]


def test_window_boundaries_and_ties_match_independent_loop() -> None:
    operations = _boundary_operations()
    cut = Cut("boundaries", 9, WATERMARK)
    release = _assert_matches(operations, cut)
    assert [card.actor for card in release.cards] == ["A", "B", "C", "D"]
    cards = {card.actor: card for card in release.cards}
    assert (cards["A"].talks, cards["A"].previous_reach, cards["A"].reach, cards["A"].outgoing) == (
        2,
        3,
        2,
        ("B", "B"),
    )
    assert (cards["B"].talks, cards["B"].previous_reach, cards["B"].reach, cards["B"].outgoing) == (
        1,
        0,
        1,
        ("A",),
    )
    assert (cards["D"].talks, cards["D"].previous_reach, cards["D"].reach, cards["D"].outgoing) == (
        1,
        0,
        0,
        ("A",),
    )
    assert release.trends == ("boundary",)
    assert [record.key for record in release.interactions] == [
        "current_start",
        "current_start_dup",
        "current_mid",
        "watermark_before",
    ]
    assert release.cursor == 9


def test_duplicate_keys_deletion_and_parallel_targets_match_loop() -> None:
    event_time = CURRENT_START + timedelta(minutes=1)
    operations = [
        _op(1, "keep_first", event_time, "A", target="B"),
        _op(2, "keep_first", event_time + timedelta(seconds=1), "C", target="D"),
        _op(3, "deleted", event_time, "B", target="A"),
        _op(4, "deleted", event_time + timedelta(seconds=1), "B", target="A", action="delete"),
        _op(5, "deleted", event_time + timedelta(seconds=2), "B", target="A"),
        _op(6, "parallel_1", event_time, "A", target="D"),
        _op(7, "parallel_2", event_time, "A", target="D"),
        _op(8, "repost", event_time, "D", kind="repost", target="A"),
        _op(9, "post", event_time, "A", kind="post"),
    ]
    before_delete = _assert_matches(operations, Cut("before_delete", 3, WATERMARK))
    assert [record.key for record in before_delete.interactions] == ["deleted", "keep_first"]
    release = _assert_matches(operations, Cut("duplicates", len(operations), WATERMARK))
    cards = {card.actor: card for card in release.cards}
    assert sorted(cards) == ["A", "B", "D"]
    assert (cards["A"].talks, cards["A"].reach, cards["A"].outgoing) == (4, 1, ("B", "D", "D"))
    assert (cards["B"].talks, cards["B"].reach, cards["B"].outgoing) == (0, 1, ())
    assert (cards["D"].talks, cards["D"].reach, cards["D"].outgoing) == (0, 1, ("A",))
    assert [record.key for record in release.interactions] == ["keep_first", "parallel_1", "parallel_2", "repost"]
    assert len(release.interactions) == 4


def test_trend_ties_and_minimum_authors_match_loop() -> None:
    previous_time = PREVIOUS_START + timedelta(minutes=1)
    current_time = CURRENT_START + timedelta(minutes=1)
    operations = [
        _op(1, "previous_z", previous_time, "A", target="B", tag="z"),
        _op(2, "previous_a", previous_time, "B", target="A", tag="a"),
        _op(3, "current_z_1", current_time, "A", target="B", tag="z"),
        _op(4, "current_z_2", current_time, "B", target="A", tag="z"),
        _op(5, "current_a_1", current_time, "A", target="B", tag="a"),
        _op(6, "current_a_2", current_time, "B", target="A", tag="a"),
        _op(7, "single_author", current_time, "C", target="D", tag="single"),
    ]
    release = _assert_matches(operations, Cut("trends", len(operations), WATERMARK))
    assert release.trends == ("a", "z")
    assert len(release.trends) == 2


def test_empty_input_matches_loop() -> None:
    cut = Cut("empty", 0, WATERMARK)
    release = _assert_matches([], cut)
    assert release == Release(cut, 0, (), (), ())


def test_source_order_uses_cut_prefix_and_normalizes_output_order() -> None:
    operations = [
        _op(1, "later_source", CURRENT_START + timedelta(minutes=3), "A", target="B"),
        _op(2, "earlier_source", CURRENT_START + timedelta(minutes=1), "B", target="A"),
        _op(3, "excluded", CURRENT_START, "C", target="A"),
    ]
    cut = Cut("source_order", 2, WATERMARK)
    release = _assert_matches(operations, cut)
    assert [card.actor for card in release.cards] == ["A", "B"]
    assert [record.key for record in release.interactions] == ["earlier_source", "later_source"]
    assert release.cursor == 2

    full_operations = [*operations, _op(4, "third", CURRENT_START + timedelta(minutes=2), "C", target="A")]
    reordered = [full_operations[2], full_operations[0], full_operations[3], full_operations[1]]
    assert build_release(full_operations, Cut("normalized", 4, WATERMARK)) == build_release(
        reordered,
        Cut("normalized", 4, WATERMARK),
    )
