"""The hand-worked fixture, checked through the cards, the Delta round trip and GFQL."""
import csv
import socket
from collections import Counter
from pathlib import Path

import pytest

from streaming_graph.__main__ import EVENTS, main
from streaming_graph.events import fold, read_operations
from streaming_graph.query import INCOMING, OUTGOING, graph, neighbors
from streaming_graph.releases import CUTS, build_release
from streaming_graph.store import actor_ids, load, publish, published

EXPECTED = list(csv.DictReader((Path(__file__).parent / "expected.csv").open(newline="")))
OPERATIONS = read_operations(EVENTS)


def expected(name: str) -> dict[str, dict[str, str]]:
    return {row["actor"]: row for row in EXPECTED if row["release"] == name}


@pytest.fixture(scope="module")
def state(tmp_path_factory: pytest.TempPathFactory) -> Path:
    directory = tmp_path_factory.mktemp("state")
    for cut in CUTS:
        publish(directory, build_release(OPERATIONS, cut), actor_ids(OPERATIONS))
    return directory


def test_the_fixture_has_every_release_and_actor() -> None:
    assert [(row["release"], row["actor"]) for row in EXPECTED] == [(c.name, a) for c in CUTS for a in "ABCD"]


@pytest.mark.parametrize("cut", CUTS, ids=lambda cut: cut.name)
def test_cards_match_the_hand_worked_values(cut: object) -> None:
    release = build_release(OPERATIONS, cut)  # type: ignore[arg-type]
    wanted = expected(release.cut.name)
    assert [card.actor for card in release.cards] == sorted(wanted)
    for card in release.cards:
        row = wanted[card.actor]
        assert (
            str(release.cut.through_row),
            release.cut.watermark.isoformat().replace("+00:00", "Z"),
            str(card.talks),
            str(card.previous_reach),
            str(card.reach),
            str(card.change),
            "|".join(card.outgoing),
            "|".join(release.trends),
        ) == tuple(
            row[column]
            for column in (
                "through_input_row", "watermark_utc", "talks", "previous_reach", "reach", "change",
                "outgoing_sorted", "qualifying_trends",
            )
        ), card.actor


@pytest.mark.parametrize("name", [cut.name for cut in CUTS])
def test_queries_on_the_stored_versions_agree_with_the_cards(state: Path, name: str) -> None:
    _, nodes, edges = load(state, name)
    release_graph = graph(nodes, edges)
    wanted = expected(name)
    assert nodes.height == len(wanted)
    total = 0
    for actor, seed in zip(nodes["actor"], nodes["id"], strict=True):
        outgoing = neighbors(release_graph, OUTGOING, seed)
        total += len(outgoing)
        assert "|".join(other for other, _ in outgoing) == wanted[actor]["outgoing_sorted"], actor
        incoming = neighbors(release_graph, INCOMING, seed)
        assert len({other for other, _ in incoming if other != actor}) == int(wanted[actor]["reach"]), actor
    assert total == edges.height > 0


def test_parallel_replies_stay_two_edges(state: Path) -> None:
    _, nodes, edges = load(state, "r1")
    seed = dict(zip(nodes["actor"], nodes["id"], strict=True))["D"]
    assert (nodes.height, edges.height) == (4, 5)
    assert neighbors(graph(nodes, edges), OUTGOING, seed) == [("B", "reply"), ("B", "reply")]


def test_every_release_keeps_its_own_versions(state: Path) -> None:
    releases = published(state)
    assert [releases[name].revision for name in ("r1", "r2", "r3")] == ["e0-n0", "e1-n1", "e2-n2"]
    assert [load(state, name)[2].height for name in ("r1", "r2", "r3")] == [5, 4, 4]
    assert Counter(load(state, "r1")[2]["kind"]) == {"reply": 4, "repost": 1}


def test_retries_and_stale_replays_change_nothing() -> None:
    before_delete, after_replay = fold(OPERATIONS[:10]), fold(OPERATIONS)
    assert sorted(before_delete.records) == ["01", "02", "03", "04", "05", "06", "07", "08", "09"]
    assert sorted(after_replay.records) == ["01", "02", "03", "04", "06", "07", "08", "09"]
    # The last input row repeats cursor 5.
    assert (OPERATIONS[-1].cursor, after_replay.cursor) == (5, 10)


def test_a_used_state_directory_is_left_alone(state: Path, capsys: pytest.CaptureFixture[str]) -> None:
    manifest = (state / "releases.json").read_text()
    assert main(["replay", "--state", str(state)]) == 1
    assert "is not an empty directory" in capsys.readouterr().err
    assert (state / "releases.json").read_text() == manifest


def contents(root: Path) -> dict[str, bytes | None]:
    return {str(p.relative_to(root)): p.read_bytes() if p.is_file() else None for p in sorted(root.rglob("*"))}


@pytest.mark.parametrize(
    "leftover", ["notes.txt", "edges/part.parquet", "nodes/_delta_log/0.json", "releases.json.tmp"]
)
def test_replay_refuses_a_directory_holding_anything(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], leftover: str
) -> None:
    state = tmp_path / "s"
    (state / leftover).parent.mkdir(parents=True)
    (state / leftover).write_bytes(b"keep")
    before = contents(state)
    assert main(["replay", "--state", str(state)]) == 1
    output = capsys.readouterr()
    assert output.out == "" and "is not an empty directory" in output.err
    assert contents(state) == before


def test_replay_leaves_tables_without_a_manifest_alone(state: Path, tmp_path: Path) -> None:
    orphan = tmp_path / "s"
    _, nodes, edges = load(state, "r1")
    nodes.write_delta(orphan / "nodes")
    edges.write_delta(orphan / "edges")
    before = contents(orphan)
    assert main(["replay", "--state", str(orphan)]) == 1
    assert contents(orphan) == before


def test_replay_refuses_a_file_and_accepts_an_empty_directory(tmp_path: Path) -> None:
    (tmp_path / "file").write_text("keep")
    assert main(["replay", "--state", str(tmp_path / "file")]) == 1
    assert (tmp_path / "file").read_text() == "keep"
    (tmp_path / "empty").mkdir()
    assert main(["replay", "--state", str(tmp_path / "empty")]) == 0


def test_replay_and_show_run_without_a_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def refuse(*args: object, **kwargs: object) -> None:
        raise AssertionError("the demo opened a network connection")

    monkeypatch.setattr(socket.socket, "connect", refuse)
    monkeypatch.setattr(socket, "create_connection", refuse)
    monkeypatch.setattr(socket, "getaddrinfo", refuse)
    assert main(["replay", "--state", str(tmp_path / "s")]) == 0
    first = capsys.readouterr().out
    assert "release r3  revision e2-n2" in first and "B replied to or reposted by" in first
    assert main(["show", "--state", str(tmp_path / "s"), "--release", "r1", "--actor", "D"]) == 0
    assert "D replied to or reposted: B (reply), B (reply)" in capsys.readouterr().out
    assert main(["show", "--state", str(tmp_path / "s"), "--release", "r9"]) == 1
