"""Interruption, stale-input and idempotence checks for opt-in replay resume."""
import json
from collections.abc import Callable
from pathlib import Path

import pytest

from streaming_graph.__main__ import EVENTS, main
from streaming_graph.events import input_sha256, read_operations
from streaming_graph.releases import CUTS, build_release
from streaming_graph.store import (
    MANIFEST,
    actor_ids,
    edge_frame,
    initialize_state,
    load,
    node_frame,
    publish,
    published,
)

OPERATIONS = read_operations(EVENTS)
DIGEST = input_sha256(EVENTS)
IDS = actor_ids(OPERATIONS)


def _snapshot(root: Path) -> dict[str, bytes | None]:
    return {
        str(path.relative_to(root)): path.read_bytes() if path.is_file() else None
        for path in sorted(root.rglob("*"))
    }


def _manifest_json(state: Path) -> dict[str, object]:
    raw: object = json.loads((state / MANIFEST).read_text())
    if not isinstance(raw, dict):
        raise AssertionError("manifest must be a JSON object")
    return {str(key): value for key, value in raw.items()}


def _releases(raw: dict[str, object]) -> list[dict[str, object]]:
    value = raw.get("releases")
    if not isinstance(value, list):
        raise AssertionError("releases must be a list")
    releases: list[dict[str, object]] = []
    for item in value:
        if not isinstance(item, dict):
            raise AssertionError("release entry must be a JSON object")
        releases.append({str(key): entry for key, entry in item.items()})
    return releases


def _write_manifest(state: Path, raw: dict[str, object]) -> None:
    (state / MANIFEST).write_text(json.dumps(raw, indent=2) + "\n")


def _assert_resume_rejected(state: Path, capsys: pytest.CaptureFixture[str]) -> None:
    capsys.readouterr()
    before = _snapshot(state)
    assert main(["replay", "--resume", "--state", str(state)]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err.startswith("error:")
    assert _snapshot(state) == before


def _complete_state(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> Path:
    state = tmp_path / "state"
    assert main(["replay", "--state", str(state)]) == 0
    capsys.readouterr()
    return state


def test_resume_on_a_complete_state_is_a_no_op(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = _complete_state(tmp_path, capsys)
    before = _snapshot(state)
    assert main(["replay", "--resume", "--state", str(state)]) == 0
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == ""
    assert _snapshot(state) == before


def test_resume_completes_an_initialized_state(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "state"
    initialize_state(state, DIGEST)
    assert main(["replay", "--resume", "--state", str(state)]) == 0
    output = capsys.readouterr().out
    assert "release r1" in output and "release r3" in output
    assert list(published(state)) == ["r1", "r2", "r3"]


def test_resume_ignores_orphan_heads_and_keeps_the_committed_pair(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "state"
    initialize_state(state, DIGEST)
    publish(state, build_release(OPERATIONS, CUTS[0]), IDS)
    before_entry, before_nodes, before_edges = load(state, "r1")
    orphan = build_release(OPERATIONS, CUTS[1])
    edge_frame(orphan, IDS).write_delta(state / "edges", mode="overwrite")
    assert main(["replay", "--resume", "--state", str(state)]) == 0
    output = capsys.readouterr().out
    assert "release r1" not in output
    assert "release r2" in output and "release r3" in output
    after_entry, after_nodes, after_edges = load(state, "r1")
    assert after_entry == before_entry
    assert after_nodes.equals(before_nodes)
    assert after_edges.equals(before_edges)
    assert list(published(state)) == ["r1", "r2", "r3"]
    for cut in CUTS:
        entry, nodes, edges = load(state, cut.name)
        release = build_release(OPERATIONS, cut)
        assert entry.cursor == release.cursor and entry.trends == release.trends
        assert nodes.equals(node_frame(release, IDS))
        assert edges.equals(edge_frame(release, IDS))


def test_resume_rejects_changed_input_without_mutation(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = tmp_path / "state"
    initialize_state(state, DIGEST)
    publish(state, build_release(OPERATIONS, CUTS[0]), IDS)
    lines = EVENTS.read_text().splitlines()
    lines[-1] = lines[-1].replace("2026-12-28T12:06:00Z", "2026-12-28T12:06:01Z")
    changed = tmp_path / "events.csv"
    changed.write_text("\n".join(lines) + "\n")
    before = _snapshot(state)
    assert main(["replay", "--resume", "--state", str(state), "--events", str(changed)]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "input does not match" in captured.err
    assert _snapshot(state) == before


def test_resume_rejects_manifest_mismatches_without_mutation(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = _complete_state(tmp_path, capsys)
    original = (state / MANIFEST).read_text()

    def bad_prefix(raw: dict[str, object]) -> None:
        raw["releases"] = _releases(raw)[1:]

    def bad_cut(raw: dict[str, object]) -> None:
        releases = _releases(raw)
        releases[0]["through_row"] = 9
        raw["releases"] = releases

    def bad_cursor(raw: dict[str, object]) -> None:
        releases = _releases(raw)
        releases[0]["cursor"] = 999
        raw["releases"] = releases

    def bad_trends(raw: dict[str, object]) -> None:
        releases = _releases(raw)
        releases[0]["trends"] = []
        raw["releases"] = releases

    def bad_pair(raw: dict[str, object]) -> None:
        releases = _releases(raw)
        releases[0]["nodes_version"] = releases[1]["nodes_version"]
        raw["releases"] = releases

    def missing_version(raw: dict[str, object]) -> None:
        releases = _releases(raw)
        releases[0]["edges_version"] = 999
        raw["releases"] = releases

    def bad_digest(raw: dict[str, object]) -> None:
        raw["input_sha256"] = "0" * 64

    def bad_format(raw: dict[str, object]) -> None:
        raw["format"] = 2

    def extra_field(raw: dict[str, object]) -> None:
        raw["unexpected"] = True

    mutations: list[Callable[[dict[str, object]], None]] = [
        bad_prefix,
        bad_cut,
        bad_cursor,
        bad_trends,
        bad_pair,
        missing_version,
        bad_digest,
        bad_format,
        extra_field,
    ]
    for mutate in mutations:
        (state / MANIFEST).write_text(original)
        raw = _manifest_json(state)
        mutate(raw)
        _write_manifest(state, raw)
        _assert_resume_rejected(state, capsys)
    (state / MANIFEST).write_text(original)


def test_resume_rejects_unknown_files_and_malformed_manifest(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state = _complete_state(tmp_path, capsys)
    (state / "notes.txt").write_text("keep")
    _assert_resume_rejected(state, capsys)
    (state / "notes.txt").unlink()
    (state / MANIFEST).write_text("{not json")
    _assert_resume_rejected(state, capsys)
    (state / MANIFEST).unlink()
    _assert_resume_rejected(state, capsys)
