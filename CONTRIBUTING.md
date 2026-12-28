# Contributing

## Set up

Use Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync --locked
```

## Check before opening a pull request

```bash
uv run ruff check .
uv run mypy streaming_graph
uv run pytest -q
```

CI also builds the wheel, installs it over the locked dependencies, runs `pip check`, and replays from outside the
checkout.

## Guidelines

- Keep each change small and give it a test that fails without it.
- Use synthetic data only. Do not add real accounts, posts, tokens or other secrets.
- Expected values in `tests/expected.csv` are worked by hand. If a rule changes, explain each changed row.
- To change dependencies, edit `pyproject.toml`, run `uv lock`, and commit both files. Releases younger than six days
  are skipped, with one exception: `exclude-newer-package = { graphistry = false }` exempts `graphistry`, so that the
  pinned 0.63.0 (published 2026-12-28) can be locked. The exemption covers any later `graphistry` release you pin until
  it is removed.
- Pin every GitHub Action to a full commit hash, with the version in a comment.

## Code scanning

GitHub runs CodeQL for Python and GitHub Actions through the repository default setup.
A second CodeQL workflow would conflict with those uploads.
