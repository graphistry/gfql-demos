# gfql-demos

Small runnable demos of GFQL graph queries. The first one is a streaming graph replay.

## Streaming graph replay

Replays a small synthetic social stream (four made-up accounts) into three releases, stores each release as a version
of a node table and an edge table, and answers neighborhood questions with GFQL on the Polars engine. Everything runs
locally on the CPU. No account, service or network connection is needed after installation.
Uses PyGraphistry 0.63.0 from PyPI. Tested with Python 3.12.

### Run

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[test]'          # needs network access, once
python -m streaming_graph replay --state ./state
python -m streaming_graph show --state ./state --release r1 --actor D
pytest -q
```

The input file is part of the package, so the two commands also work from an installed wheel. The tests need a
checkout.

`replay` needs an empty state directory. `show` reads the table versions recorded for that release, so an older
release gives the same answer after newer ones are published.

### What each release shows

At a watermark T it compares the windows [T-5m, T) and [T-10m, T-5m):

- `talks`: posts and replies written in the current window.
- `reach`, `previous_reach`, `change`: distinct other accounts that replied to or reposted the account.
- trending tags: at least two distinct authors now, ordered by the gain in authors.
- edges: replies and reposts in the current window. Two replies are two edges.

| Release | Input rows | Watermark | What changed |
|---|---|---|---|
| r1 | 10 | 12:10:00 | first release; one retried operation in the input |
| r2 | 12 | 12:10:00 | a repost is deleted, then replayed late and ignored |
| r3 | 12 | 12:10:30 | the window moves; `lake` stops trending and `sky` starts |

`tests/expected.csv` holds values worked by hand; the tests compare against it.

### Not included

A web page, a live feed, catch-up after a restart from saved input positions, larger generated datasets, warnings for
partly observed windows, and a served HTTP interface.

## Development

`uv sync --locked` installs the exact versions in `uv.lock`. See [CONTRIBUTING.md](CONTRIBUTING.md) for the checks and
[SECURITY.md](SECURITY.md) for reporting a vulnerability.

## License

[BSD 3-Clause](LICENSE)
