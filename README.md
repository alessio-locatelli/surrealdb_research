# PostgreSQL and SurrealDB under application-style workloads

Reproducible, application-style database workloads that compare PostgreSQL with SurrealDB 3.3 and 4.x, plus standalone reproductions of the SurrealDB and Python SDK defects they surfaced. The findings are in [docs/report.md](docs/report.md).

The workloads are a synthetic scenario, shaped by the author's experience with application workloads of this kind: a route-planning service aggregates the route plans it already stores on the corridors of a few busy stops, writes a provider's answer as a bulk upsert keyed by a composite natural key, aggregates again, and reads the stops' itineraries back from the stored route plans. All data comes from a seeded generator ([`dataset.py`](src/surrealdb_research/dataset.py)).

## Requirements

- [uv](https://docs.astral.sh/uv/) and Python 3.14 or later.
- Docker or Podman with Compose, for the database servers in [compose.yaml](compose.yaml). Each server is limited to 2 CPUs and 8 GiB and writes durably (`synchronous_commit=on` for PostgreSQL, `sync=every` for SurrealDB).

## Quick start

```sh
docker compose up --detach --wait          # PostgreSQL 18.7, SurrealDB 3.3.5, 4.0.2, 4.1.0
docker compose --profile engines up -d     # optionally, in-memory SurrealDB 3.3.5 and 4.1.0
uv sync
uv run pytest --cov                        # needs the postgres and surrealdb-4.1 services
uv run surrealdb-research run roundtrip --engine postgres-18 --engine surrealdb-4.1 --scale tiny --repeats 3
uv run surrealdb-research summarize results/*.jsonl
```

`run` writes one JSON line per measurement to a new file `results/<start time>-<workload>.jsonl` (untracked), so an interrupted run keeps what it measured. `summarize` prints one or more such files as Markdown tables, with one row per run and configuration: rows of different runs are never pooled, even with equal settings, and a run given twice is refused; settings that are the same in every row are listed above the table. Latency statistics include only operations that completed and passed their check; each row counts failed executions, wrong answers and unchecked operations separately. Runs without a final `finished` record, such as interrupted ones, are left out of every table and named below them.

## Workloads

| Workload             | What it does                                                                                                                                                                                                           |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `roundtrip`          | Per search: coverage aggregate, upsert of `--response-rows` route plans, coverage aggregate, read of the itineraries. `--scenario insert` writes new keys, `update` reprices existing ones, `mixed` does half of each. |
| `concurrent-reads`   | `--searches` concurrent coverage aggregates and reads, on separate connections, over disjoint stops.                                                                                                                   |
| `concurrent-upserts` | `--searches` concurrent roundtrips whose responses share `--overlap` of their keys (0, 0.5 and 1 by default). SurrealDB transaction conflicts are retried up to three times; PostgreSQL deadlocks are not retried.     |
| `steady-state`       | `--cycles` simulated days: prune departed route plans, reprice `--refresh` of the remaining ones, add a new day of departures, then aggregate and read.                                                                |

Common options: `--scale` (`tiny` 2,000 rows, `small` 50,000, `medium` 150,000, `large` 400,000), `--indexes` (`key`, `stable`, `stable-written` or `full` secondary indexes, the same on every engine; `stable-written` adds `written_at`, which every update changes, to `stable`'s two indexes), `--keying` (`index`: a unique index on the natural key; `record-id`: the natural key as the SurrealDB record id), `--key-order` (`sorted`, the default, writes every upsert in natural-key order on every engine, which keeps PostgreSQL's overlapping upserts free of deadlocks; `given` writes them in the response's order), `--batch-rows`, `--hubs`, `--repeats`, `--warmup` and `--seed`. `--engine NAME=URL` adds a server that is not in [compose.yaml](compose.yaml); the URL scheme selects PostgreSQL (`postgresql://`) or SurrealDB (`ws://` or `wss://`), and other schemes are refused. A PostgreSQL server outside [compose.yaml](compose.yaml) needs `shared_preload_libraries=pg_stat_statements`, without which a run fails when it reads server times, and `pg_stat_statements.track_planning=on`, without which the server times leave out planning; the Compose service sets both. Numeric options are checked for their range when parsed.

> [!WARNING]
> Point `--engine NAME=URL` only at disposable databases. On PostgreSQL, a run creates the `pg_stat_statements` extension in schema `public` if it is missing, then drops and recreates the table `surrealdb_research.route_plan`. On SurrealDB, it removes and recreates the table `route_plan` in namespace `research`, database `workload`. Servers that are not on this machine are refused unless `--allow-remote` is given; for PostgreSQL, the host is the one libpq would use, including `host` and `hostaddr` parameters and the `PG*` environment variables, and connection services or several hosts are refused. Two engines with the same name, or whose connection settings name the same database, are refused too; the check compares the settings, so two different host names for one server still pass it. The results file records each engine's scheme, host, port and path, not its user, password or query parameters.

Each engine's answers are compared outside the timed interval with an in-memory model of the same data ([`queries.py`](src/surrealdb_research/queries.py)), so a wrong answer is reported as a failed check rather than as a fast one. After every upsert, each written key must be stored exactly once, and its row must equal the written one in every field; a missing, duplicated or different row fails the check. In `concurrent-upserts`, a key's row may instead equal any of its committed writes, or its original row if none committed, and after the writers finish, before the next round restores a common state, an aggregate and a read must match a model of the state the engine ended in, and the restored rows must equal the common state; a wrong restore aborts the run. The reads that overlap other writers have no single correct answer and stay unchecked; the round's wall time, from the first request to the last answer, is recorded as phase `round`. When a row check, or the row count after a simulated day of `steady-state`, fails, every completed measurement of that search, round or day counts as a wrong answer; a wrong row count after loading aborts the run.

## Reproductions

Single-file scripts in [reproductions/](reproductions/) that need only `uv run <script>` and a server:

| Script                                                     | Shows                                                                                                                             |
| ---------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| [`truncated_scan.py`](reproductions/truncated_scan.py)     | Concurrent table scans on SurrealKV return too few rows on 4.x.                                                                   |
| [`concurrent_scan.py`](reproductions/concurrent_scan.py)   | The same defect with wider records and filters, over one or several connections and HTTP.                                         |
| [`loop_index.py`](reproductions/loop_index.py)             | Statements inside `FOR` scan the table on 4.x where 3.3.5 used the composite index.                                               |
| [`bitmap_and.py`](reproductions/bitmap_and.py)             | Index intersections that include non-selective indexes cost more than the best single index, and on 4.1.0 more than a table scan. |
| [`sdk_decode.py`](reproductions/sdk_decode.py)             | The Python SDK's CBOR decoder dominates the client time of a 50,000-record read.                                                  |
| [`text_error_frame.py`](reproductions/text_error_frame.py) | The Python SDK loses the message of a WebSocket text frame.                                                                       |
| [`bulk_upsert.py`](reproductions/bulk_upsert.py)           | Large batches of duplicate-key updates on SurrealKV take more server time than smaller transactions updating the same rows.       |

See [the upstream reporting criteria and dispositions](docs/upstream/README.md#when-to-draft-a-report).
