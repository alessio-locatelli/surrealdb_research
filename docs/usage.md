# Running the workloads

## Database changes

> [!WARNING]
> Use disposable database instances for the workloads and standalone reproductions.
>
> - The PostgreSQL workload creates `pg_stat_statements` in schema `public` if needed, then drops and recreates `surrealdb_research.route_plan`.
> - The SurrealDB workload removes and recreates `route_plan` in namespace `research`, database `workload`.
> - The standalone SurrealDB scripts create or write databases under `repro` and may remove existing tables there. `bulk_upsert.py` creates and removes its own temporary namespace.

## Quick start

Install [uv](https://docs.astral.sh/uv/), Python 3.14 or later, and Docker or Podman with Compose. See [compose.yaml](../compose.yaml) for the default services.

```sh
docker compose up --detach --wait
docker compose --profile engines up -d     # optional in-memory SurrealDB instances
uv sync
uv run pytest --cov                        # needs the postgres and surrealdb-4.1 services
uv run surrealdb-research run roundtrip --engine postgres-18 --engine surrealdb-4.1 --scale tiny --repeats 3
```

## Results

`run` writes one JSON line per measurement to a new file `results/<start time>-<workload>.jsonl` (untracked), so an interrupted run keeps what it measured. `summarize` prints one or more such files as Markdown tables, with one row per run and configuration: rows of different runs are never pooled, even with equal settings, and a run given twice is refused; settings that are the same in every row are listed above the table. Latency statistics include only operations that completed and passed their check; each row counts failed executions, wrong answers and unchecked operations separately. Runs without a final `finished` record, such as interrupted ones, are left out of every table and named below them.

The results file records the URL scheme, host, port and path for each engine and omits credentials and query parameters.

## Workloads

| Workload             | What it does                                                                                                                                                                                                           |
| -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `roundtrip`          | Per search: coverage aggregate, upsert of `--response-rows` route plans, coverage aggregate, read of the itineraries. `--scenario insert` writes new keys, `update` reprices existing ones, `mixed` does half of each. |
| `concurrent-reads`   | `--searches` concurrent coverage aggregates and reads, on separate connections, over disjoint stops.                                                                                                                   |
| `concurrent-upserts` | `--searches` concurrent roundtrips whose responses share `--overlap` of their keys (0, 0.5 and 1 by default). SurrealDB transaction conflicts are retried up to three times; PostgreSQL deadlocks are not retried.     |
| `steady-state`       | `--cycles` simulated days: prune departed route plans, reprice `--refresh` of the remaining ones, add a new day of departures, then aggregate and read.                                                                |

Common options: `--scale` (`tiny` 2,000 rows, `small` 50,000, `medium` 150,000, `large` 400,000), `--indexes` (`key`, `stable`, `stable-written` or `full` secondary indexes, the same on every engine; `stable-written` adds `written_at`, which every update changes, to `stable`'s two indexes), `--keying` (`index`: a unique index on the natural key; `record-id`: the natural key as the SurrealDB record id), `--key-order` (`sorted`, the default, writes every upsert in natural-key order on every engine, which keeps PostgreSQL's overlapping upserts free of deadlocks; `given` writes them in the response's order), `--batch-rows`, `--hubs`, `--repeats`, `--warmup` and `--seed`. Numeric options are checked for their range when parsed.

## Custom database servers

Use `--engine NAME=URL` to add a server outside Compose. The CLI accepts `postgresql://` and `postgres://` for PostgreSQL and `ws://` and `wss://` for SurrealDB. It rejects other schemes. Custom PostgreSQL servers require `shared_preload_libraries=pg_stat_statements` for server timing. Enable `pg_stat_statements.track_planning=on` to include planning time. The Compose service sets both.

Remote servers require `--allow-remote`. For PostgreSQL, the host is the one libpq would use, including `host`, `hostaddr` and the `PG*` environment variables. Connection services and multiple hosts are refused. Each engine name and set of database connection settings must be unique. Different host names for one server can still pass the settings check.

Each engine's answers are compared outside the timed interval with an in-memory model of the same data ([`queries.py`](../src/surrealdb_research/queries.py)), so a wrong answer is reported as a failed check rather than as a fast one. After every upsert, each written key must be stored exactly once, and its row must equal the written one in every field; a missing, duplicated or different row fails the check. In `concurrent-upserts`, a key's row may instead equal any of its committed writes, or its original row if none committed, and after the writers finish, before the next round restores a common state, an aggregate and a read must match a model of the state the engine ended in, and the restored rows must equal the common state; a wrong restore aborts the run. The reads that overlap other writers have no single correct answer and stay unchecked; the round's wall time, from the first request to the last answer, is recorded as phase `round`. When a row check, or the row count after a simulated day of `steady-state`, fails, every completed measurement of that search, round or day counts as a wrong answer; a wrong row count after loading aborts the run.
