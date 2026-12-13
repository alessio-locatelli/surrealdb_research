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

## Workloads

- [`roundtrip`](report.md#roundtrip) accepts `--response-rows` and `--scenario`. The scenarios are `insert` for new keys, `update` for repricing and `mixed` for half of each.
- [`concurrent-reads`](report.md#concurrent-reads) and [`concurrent-upserts`](report.md#concurrent-upserts) accept `--searches` to set concurrency. For upserts, `--overlap` selects the fraction of shared response keys (0, 0.5 and 1 by default). PostgreSQL deadlocks are not retried.
- [`steady-state`](report.md#steady-state) accepts `--cycles` to set the number of simulated days and `--refresh` to set the fraction to reprice.

`--scale` selects `tiny` (2,000 rows), `small` (50,000), `medium` (150,000), or `large` (400,000). `--indexes` selects one of the [index sets](report.md#index-configuration). `--keying index` enforces the natural key with a primary key on PostgreSQL or a unique index on SurrealDB. `--keying record-id` uses the natural key as the SurrealDB record ID and requires SurrealDB for every engine in the run. `--surreal-coverage-hub-index` restricts SurrealDB coverage queries to the origin or destination index and requires secondary indexes. Other common options include `--batch-rows`, `--hubs`, `--repeats`, `--warmup` and `--seed`.

### Key order

The default, `--key-order sorted`, orders rows by natural key to reduce PostgreSQL deadlock risk from inconsistent ordering of contested keys. `--key-order given` preserves generated response order, which places shared keys in the same order for every writer. For `concurrent-upserts`, `--key-order shuffled` independently shuffles each response using a deterministic per-round seed while retaining the same response contents.

## Custom database servers

Use `--engine NAME=URL` to add a server outside Compose. The CLI accepts `postgresql://` and `postgres://` for PostgreSQL and `ws://` and `wss://` for SurrealDB. SurrealDB connections sign in as `root` with password `root` and need permissions to create and use the fixed `research` namespace and `workload` database and replace their table. The CLI has no overrides for those credentials or names.

Custom PostgreSQL servers require `shared_preload_libraries=pg_stat_statements` for statement timings. Set `pg_stat_statements.track_planning=on` to include planning time. Use a database dedicated to the run because other sessions' statements in that database contribute to the counters. The runner drops a timing when it detects a statistics reset, an eviction, or a negative difference. A partial reset that leaves the aggregate increasing can escape detection. [PostgreSQL statement statistics](https://www.postgresql.org/docs/18/pgstatstatements.html)

Remote servers require `--allow-remote`. For PostgreSQL, the host is the one libpq would use, including `host`, `hostaddr` and the `PG*` environment variables. Connection services and multiple hosts are refused. Each engine name and set of database connection settings must be unique. Different host names for one server can still pass the settings check.

## Correctness checks

The runner compares answers with an [in-memory model](../src/surrealdb_research/queries.py) outside the timed intervals. After a sequential upsert, each written key must be stored exactly once with every field as written. For `concurrent-upserts`, each key must equal an acknowledged write, or its original row if none committed. The final rows must also admit an ordering of acknowledged batches that preserves each writer's batch order. After all writers finish, the table count must match, and fresh coverage and itinerary queries must match the model advanced to the verified final rows. An insertion and deletion that cancel out in the count can escape detection outside the checked keys and query results.

The runner checks reads taken during an upsert round against original rows and writes acknowledged anywhere in the round. A key with no acknowledged write contributes only its original row. Coverage requires the contribution of every key that qualifies in all its versions and counts each possible key at most once. It also bounds the reported minimum price. Repricing refreshes the write timestamp and preserves the other itinerary predicates, so each originally qualifying itinerary key must appear once, with an eligible original or written value. The bounds allow a write that commits later than the read. A change in the rows counted can escape detection when both aggregate values stay within bounds.

After checking a round, the runner reconciles the table to a deterministic common state. It writes the last generated writer's value for each key even if that writer's measured write failed. The runner checks those rows and the table count before proceeding to another round. This keeps the inputs comparable across engines at the next round. The intervening reads and writes can affect caches.

A failed row check or daily `steady-state` prune or row-count check marks the affected search, round or day as a wrong answer. The prune check verifies that no route plan with an arrival before the cutoff survives. A wrong row count after loading or a failed reconciliation aborts the run.

## Results

`run` writes one JSON line per measurement to a new file named `<start time>-<workload>.jsonl` in `--output DIR`. Git ignores the default directory, `results/`. An interrupted run keeps what it measured. `summarize` groups records by run and configuration, refuses duplicate input runs, and lists constant settings above the table. Latency medians include only completed operations with a passing check. The table gives the number and median wall time of recorded failures separately. Runs without a final `finished` record appear below the comparative tables with their recorded termination status and any correctness failures. If a lost connection leaves the write outcome unknown, the abort record gives the status and the in-flight phase has no duration record.

For published measurements, run from a clean source checkout. Records include the full Git commit, a dirty marker when there are local changes and the SHA-256 of the available lockfile. Keep the invocation, image digests and raw output together.

The results file records the URL scheme, host, port and path for each engine and omits credentials and query parameters.

To summarize the [quick-start](#quick-start) output:

```sh
uv run surrealdb-research summarize results/*.jsonl
```

Pass the JSONL paths for the runs you want to compare, including files in subdirectories.

### Round timing

The `round` phase measures wall time from the start of the concurrent requests until all return, including reads that overlap writers. A `concurrent-upserts` round contributes its time to the latency medians when all its operations complete and the round checks pass. Overlapping reads remain ineligible for the individually verified latency medians because their checks cover invariants instead of an exact answer.
