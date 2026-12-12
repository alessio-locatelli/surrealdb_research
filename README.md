# PostgreSQL and SurrealDB under application-style workloads

Reproducible, application-style database workloads that compare PostgreSQL with SurrealDB 3.3 and 4.x, plus standalone reproductions of the SurrealDB and Python SDK defects they surfaced. The findings are in [docs/report.md](docs/report.md).

The workloads are a synthetic scenario, shaped by the author's experience with application workloads of this kind: a route-planning service aggregates the route plans it already stores on the corridors of a few busy stops, writes a provider's answer as a bulk upsert keyed by a composite natural key, aggregates again, and reads the stops' itineraries back from the stored route plans. All data comes from a seeded generator ([`dataset.py`](src/surrealdb_research/dataset.py)).

In the local roundtrips, SurrealDB 4.x cut server time for a 5,000-row update from 8.1 s on 3.3.5 to 0.6–0.7 s. PostgreSQL 18.7 still completed the corresponding search about seven times faster than 4.x, measured as the sum of the client times for its phases. See the [roundtrip measurements](docs/report.md#roundtrip).

## Reproductions

Run the standalone scripts with `uv run <script>`.

> [!WARNING]
> Run these scripts only against disposable SurrealDB instances. They create and write databases under `repro` and can remove existing tables there. `bulk_upsert.py` creates and removes a temporary namespace of its own.

| Script                                                     | Shows                                                                                                                             | Upstream report                                                                                                                            |
| ---------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| [`truncated_scan.py`](reproductions/truncated_scan.py)     | Concurrent table scans on SurrealKV can silently return too few rows on 4.x.                                                      | [surrealdb#7765](https://github.com/surrealdb/surrealdb/issues/7765)                                                                       |
| [`concurrent_scan.py`](reproductions/concurrent_scan.py)   | The same defect with wider records and filters, over one or several connections and HTTP.                                         | [surrealdb#7765](https://github.com/surrealdb/surrealdb/issues/7765)                                                                       |
| [`loop_index.py`](reproductions/loop_index.py)             | Statements inside `FOR` scan the table on 4.x where 3.3.5 used the composite index.                                               | [surrealdb#7663 comment](https://github.com/surrealdb/surrealdb/issues/7663#issuecomment-7650198644)                                       |
| [`bitmap_and.py`](reproductions/bitmap_and.py)             | Index intersections that include non-selective indexes cost more than the best single index, and on 4.1.0 more than a table scan. | [surrealdb#7632](https://github.com/surrealdb/surrealdb/issues/7632), [surrealdb#7766](https://github.com/surrealdb/surrealdb/issues/7766) |
| [`sdk_decode.py`](reproductions/sdk_decode.py)             | The Python SDK's CBOR decoder dominates the client time of a 50,000-record read.                                                  | [surrealdb.py#465](https://github.com/surrealdb/surrealdb.py/issues/465)                                                                   |
| [`text_error_frame.py`](reproductions/text_error_frame.py) | The Python SDK loses the message of a WebSocket text frame.                                                                       | [surrealdb.py#466](https://github.com/surrealdb/surrealdb.py/issues/466)                                                                   |
| [`bulk_upsert.py`](reproductions/bulk_upsert.py)           | Large batches of duplicate-key updates on SurrealKV take more server time than smaller transactions updating the same rows.       | [surrealdb#7767](https://github.com/surrealdb/surrealdb/issues/7767)                                                                       |

See the [upstream investigation notes](docs/upstream/README.md#candidate-dispositions).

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

Use disposable databases for custom `--engine NAME=URL` targets. See the [workloads, CLI options, and correctness checks](docs/usage.md).
