# PostgreSQL and SurrealDB under application-style workloads

Reproducible, application-style database workloads that compare PostgreSQL with SurrealDB 3.3 and 4.x, plus standalone reproductions of the SurrealDB and Python SDK defects they surfaced. The findings are in [docs/report.md](docs/report.md).

The workloads are a synthetic scenario, shaped by the author's experience with application workloads of this kind: a route-planning service aggregates the route plans it already stores on the corridors of a few busy stops, writes a provider's answer as a bulk upsert keyed by a composite natural key, aggregates again, and reads the stops' itineraries back from the stored route plans. All data comes from a seeded generator ([`dataset.py`](src/surrealdb_research/dataset.py)).

In the local roundtrips, SurrealDB 4.x cut server time for a 5,000-row update from 8.1 s on 3.3.5 to 0.6–0.7 s. PostgreSQL 18.7 still completed the corresponding search about seven times faster than 4.x, measured as the sum of the client times for its phases. See the [roundtrip measurements](docs/report.md#roundtrip).

- [Upstream investigations](docs/upstream/README.md#reproductions)
- [Benchmark setup and CLI guide](docs/usage.md)
