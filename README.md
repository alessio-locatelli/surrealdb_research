# PostgreSQL and SurrealDB under application-style workloads

Reproducible benchmarks comparing PostgreSQL with SurrealDB 3.3 and 4.x under a synthetic route-planning workload shaped by production experience, plus standalone reproductions of the database and Python SDK defects uncovered during the investigation.

On tested SurrealDB 4.x releases with SurrealKV, [concurrent table scans can silently return incomplete results](docs/report.md#correctness).

- [Research report and measurement records](docs/report.md)
- [Upstream investigations](docs/upstream/README.md#reproductions)
- [SurrealDB Earth feedback](docs/upstream/earth-feedback.md)
- [Benchmark setup and CLI guide](docs/usage.md)
