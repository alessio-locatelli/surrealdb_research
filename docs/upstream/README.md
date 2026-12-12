# Upstream reports

See [SurrealDB Earth feedback](earth-feedback.md) for observations and product requests from a trial on Earth Free.

## Reproductions

Run a script with `uv run <script>` after reviewing the [database changes](../usage.md#database-changes).

### Concurrent table scans

- [Minimal scan](../../reproductions/truncated_scan.py)
- [Wider records and filters over one or several connections or HTTP](../../reproductions/concurrent_scan.py)
- [SurrealDB #7765](https://github.com/surrealdb/surrealdb/issues/7765)
- [Results for both scan reproductions](../report.md#correctness)

### Coverage planner

- [Index intersection and long `IN` lists](../../reproductions/bitmap_and.py)
- [SurrealDB #7632](https://github.com/surrealdb/surrealdb/issues/7632) describes the cost of intersecting non-selective indexes. In the standalone test, using only the selective index was faster on every tested version, including with `IN` lists of 32 values or fewer.
- [SurrealDB #7766](https://github.com/surrealdb/surrealdb/issues/7766) covers the separate regression for non-selective `IN` lists exceeding 32 values on 4.1.0 and the tested nightly. On 4.1.0, the index intersection was slower than a table scan in the standalone test with 115 values matching most of the table. The plans in that issue came from CI.
- [Coverage-aggregate results](../report.md#roundtrip)

### Index selection in loops

- [Composite key lookups in `FOR`](../../reproductions/loop_index.py)
- [Reproduction posted on SurrealDB #7663](https://github.com/surrealdb/surrealdb/issues/7663#issuecomment-7650198644)
- [Loop-index results](../report.md#planner-regression-inside-loops)

The description and code of [the proposed fix](https://github.com/surrealdb/surrealdb/pull/7689) were checked for coverage of the array-index case `$key[0]`. Neither covered that path at the time of the review.

### Python CBOR decoder

- [Bulk read and decoder comparison](../../reproductions/sdk_decode.py)
- [SurrealDB Python SDK #465](https://github.com/surrealdb/surrealdb.py/issues/465)
- [Decoder profiling results](../report.md#client-cost)

### Python WebSocket text frames

- [Gateway size-limit response through a local proxy](../../reproductions/text_error_frame.py)
- [SurrealDB Python SDK #466](https://github.com/surrealdb/surrealdb.py/issues/466)
- [Observed SDK error](../report.md#client-cost)

Both SDK paths were checked against [SDK main at `d86e7ef`](https://github.com/surrealdb/surrealdb.py/commit/d86e7ef44a2260e01c914c989d3480f233a50546) and were unchanged from the tested release.

### Bulk upsert batching

- [Duplicate-key writes with different batch and transaction boundaries](../../reproductions/bulk_upsert.py)
- [SurrealDB #7767](https://github.com/surrealdb/surrealdb/issues/7767)
- [Batch-size and transaction results](../report.md#rows-per-statement)

## When to draft a report

Draft a new report when a standalone example reproduces a defect or avoidable slowdown on the latest stable release and a recorded development revision, and a search of open and closed issues and pull requests finds no matching report or fix. Apply the same criteria to the affected SDK for SDK issues.

## Candidate dispositions

The initial investigation on 2026-12-10 used the SurrealDB releases and Python SDK version in the [benchmark setup](../report.md#setup), plus `4.2.0-nightly+20261209.b957e6d`.

The searches found no matching prior report for concurrent table scans, Python CBOR decoding, Python WebSocket text frames or bulk upsert batching.

- **Nested aggregate rejection.** In a replayed coverage query, `time::max(time::min([written_at + <duration> $window, time::floor(departure, 1d)]))` in a `GROUP BY` worked on 3.3.5 and returned "Invalid query: Nested aggregate functions are not supported" on 4.0.2, 4.1.0 and the nightly. The same holds for `math::min`, `math::max`, `array::min` and `array::max` with an array argument inside `math::max` or `math::sum`. The 4.x planner rejects aggregate functions inside aggregate arguments in `surrealdb/core/src/exec/planner/aggregate.rs`. The language test for [SurrealDB #3758](https://github.com/surrealdb/surrealdb/issues/3758) pins that rejection for `math::mean`, so this was treated as an intentional change. Compute the per-row value in a subquery or with `IF … ELSE … END`.
- **Secondary-index write cost.** The [index comparison](../report.md#index-sets-and-record-ids) did not isolate a defect. Single-statement write overhead is already tracked in [SurrealDB #7744](https://github.com/surrealdb/surrealdb/issues/7744).
- **Concurrent-upsert transaction conflicts.** The [failures by version](../report.md#concurrent-upserts) fell outside the stable-release reporting criterion.
- **Benchmark workloads.** No proposal was drafted for the [SurrealDB benchmark suite](../report.md#how-this-compares-with-surrealdbs-benchmarks).
