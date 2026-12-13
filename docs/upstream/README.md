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

On 13 December 2026, the [proposed fix](https://github.com/surrealdb/surrealdb/pull/7689) was at `88ef0592bb55f6d5692276cfcd928a0a901f4496`. Its tests exercise object fields and composite keys. The `FOR` array-subscript case `$key[0]` has no matching case in that test file and remains unverified against a build of the patch. [Versioned upstream tests](https://github.com/surrealdb/surrealdb/blob/88ef0592bb55f6d5692276cfcd928a0a901f4496/language-tests/tests/reproductions/7663_runtime_operand_paths_read_the_index.surql#L708-L767)

### Python CBOR decoder

- [Bulk read and decoder comparison](../../reproductions/sdk_decode.py)
- [SurrealDB Python SDK #465](https://github.com/surrealdb/surrealdb.py/issues/465)
- [Decoder profiling results](../report.md#client-cost)

The script checks the SDK's selected rows against its synthetic seed after removing generated record IDs and allowing the optional `via` value to be absent. It separately checks decoder agreement on the captured frames.

### Python WebSocket text frames

- [Gateway size-limit response through a local proxy](../../reproductions/text_error_frame.py)
- [SurrealDB Python SDK #466](https://github.com/surrealdb/surrealdb.py/issues/466)
- [Observed SDK error](../report.md#client-cost)

The proxy uses an artificial 1 MiB limit and checks one interception and a failed insert. Use `--require-rejection-text` to test that an SDK build preserves the injected error message.

Both SDK paths were checked against [SDK main at `d86e7ef`](https://github.com/surrealdb/surrealdb.py/commit/d86e7ef44a2260e01c914c989d3480f233a50546) and were unchanged from the tested release.

### Bulk upsert batching

- [Duplicate-key writes with different batch and transaction boundaries](../../reproductions/bulk_upsert.py)
- [SurrealDB #7767](https://github.com/surrealdb/surrealdb/issues/7767)
- [Batch-size and transaction results](../report.md#rows-per-statement)

## Running the standalone experiments

Use the pinned services in [Compose](../../compose.yaml) and substitute their URLs for `$URL` or their loopback port for `$PORT`. The published issues above record the full configurations, including nightly digests, storage engines and scan setting variations. The commands below cover the main fixture shapes.

| Experiment       | Command                                                                                                     | Configuration                                                                                                               |
| ---------------- | ----------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| Minimal scan     | `uv run reproductions/truncated_scan.py "$URL" --rounds 100`                                                | 4.0.2, 4.1.0 and the initial nightly on SurrealKV, plus the 3.3.5 and memory controls in the issue                          |
| Wider scan       | `uv run reproductions/concurrent_scan.py "$URL" --rounds 100 --mode sequential concurrent connections http` | 4.0.2 and 4.1.0 on SurrealKV, plus the controls in the issue. Repeat with `--indexes secondary` for the indexed comparison. |
| Coverage planner | `uv run reproductions/bitmap_and.py "$URL" --others 32 33 115 --plans`                                      | 3.3.5, 4.0.2, 4.1.0 and initial nightly. See the issue for the other list sizes and pinned images.                          |
| Loop index       | `uv run reproductions/loop_index.py "$URL" --rows 10000 --keys 200`                                         | 3.3.5, 4.0.2, 4.1.0 and initial nightly                                                                                     |
| Decoder          | `uv run reproductions/sdk_decode.py "$URL" --rows 50000 --repeats 5`                                        | 4.1.0 on SurrealKV, Python SDK 3.0.0                                                                                        |
| Text frame       | `uv run reproductions/text_error_frame.py "$URL"`                                                           | Local synthetic proxy, Python SDK 3.0.0                                                                                     |
| Bulk upsert      | `uv run reproductions/bulk_upsert.py --port "$PORT" --rows 5000 --repeats 5`                                | 4.1.0 and the 11 December nightly on SurrealKV, with memory controls in the issue                                           |

The [reproduction CI job](../../.github/workflows/ci.yml) uses reduced fixtures on the two pinned 4.x services. It checks that scripts run and that asserted controls hold. The scan and planner scripts report the observed outcomes, including known defects. The scripts leave performance thresholds to dedicated experiments.

To capture workload plans as complete JSONL, use `uv run python scripts/explain_plans.py "$URL" --scale medium --hubs 12 --output results/medium-plans.jsonl` after creating the output directory. The script reseeds a fresh table before collecting plans. The comparison does not sample the table between searches.

To check the nested aggregate, send [the SurrealQL fixture](../../reproductions/nested_aggregate.surql) to the server with `surreal sql --endpoint "$URL" --user root --pass root --namespace repro --database aggregate < reproductions/nested_aggregate.surql`. The 4.1.0 shell exits with an error when it encounters the nested expression. Check the per-statement output for the working controls.

## When to draft a report

Draft a new report when a standalone example reproduces a defect or avoidable slowdown on the latest stable release and a recorded development revision, and a search of open and closed issues and pull requests finds no matching report or fix. Apply the same criteria to the affected SDK for SDK issues.

## Candidate dispositions

The initial investigation on 2026-12-10 used the SurrealDB releases and Python SDK version in the [benchmark setup](../report.md#setup), plus `4.2.0-nightly+20261209.b957e6d`.

The searches found no matching prior report for concurrent table scans, Python CBOR decoding, Python WebSocket text frames or bulk upsert batching.

- **Nested aggregate rejection.** A replayed `GROUP BY` query reduced a two-element array per row with `time::min`, then aggregated the results across rows with `time::max`. It worked on 3.3.5 and returned "Invalid query: Nested aggregate functions are not supported" on 4.0.2, 4.1.0 and the initial nightly. The earlier probes also observed the rejection for `math::min`, `math::max`, `array::min` and `array::max` with array arguments inside `math::max` or `math::sum`. The 4.x planner rejects the nested call in `surrealdb/core/src/exec/planner/aggregate.rs`.

  The [standalone fixture](../../reproductions/nested_aggregate.surql) uses `math::min([x, y])` inside `math::max`. On 3.3.5 it returns 3. On 4.1.0 the direct query is rejected, and both the separate row reduction and the staged subquery succeed. The language test for SurrealDB #3758 explicitly records the analogous rejection for a per-row `math::mean` as intentional. Compute the row value in a subquery or with an `IF … ELSE … END` expression. [Upstream language test](https://github.com/surrealdb/surrealdb/blob/7919159534528dbb20444831b8cdab4fccf7e458/language-tests/tests/reproductions/3758_math_mean_over_array_values_in_group_by.surql#L5-L7)

- **Secondary-index write cost.** The [index comparison](../report.md#index-sets-and-record-ids) did not isolate a defect. Single-statement write overhead is already tracked in [SurrealDB #7744](https://github.com/surrealdb/surrealdb/issues/7744).
- **Concurrent-upsert transaction conflicts.** The [failures by version](../report.md#concurrent-upserts) fell outside the stable-release reporting criterion.
- **Benchmark workloads.** No proposal was drafted for the [SurrealDB benchmark suite](../report.md#how-this-compares-with-surrealdbs-benchmarks).
