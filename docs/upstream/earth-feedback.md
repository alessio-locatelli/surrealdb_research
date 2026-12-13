# SurrealDB Earth feedback

I ran a personal experiment on Earth Free on 2 December 2026, using SurrealDB 4.0.2 and the Python SDK 3.0.0 over WebSocket. Earth is in beta, so limits and pricing can change. [SurrealDB Earth documentation](https://surrealdb.com/docs/operate/instances/earth)

The Earth trial and the local comparison on 3 December used the same 10,057-row application-derived test subset in a separate setup from the [synthetic benchmarks](../report.md#setup). The local SurrealDB 4.0.2 server ran in Podman with 2 CPUs and 8 GiB of memory on an Intel Core i3-13100 workstation. It used a local SurrealKV volume configured with `sync=every`. Median `RETURN 1` round trips from the workstation to Earth ranged from 52 to 65 ms.

## WebSocket message size

The CBOR-encoded query parameters measured 1.03 MB for a successful 1,000-row insert and 2.05 MB for a 2,000-row insert that received a `413 too_large` WebSocket text frame. The full messages also carried the query text and RPC metadata. The Python SDK lost the frame's text and reported "could not decode a websocket frame: string argument without an encoding". [Python SDK issue #466](https://github.com/surrealdb/surrealdb.py/issues/466)

SurrealDB's hosted connection guide says instances use the server defaults and lists 128 MiB per WebSocket message. The rejection at this batch size leaves Earth's limit unclear. Documenting Earth's WebSocket message limit and surfacing it in the client error would let users size batches before sending them. [Connection guide](https://surrealdb.com/docs/operate/instances/connect/via-http#request-size-limits)

## Concurrent writes

On one connection, four concurrent 500-row inserts ran into a `storage unavailable, retry: isolate_memory` error. In another attempt, two concurrent 512-row inserts succeeded.

Earth assigns each connection to a cell. Its documentation says a request that exceeds the available memory is stopped before commit, with HTTP `507` or a WebSocket error. A published memory budget and guidance on concurrent requests per connection would help clients choose a batch size and concurrency level. [Earth cells](https://surrealdb.com/docs/operate/instances/earth#cells) · [Busy responses](https://surrealdb.com/docs/operate/instances/earth#handle-busy-responses)

## Request-unit metering

I estimated about 1.2 million request units for the original plan to run both scenarios together. The two actual attempts ran one scenario per invocation. The planned counts below were reconstructed from the original scheduler and trial inputs. Each scenario scheduled three insert searches and one update search, with restoration before scenarios and at the end. The counts apply to one client path. The unit estimate multiplies by two for the direct SDK and the application adapter, by 21 units per affected row, and by 1.10 for a rough read allowance.

| Schedule               | Search insert rows | Search update rows | Restoration upserts | Restoration deletes | Estimated units for both client paths |
| ---------------------- | -----------------: | -----------------: | ------------------: | ------------------: | ------------------------------------: |
| Original combined plan |              6,774 |              2,258 |              13,734 |               3,972 |                             1,235,296 |
| First bounded attempt  |                234 |                 78 |                 476 |                 234 |                                47,216 |
| Second bounded attempt |              6,540 |              2,180 |               6,707 |               3,738 |                               885,423 |

Earth charges three units for each started 4 KiB written in a committed transaction and counts each delete as a write. The estimate treated each row as one record plus one entry for each of six indexes, all within a single billing block. Repricing changes the base price and write time, which can remove old index entries and add replacements in the three indexes that contain those fields. The trial did not measure the actual entry sizes or mutations. The 10% allowance came from a budgeting assumption without per-operation readings for coverage, itinerary, replay or verification queries. The table excludes seeding and the separately attempted cold searches. [How Earth meters requests](https://surrealdb.com/docs/operate/instances/earth#what-is-measured)

One run ended after about 64 minutes with "There was a problem with authentication". The other ended after about 44 minutes with an undecodable WebSocket frame.

Earth Free's advertised monthly allowance of 3 million request units is shared by the organisation's instances. Earth reports per-instance usage separately. In Studio, I recorded usage against the Free plan allowance for this trial, which used one Earth instance. Studio showed under 0.3 million units after seeding and 4.33 million at 22:10, after both cold searches had succeeded. The roughly 4.1 million units between those readings cover the two failed runs, an earlier attempt I stopped after eight minutes, and the two cold searches. [Earth Free allowance](https://surrealdb.com/docs/operate/instances/earth#plans-and-usage) · [Earth pricing](https://surrealdb.com/pricing)

These readings show that reported usage was above the allowance by the end of the trial. The record leaves open whether usage crossed it before either successful search. I did not observe the instance pause. Clarifying when Earth enforces the allowance would help users budget a test.

The Cloud CLI guide documented `surreal cloud instance usage` for Earth billing-period totals before this trial. The command supports JSON output for scripts. Returning request units with each query response or statement result, alongside timing, would let a client measure a small run. An `EXPLAIN`-style estimate would help size a run before executing it. Budget alerts and an optional spending cap would help control overages on Earth Pro. [Cloud CLI usage guide](https://surrealdb.com/docs/reference/cli/guides/cloud/instances#read-state-logs-and-metrics) · [Earth usage controls](https://surrealdb.com/docs/operate/instances/earth#control-usage)

## Index builds

Both servers built the same six indexes on the same rows, issuing synchronous `DEFINE INDEX` statements one at a time. Elapsed time was 239 s on Earth and 0.62 s locally. The timings include the client-to-server path as well as each server's work. Seeding took 26.8 s on Earth with one 500-row insert at a time and 1.91 s locally with up to four concurrent 2,000-row inserts.

Using the synthetic report's field names, the trial defined these indexes:

- Unique natural key over origin, destination, local departure, local arrival, operator and service number.
- `(origin, departing, written_at)` and `(destination, arriving, written_at)` for the two coverage directions.
- `(base_price)`, `(arrive_utc)` and `(depart_utc)` for price and time predicates.

The available logs give only the total build duration. They leave individual index build times, storage work and commit overhead unresolved. The seeding durations also reflect different batch sizes and concurrency.

The Earth documentation recommends `CONCURRENTLY` for large indexes and says synchronous builds are subject to the query timeout. Publishing the timeout value and representative build times would help users plan migrations. [Earth index-build guidance](https://surrealdb.com/docs/operate/instances/earth#things-to-know)

## Observability

Earth's documentation says the service has no metrics or logs. A per-request log with status, duration, and request units would help users trace failures and unexpected usage after a run. [Earth observability documentation](https://surrealdb.com/docs/operate/instances/earth#things-to-know)
