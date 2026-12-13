# PostgreSQL and SurrealDB under an application-style route-planning workload

## Question

How do PostgreSQL and SurrealDB behave when an application does more than single-record CRUD: aggregate what it already stores, write a provider's answer as a bulk upsert by a composite natural key, aggregate again and read the rows back, with several such searches at once and a daily retention cycle? Where does the time go: the server, the client library or the plan? And which of the differences are defects that SurrealDB could fix?

## Findings

- I would investigate [concurrent table scans on SurrealKV](#correctness) first because they can report success while silently omitting rows.
- Bulk updates showed the largest improvement in the [roundtrips](#roundtrip) from SurrealDB 3.3.5 with RocksDB to 4.x with SurrealKV. PostgreSQL had the lowest total wall time across the measured phases.
- The [coverage aggregate](#roundtrip) accounts for the largest share of SurrealDB 4.x reported statement time with the default planner. A standalone aggregate test cut that time by using only the selective index.
- In the [index-set comparison](#index-sets-and-record-ids), indexing `written_at` reduced read server time and raised update server time on SurrealDB.
- The [batching tests](#rows-per-statement) show that splitting large duplicate-key updates saves server time on SurrealKV when the smaller statements commit separately.
- The [overlapping-upsert tests](#concurrent-upserts) saw conflicts on SurrealDB 3.3.5 with RocksDB and completed without conflicts on 4.0.2 and 4.1.0 with SurrealKV.
- The [CBOR decoder](#client-cost) accounts for most of the Python SDK's client time on a bulk read.
- The tested SurrealDB 4.x releases used [table scans inside `FOR` loops](#planner-regression-inside-loops) for lookups that used a composite index on 3.3.5.

See the [hosted-service observations](#background-my-experience-with-hosted-services) for the application context that motivated the local benchmarks.

## Correctness

The [scan reproductions](upstream/README.md#concurrent-table-scans) observed successful responses that were missing rows. Each number below is the count of rounds with a wrong result out of 100. The minimal scan uses three identical queries over 2,000 records. Its first concurrent query on one connection omitted 1,744 rows in each affected round. The wider scan uses six queries over 20,000 records. [Public reproduction results and image digests](https://github.com/surrealdb/surrealdb/issues/7765)

| Server and storage               | Minimal, one WebSocket | Wider, one WebSocket | Wider, six WebSockets | Wider, HTTP |
| -------------------------------- | ---------------------: | -------------------: | --------------------: | ----------: |
| 4.0.2, SurrealKV                 |                      0 |                   23 |                    11 |          12 |
| 4.1.0, SurrealKV                 |                     91 |                   29 |                    14 |          10 |
| Initial 4.2.0 nightly, SurrealKV |                     91 |                    — |                     — |           — |
| 4.0.2 and 4.1.0, memory          |                      0 |                    0 |                     0 |           0 |
| 3.3.5, RocksDB or SurrealKV      |                      0 |                    0 |                     0 |           0 |

The sequential controls returned full results. A server restart after loading still left the wider case reproducible on 4.1.0 over one or several WebSocket connections and over HTTP. The wider indexed controls on 4.0.2 and 4.1.0 returned full results in the tested WebSocket modes. The affected runs used `TableScan` on SurrealKV. Its role in the underlying defect remains unknown. Other index-access paths are outside the scope of the indexed controls.

The [historical concurrent-read workload](#concurrent-reads) and the checks after writers finished returned complete results. The historical upsert benchmark did not verify answers from reads that overlapped writers. With [`full` indexes](#index-configuration), the [plan probe](../scripts/explain_plans.py) showed bitmap index scans for coverage and itinerary statements at the 12 busiest stops on 3.3.5, 4.0.2 and 4.1.0. Those stops cover every hub searched in the historical concurrent workloads. The probe used a freshly loaded `small` table at the first search's time. The [13 December full plans](measurements/2026-12-13.md#standalone-results) also show bitmap index scans on the freshly loaded `medium` dataset. Both probes describe the initial tables before any workload rounds. The historical concurrent upserts used the unique natural-key index to detect duplicates. With only the natural key or record ID, the workload ran one search at a time.

For queries that run concurrently on the affected SurrealKV versions, use `EXPLAIN` to check for `TableScan`. If a query uses that plan, verify result completeness against an independent reference, run the scans sequentially, or test an indexed plan. [SurrealDB `EXPLAIN`](https://surrealdb.com/docs/reference/query-language/statements/explain)

## Background: my experience with hosted services

In November and December 2026, I measured a production workload on Surreal Cloud and replayed its database steps on Neon. That application workload shaped the synthetic benchmark in this repository. The hosted comparison is observational and uses private application data and code.

|                          | Paid, dedicated Surreal Cloud, SurrealDB 3.3  | Neon free tier, PostgreSQL 18                                       |
| ------------------------ | --------------------------------------------- | ------------------------------------------------------------------- |
| How I measured it        | The application's tracing spans in production | Replays of two searches' database steps with the application's data |
| Client                   | The application, about 25 ms per small query  | My workstation, about 45 ms per small query                         |
| Table                    | Roughly 800,000 rows                          | Roughly 300,000 rows                                                |
| One request's upserts    | About 5 to 6 s for a few thousand rows        | 35 to 80 ms of server time for 2,000 to 4,000 rows                  |
| One request's whole work | –                                             | 1.3 to 1.5 s, with the aggregates, the read and every round trip    |

- A client with the application's latency would have shortened Neon's round trips. Nearly all of Neon's total time was round trips, transfer and client work. I did not determine how much transfer, batching or server load contributed to the gap.
- On local servers with the replay's data, the application data-access layer's stage times for the three larger replayed searches added up to 0.99 to 1.09 times those of calling the SurrealDB SDK directly, within the run-to-run spread. For the smallest search it added about 10 to 40 ms.
- On identical local servers with the replay data, one request's database work took about 60 ms on PostgreSQL and 1.1 to 1.3 s on SurrealDB 3.3.5.
- The production request saved more rows than the smaller replay and fewer than the larger one. The replay used a smaller table, which can speed up upserts on either engine. Production spans and Neon server statement statistics cover different parts of a request. The measurements leave the individual effects of service, engine, configuration and network path unresolved.

So far, I prefer Neon for this workload because it replayed a full request's database work in less time than Surreal Cloud spent on the similar production request's upserts alone. I would welcome feedback on settings, plans or usage patterns that could change the comparison.

I evaluated serverless SurrealDB 4.0.2 separately in a [personal trial on Earth Free](upstream/earth-feedback.md).

## Setup

Unless a result points to a different run, the workload timings come from the [main run](#measurement-records) on one workstation (8-thread AMD Ryzen 3 210, Linux 7.3, Podman 6.2.1), with a single client process on the same machine.

| Server          | Image ([compose.yaml](../compose.yaml)) | Requested storage settings                                |
| --------------- | --------------------------------------- | --------------------------------------------------------- |
| PostgreSQL 18.7 | `postgres:18.7-trixie`                  | `fsync=on`, `synchronous_commit=on`, `shared_buffers=2GB` |
| SurrealDB 3.3.5 | `surrealdb:v3.3.5`                      | RocksDB, `sync=every`                                     |
| SurrealDB 4.0.2 | `surrealdb:v4.0.2`                      | SurrealKV, `sync=every`                                   |
| SurrealDB 4.1.0 | `surrealdb:v4.1.0`                      | SurrealKV, `sync=every`                                   |

Only the server being measured was active. Each had 2 CPUs and 8 GiB. Disk-backed servers started with fresh, empty data volumes for the main run and, unless noted otherwise, for the standalone reproduction measurements. The main 3.3.5 versus 4.x comparison changes both version and storage engine. PostgreSQL's `synchronous_commit=on` waits for local WAL flush with this configuration. The SurrealKV adapters in the tested 4.x releases select immediate durability when both the datastore and the caller request sync. The 4.1.0 server reported the datastore mode as `every transaction commit` at startup. The workload compares the deployed configurations without establishing equivalent crash durability. [PostgreSQL WAL settings](https://www.postgresql.org/docs/18/runtime-config-wal.html) · [4.0.2 adapter](https://docs.rs/crate/surrealdb-kvs-surrealkv/4.0.2/source/src/lib.rs#257) · [4.1.0 adapter](https://docs.rs/crate/surrealdb-kvs-surrealkv/4.1.0/source/src/lib.rs#257)

The client is Python 3.15.2 with psycopg 3.3.9 (binary arrays and pipelined reads) and the SurrealDB Python SDK 3.0.0 over WebSocket (CBOR, query streaming on). Data comes from the generator in [`dataset.py`](../src/surrealdb_research/dataset.py) with seed 20261201: 120 stops of uneven density in 30 regions, route plans with a six-field natural key, 21 fields per record and a link of 110 to 630 characters. The [`medium` dataset](usage.md#workloads) has fingerprint `9b0bc1b8804e171e`.

A search uses the three busiest stops (`--hubs 3`) unless stated otherwise. Each coverage phase runs six `GROUP BY day` statements, one for each hub and direction. Coverage returns the count and lowest base price of qualifying route plans for each local departure date. The application uses this kind of result to determine which searches already have usable offers and which need a provider request. For example, an arrival-direction coverage row dated 10 December with a count of three and minimum of €85 describes three eligible routes departing on that date. A route leaving on 10 December and arriving the next day still belongs to 10 December.

Coverage requires `written_at` at or after two days before the reference time, a price of at most €400, a counterpart stop in another region, and a departure on one of 30 local dates starting with tomorrow. The counterpart filter lists 115 to 117 stops for each default hub. The generator sets `departing` for local departures before 15:00 and `arriving` for local arrivals from 11:00 onward. These synthetic timing flags approximate direction eligibility. The stored-itinerary read uses the same flags, an inclusive UTC departure window from the reference time through 30 days later, and a freshness cutoff 12 hours before the reference time. It projects 11 fields per route plan and returns about 7,400 rows across the six hub-and-direction groups for the initial `medium` snapshot at the reference time. The upsert writes one autocommitted statement per 1,000 rows with [`--key-order sorted`](usage.md#key-order) unless a comparison specifies another setting. See the [PostgreSQL queries](../src/surrealdb_research/engines/postgres.py) and [SurrealQL queries](../src/surrealdb_research/engines/surreal.py).

### Index configuration

The same index set is used on every engine in a comparison.

- `key` uses only the natural key. PostgreSQL implements it as a primary key.
- `stable` adds `(origin, departing)` and `(destination, arriving)` to `key`.
- `stable-written` adds `written_at` to both `stable` indexes, as confirmed by the follow-up setup records.
- `full` adds indexes on `base_price`, `arrive_utc` and `depart_utc` to `stable-written`. Each update changes `written_at` and `base_price`.

### Timing and verification

Unless otherwise stated, times are medians of 10 searches after one warm-up, in milliseconds. The total phase time adds each search's timed wall intervals before taking the median. The displayed phase medians can add up to a different value. Untimed checks, recording and reconciliation run between requests and can change the cache and working set for later requests.

All 16 invocations in the [11–12 December archive](#measurement-records) completed without a recorded correctness failure. The records distinguish passing checks from phases with unchecked results, including reads that overlapped writers.

Values in parentheses are engine-reported statement times. PostgreSQL reports a database-wide delta of planning and execution statistics from `pg_stat_statements`. SurrealDB reports the sum of statement durations returned by its API. A successful SurrealDB operation can include times from failed attempts that returned statement durations. Exhausted or untimed attempts may contribute only to wall time. The instruments have different boundaries for planning, commit, result handling and failures. Compare client wall times across engines and use statement times to locate expensive phases within each engine. See the [summary rules](usage.md#results) for which operations enter the medians. [PostgreSQL statement statistics](https://www.postgresql.org/docs/18/pgstatstatements.html)

## Roundtrip

`full` indexes, `medium` dataset, client time (server time). Each run measures the `insert` scenario and then the `update` scenario on the same evolving table, with one continuing simulated clock, so the update rows show updates on the table the inserts grew rather than an isolated treatment:

| Response          | Scenario | Engine          |  Coverage |        Upsert | Coverage again |        Read | Median total phase time |
| ----------------- | -------- | --------------- | --------: | ------------: | -------------: | ----------: | ----------------------: |
| 1,000 route plans | insert   | PostgreSQL 18.7 |   44 (43) |       31 (16) |        45 (44) |     56 (39) |                     176 |
|                   |          | SurrealDB 3.3.5 | 474 (471) |     192 (153) |      458 (456) |   395 (319) |                   1,523 |
|                   |          | SurrealDB 4.0.2 | 332 (330) |      102 (62) |      319 (317) |   415 (312) |                   1,177 |
|                   |          | SurrealDB 4.1.0 | 391 (389) |       86 (53) |      397 (396) |   384 (271) |                   1,255 |
|                   | update   | PostgreSQL 18.7 |   46 (45) |       49 (22) |        51 (50) |     78 (54) |                     232 |
|                   |          | SurrealDB 3.3.5 | 446 (444) | 1,624 (1,584) |      438 (437) |   464 (348) |                   2,948 |
|                   |          | SurrealDB 4.0.2 | 373 (371) |     178 (134) |      367 (365) |   563 (393) |                   1,487 |
|                   |          | SurrealDB 4.1.0 | 459 (457) |     153 (119) |      450 (448) |   486 (322) |                   1,562 |
| 5,000 route plans | insert   | PostgreSQL 18.7 |   53 (52) |      152 (82) |        57 (56) |    113 (74) |                     382 |
|                   |          | SurrealDB 3.3.5 | 559 (557) |     973 (770) |      533 (530) |   770 (581) |                   2,825 |
|                   |          | SurrealDB 4.0.2 | 431 (429) |     520 (317) |      445 (444) |   849 (654) |                   2,245 |
|                   |          | SurrealDB 4.1.0 | 513 (512) |     453 (291) |      541 (539) |   791 (494) |                   2,348 |
|                   | update   | PostgreSQL 18.7 |   69 (68) |      188 (98) |        74 (73) |   183 (102) |                     503 |
|                   |          | SurrealDB 3.3.5 | 759 (757) | 8,305 (8,090) |      755 (753) | 1,343 (815) |                  11,242 |
|                   |          | SurrealDB 4.0.2 | 670 (667) |     882 (675) |      675 (673) | 1,331 (886) |                   3,583 |
|                   |          | SurrealDB 4.1.0 | 801 (799) |     775 (609) |      802 (800) | 1,314 (710) |                   3,650 |

- For 5,000-route-plan updates, the two 4.x SurrealKV configurations used about one tenth of 3.3.5 RocksDB's upsert wall time. The 4.1.0 update still took 3.1 to 4.1 times PostgreSQL's upsert wall time. Across the tested searches with `full` indexes, PostgreSQL completed the timed phases about 6 to 7 times faster than 4.x. For a 5,000-route-plan update on 4.1.0, the two aggregates account for about half the wall-time gap, the read for a third and the upsert for the rest.
- The coverage aggregate on 4.x took 7 to 12 times PostgreSQL's wall time. On 3.3.5, updates took more wall time than coverage. In this run 4.1.0's aggregate took about 1.2 times 4.0.2's reported statement time in every cell. In earlier runs on reused data volumes, the 1,000-route-plan insert comparison gave 397 against 422 ms, 516 against 327 ms and 447 against 360 ms. The SurrealDB plan intersected indexed predicates, including `base_price <= 400`, which matches most rows. On 4.1.0 and the initial nightly, it also expanded the `IN` list of about 115 stops into one index scan per stop. The default plan and `WITH INDEX` returned the same aggregates. Their median statement times were 333 and 102 ms on 4.1.0, 313 and 136 ms on 4.0.2, and 347 and 163 ms on 3.3.5 (seven runs of six statements on a freshly loaded `medium` table, [`coverage_with_index.py`](../scripts/coverage_with_index.py)). See the [coverage planner reproduction](upstream/README.md#coverage-planner).
- **Reads spend much of their time in the client.** With `stable` indexes, the 4.1.0 read in the 5,000-route-plan update takes 1,243 ms, of which 340 ms is server time. See [client profiling](#client-cost).

The [13 December storage control](#measurement-records) ran 1,000-row updates against the same `small` snapshot with one warm-up and five measured searches. On 3.3.5, median upsert wall time was 1,747 ms with RocksDB and 211 ms with SurrealKV. On 4.1.0 with SurrealKV it was 151 ms. The corresponding total phase medians were 2,244, 655 and 741 ms. Changing storage on 3.3.5 accounts for much of the observed upsert difference in this control. The historical comparison used a larger dataset.

The [13 December planner comparison](#measurement-records) ran complete 1,000-row searches on 4.1.0, with the same `medium` fixture and `full` indexes. Adding `WITH INDEX` to both coverage phases reduced median total phase time from 1,282 to 713 ms for inserts and from 1,465 to 857 ms for updates. Each median uses five measured searches, and both plans passed the workload checks. The comparison covers one run per plan.

### Index sets and record ids

This comparison uses 5,000-route-plan responses and reports wall time (reported statement time). The [table generator](../scripts/index_comparison_table.py) reads the archived records and rounds each median to the nearest millisecond. See the [roundtrip table](#roundtrip) for the `full` index results. PostgreSQL's times change little with the index set. SurrealDB's coverage changes most.

| Indexes  | Engine          | Insert coverage | Insert upsert | Update coverage | Update upsert | Update total phase time |
| -------- | --------------- | --------------: | ------------: | --------------: | ------------: | ----------------------: |
| `key`    | PostgreSQL 18.7 |         55 (54) |       93 (34) |         67 (65) |      105 (42) |                     430 |
|          | SurrealDB 4.0.2 |       444 (442) |     382 (183) |       560 (555) |     495 (290) |                   3,032 |
|          | SurrealDB 4.1.0 |       878 (876) |     354 (192) |   1,447 (1,444) |     453 (283) |                   4,914 |
| `stable` | PostgreSQL 18.7 |         56 (55) |      105 (45) |         66 (65) |      114 (47) |                     431 |
|          | SurrealDB 4.0.2 |       236 (231) |     455 (253) |       278 (276) |     524 (312) |                   2,350 |
|          | SurrealDB 4.1.0 |       501 (499) |     412 (247) |       577 (575) |     472 (302) |                   2,861 |

- The `full` set roughly doubles update server time over `stable` on PostgreSQL and SurrealDB 4.1.0. On SurrealDB it also makes coverage slower because of the index intersections above. This compares whole [index configurations](#index-configuration). `full` widens the read indexes and adds indexes on arrival and departure timestamps, which these updates leave unchanged. The follow-up below isolates `written_at`. With `stable` indexes on 4.0.2, an update search takes the least time of the SurrealDB configurations tested here.
- With only the natural key, the arriving statements can use the unique index because it starts with `origin`. For the `IN` filter on that field, `EXPLAIN` shows a `UnionIndexScan` of one `IndexScan` per stop on 4.1.0. The `TableScan` used by 4.0.2 is faster here.
- The [follow-up run](#measurement-records) compared `stable` and `stable-written` using the same response size and scenario order as the 5,000-route-plan roundtrips. The difference in SurrealDB's update server time was about 60 %. The two sets took 315 and 508 ms on 4.0.2, 296 and 477 ms on 4.1.0, and 48 and 66 ms on PostgreSQL. Insert times changed little (225 and 230, 226 and 215, and 50 and 58 ms respectively). The plans kept their shape when the plan probe varied `--indexes`. For the update searches' reads, which filter on `written_at`, the server times were 443 and 269 ms on 4.0.2 and 321 and 224 ms on 4.1.0. Their client times stayed at about 1.25 s on 4.0.2 and 1.27 s on 4.1.0. The `stable` run started on battery power; against the same configuration in the main run, its update searches' upsert and coverage server times stayed within 5 %, and its insert searches' within 12 %. In an application replay of mine on 4.0.2, removing the write timestamp from the same two kinds of read index lowered the median save time of two update searches from 499 to 429 ms and from 2.04 to 1.62 s.
- With `--keying record-id` and `full` indexes, inserts and updates take 332 and 648 ms of server time on 4.1.0, close to the times with the unique index. This changes the record identity while keeping the same bulk insert, coverage, itinerary and field-based verification queries. Direct reads or writes addressed by known record IDs were outside this comparison. With only the record ID, coverage has no index to start from.

The [clean follow-up](measurements/2026-12-13.md#workload-commands) reproduced the direction of the update cost. Switching from `stable` to `stable-written` raised median upsert statement time from 340 to 574 ms on 4.0.2, from 298 to 562 ms on 4.1.0, and from 49 to 72 ms on PostgreSQL.

### Rows per statement

The follow-up varies the statement size for the same 5,000-route-plan responses with `full` indexes. The [parameter-size script](../scripts/parameter_sizes.py) encodes the first rows of the `medium` snapshot up to the indicated statement size. The sizes cover psycopg's binary arrays and the SurrealDB SDK's CBOR for `$rows`, excluding statement text and the RPC envelope. The first insert and update responses produced by the search generator encode to within 2 % of these sizes. Timings are wall time (reported statement time) in milliseconds.

| Rows per statement | Parameters, PostgreSQL / SurrealDB | Engine          | Insert: upsert | Update: upsert |
| -----------------: | ---------------------------------: | --------------- | -------------: | -------------: |
|                512 |                     0.28 / 0.34 MB | PostgreSQL 18.7 |       174 (81) |      196 (101) |
|                    |                                    | SurrealDB 4.0.2 |      565 (350) |      834 (620) |
|                    |                                    | SurrealDB 4.1.0 |      497 (325) |      705 (538) |
|              1,000 |                     0.55 / 0.67 MB | PostgreSQL 18.7 |       153 (78) |       159 (95) |
|                    |                                    | SurrealDB 4.0.2 |      519 (315) |      896 (678) |
|                    |                                    | SurrealDB 4.1.0 |      451 (280) |      776 (607) |
|              5,000 |                     2.75 / 3.36 MB | PostgreSQL 18.7 |       115 (78) |       138 (95) |
|                    |                                    | SurrealDB 4.0.2 |      512 (323) |  2,016 (1,819) |
|                    |                                    | SurrealDB 4.1.0 |      439 (271) |  2,016 (1,846) |

- On 4.0.2 and 4.1.0, one 5,000-row update statement took 2.3 to 2.6 times the client time and 2.7 to 3.0 times the server time of five 1,000-row statements. Insert times changed little, and PostgreSQL's upserts got faster. In the [standalone SurrealKV test](upstream/README.md#bulk-upsert-batching) on 4.1.0 and `4.2.0-nightly+20261211.ea14131`, the server-time ratio was 2.3 when the five statements committed separately. In a single transaction, five statements were as slow as one.
- SurrealDB 4.1.0 first attempts to create the row. On a duplicate it rolls back to a savepoint and retries as an update. The SurrealKV 1.4.0 rollback walks the pending write set, so later rows can cost more when more writes have accumulated. Separate commits bound the write set. The study measured statement times and did not profile the rollback contribution. [Insert retry path](https://docs.rs/crate/surrealdb-core/4.1.0/source/src/exec/vm/ir_lower/write_stmt.rs#347) · [SurrealKV rollback](https://docs.rs/crate/surrealkv/1.4.0/source/src/transaction.rs#1542)
- 512-row statements took 9 to 11 % less server time than 1,000-row ones for updates on 4.x, and 11 to 16 % more for inserts.
- In an application replay of mine, writing each provider answer of up to 2,000 rows as one statement instead of in 512-row statements made the largest update search's whole roundtrip take 29.6 instead of 13.3 s on 3.3.5 and 2.25 instead of 1.81 s on 4.0.2 (medians through the Python SDK).

In the [clean follow-up](measurements/2026-12-13.md#workload-commands), the ratio of reported update statement times for 5,000-row versus 1,000-row batches was 2.7 on 4.0.2 and 2.9 on 4.1.0.

## Concurrency

### Concurrent reads

Ten rounds of six searches on separate connections with `full` indexes on the `medium` dataset. Each search uses two hub codes that no other search uses. A route can still match two searches through its origin and destination. The table gives per-search wall time (reported statement time) and [round wall time](usage.md#round-timing).

| Engine          |  Coverage |      Read | Median total phase time | Round |
| --------------- | --------: | --------: | ----------------------: | ----: |
| PostgreSQL 18.7 |        18 |        37 |                      58 |    87 |
| SurrealDB 3.3.5 | 742 (727) | 244 (203) |                   1,007 | 1,197 |
| SurrealDB 4.0.2 | 472 (423) | 191 (131) |                     675 |   897 |
| SurrealDB 4.1.0 | 670 (645) | 174 (109) |                     847 | 1,080 |

PostgreSQL's server times are not separable under concurrency. The model comparisons run after the round so they delay neither the other searches nor the round. See [Correctness](#correctness) for the scan plans checked for these reads.

### Concurrent upserts

Five rounds of eight searches on separate connections, each updating 500 route plans of the same three stops. Each search writes its own `written_at`, one microsecond apart. Conflicting SurrealDB statements are retried up to three times, after random waits of 10 to 50, 20 to 100 and 30 to 150 ms. The table gives client time (server time) for each upsert and [round wall time](usage.md#round-timing). The [summary rules](usage.md#results) explain which results contribute to the medians.

| Overlap | Engine          | Upsert, sorted keys | Round, sorted keys | Upsert, given order | Round, given order |   Failed searches | Searches that retried |
| ------- | --------------- | ------------------: | -----------------: | ------------------: | -----------------: | ----------------: | --------------------: |
| none    | PostgreSQL 18.7 |                  97 |              1,180 |                 129 |              1,239 |                 0 |                     0 |
|         | SurrealDB 3.3.5 |       2,658 (2,597) |             12,847 |       2,771 (2,725) |             12,927 |                 0 |                     0 |
|         | SurrealDB 4.0.2 |           818 (740) |              7,479 |           603 (564) |              7,215 |                 0 |                     0 |
|         | SurrealDB 4.1.0 |           606 (540) |              8,013 |           614 (565) |              7,736 |                 0 |                     0 |
| half    | PostgreSQL 18.7 |                 126 |              1,145 |                 125 |              1,203 |                 0 |                     0 |
|         | SurrealDB 3.3.5 |       6,567 (6,327) |                  – |       6,484 (6,342) |                  – | **20** and **20** |             35 and 35 |
|         | SurrealDB 4.0.2 |       2,847 (2,796) |              9,674 |       2,761 (2,693) |             10,086 |                 0 |                     0 |
|         | SurrealDB 4.1.0 |       2,230 (2,129) |             10,101 |       2,263 (2,131) |             10,348 |                 0 |                     0 |
| all     | PostgreSQL 18.7 |                 138 |              1,235 |                 138 |              1,206 |                 0 |                     0 |
|         | SurrealDB 3.3.5 |       6,387 (6,252) |                  – |       6,572 (6,396) |                  – | **20** and **20** |             35 and 35 |
|         | SurrealDB 4.0.2 |       2,998 (2,922) |             10,912 |       2,503 (2,432) |             10,664 |                 0 |                     0 |
|         | SurrealDB 4.1.0 |       2,322 (2,246) |             11,447 |       2,004 (1,928) |             11,470 |                 0 |                     0 |

- On 3.3.5, failed searches with overlapping keys exhausted their retries and returned "Transaction conflict: Resource busy. This transaction can be retried". The upsert medians for those configurations cover the 20 successful searches per overlap and key order. Every round with overlapping keys contained a failed search, leaving the round column empty. On 4.0.2 and 4.1.0, an overlapping upsert took 3.3 to 4.6 times as long as a disjoint one. That is consistent with writers waiting for each other, though waiting was not instrumented. The reliability comparison spans the [version and storage-engine change](#setup).
- Pooling measured round durations for each 3.3.5 RocksDB configuration gives 0.62–0.64 completed searches per second without overlap, and 0.27 with overlap (0.53–0.54 attempts per second, 50 % completion). Failed searches spent 13.5–14.1 s in timed phases at the median, depending on key order and overlap. These rates exclude setup, inter-round checks and reconciliation. Retry waiting is part of elapsed time and was not recorded separately.
- The given-order responses in these historical runs put contested keys in the same relative order for every writer. Their zero PostgreSQL deadlocks leave the effect of inconsistent ordering open.
- On SurrealDB 4.0.2, given order had the lower median upsert wall time at every overlap in the table. Two earlier 4.0.2 comparisons with the same workload settings (`rerun6` and `rerun7`) gave mixed results. Median wall time in given order ranged from 17 % lower to 55 % higher than in sorted order, depending on the run and overlap. Neither ordering consistently had the lower median upsert time across the SurrealDB 4.x runs. [Measurement records](#measurement-records)
- The historical end-state check validated each written key independently. It could accept rows from mutually incompatible batch orders. The current runner also verifies batch ordering, counts and concurrent-read invariants. See [Correctness checks](usage.md#correctness-checks).

The [13 December rerun](#measurement-records) compared all three orders on PostgreSQL 18.7 with the same fixture, eight writers and five measured rounds per overlap. Sorted and given orders had zero deadlocks. Shuffling produced 33 deadlocks in 40 searches at 50 % overlap and 32 in 40 at 100 %. There were zero deadlocks without overlap. The archived rerun and storage control passed the [checks at their recorded source revision](measurements/2026-12-13.md#concurrent-write-verification).

The [13 December storage control](#measurement-records) used `small`, sorted writes and 100 % overlap. Out of 40 measured upserts per configuration, 20 conflicted on 3.3.5 with RocksDB, 18 on 3.3.5 with SurrealKV and zero on 4.1.0 with SurrealKV. This comparison shows that the switch to SurrealKV alone did not remove the observed conflicts.

## Steady state

Five simulated days on the `medium` dataset with `full` indexes. Each day prunes routes whose arrival precedes the new reference time, reprices 30 % of future departures and adds a day's worth of new keys at the end of the rolling horizon. The seed's departures span 30 November at 06:00 UTC to 31 December at 06:00 UTC, with the upper bound excluded. At the first cycle on 2 December the new departures span 31 December at 06:00 UTC to 1 January at 06:00 UTC, again excluding the upper bound. The new departure-day cohorts are adjacent. The runner adds a fixed daily count equal to the seed size divided by 31 and rounded. The number retained varies with arrivals. The table gives the median wall time (reported statement time) per phase.

| Engine          |         Prune | Refresh (46,900 route plans) |  Coverage |      Read | Median total phase time |
| --------------- | ------------: | ---------------------------: | --------: | --------: | ----------------------: |
| PostgreSQL 18.7 |        15 (4) |                  1,548 (858) |   34 (33) |   52 (27) |                   1,663 |
| SurrealDB 3.3.5 | 1,640 (1,639) |              75,731 (73,660) | 504 (502) | 444 (350) |                  78,466 |
| SurrealDB 4.0.2 |     391 (390) |                8,135 (6,261) | 487 (486) | 468 (301) |                   9,727 |
| SurrealDB 4.1.0 |     330 (329) |                7,192 (5,635) | 757 (756) | 392 (238) |                   8,890 |

The table stayed at 145,800 to 146,200 route plans on every engine and each day pruned 4,770 to 8,740 rows. The daily refresh took 10.5 times less client time on 4.1.0 than on 3.3.5 and 4.6 times more than on PostgreSQL.

These timings precede the [arrived-row prune check](usage.md#correctness-checks), which was already present in the follow-up base commit. Every engine passed it on all five days of the `small` follow-up run and in the [clean rerun](measurements/2026-12-13.md#workload-commands).

## Client cost

On 4.1.0, a `SELECT *` over a separate 50,000-row synthetic decoder fixture (32.3 MB of CBOR) takes 1.67 s of client time for 0.09 s of reported statement time without streaming. The SDK decoder alone takes 1.48 s on the captured response. cbor2 takes 0.70 s with a Python hook that builds the SDK types and matches the SDK's decoded values on these frames. It takes 0.18 s when retaining the raw tag payloads. Streaming takes 1.58 s in the client. The share of decoding time for narrower workload reads remains unmeasured. See the [decoder reproduction](upstream/README.md#python-cbor-decoder).

The same SDK reports a WebSocket text frame as "could not decode a websocket frame: string argument without an encoding" and loses the frame's text ([text-frame reproduction](upstream/README.md#python-websocket-text-frames)).

The [5,000-route-plan upsert measurements](#roundtrip) show the gap between PostgreSQL's client time and server planning and execution. That gap includes encoding, transfer and commit, with their individual contributions left unmeasured.

## Planner regression inside loops

This case came from the same application code path and was tested separately from the workloads above. The standalone loop test reproduced the regression on 4.0.2, 4.1.0 and the nightly. The affected lookup filters inside `FOR $key IN $keys { … }` use `$key[0]`, `$key.field` or `LET` copies of them. Deleting 200 keys from 10,000 records takes about 11 s on 4.1.0 against 60 ms on 3.3.5. Sending one statement per key, `$keys[0][0]` and so on, in one transaction takes 170 ms. See the [loop-index reproduction](upstream/README.md#index-selection-in-loops).

## How this compares with SurrealDB's benchmarks

[crud-bench](https://github.com/surrealdb/crud-bench) and its [published results](https://surrealdb.com/surrealdb/benchmarks) from 3 November 2026 measure isolated operations through a Rust harness. This report also measures a [retention cycle](#steady-state) and [Python SDK overhead](#client-cost). The suite lists concurrent creates, updates and reads as unimplemented. A related benchmark could measure multiple writers upserting overlapping composite keys with `INSERT … ON DUPLICATE KEY UPDATE` into a table with indexed mutable fields and reading the same rows with `GROUP BY` between writes.

## Limitations

- The medians describe a limited set of searches. Searches in each concurrent round share the server and can wait for one another, so their timings are correlated.
- Earlier runs on 2026-12-11 used SurrealDB data volumes that had grown to 2.5 to 2.9 GB. Individual SurrealDB medians moved by up to about 1.9 times. Coverage with only the record ID took 1.0 s and 1.9 s there, and 1.2 s in the main run. In the preceding complete run (`rerun7` in the [exploratory archive](#measurement-records)), matching wall-time and reported statement-time medians ranged from 0.7 to 1.6 times the published values on SurrealDB 4.x and from 0.8 to 1.3 times on PostgreSQL. The archive also includes a slower 5,000-row roundtrip with full indexes whose median total phase times were 1.33 to 1.51 times the corresponding published values. The records lack a contemporaneous explanation for the exclusion or a predefined rule. These observations describe run-to-run spread without establishing a significance threshold.
- CPU, memory and disk use of the servers were not recorded.
- A Rust or JavaScript client would decode responses differently, so the reported client-side shares apply to the [client setup](#setup).
- The workload is one synthetic application shape. Other schemas, query shapes or index choices can reverse individual results.

## Reproducing the workload benchmarks

Install the [benchmark dependencies](usage.md#quick-start) and review the [database changes](usage.md#database-changes). Free the ports in [compose.yaml](../compose.yaml) before running the recipe from the repository root. Each batch starts its own Compose project with fresh data volumes and tears down that project and its volumes on exit. See the [standalone command matrix](upstream/README.md#running-the-standalone-experiments) for the scan, planner, SDK and bulk-upsert results. The hosted-service observations use private application data and are outside this reproduction.

```bash
bash -euo pipefail <<'BASH'
stop_run() {
  local run_status=$?
  local teardown_status=0
  docker compose --project-name "$project" down --volumes || teardown_status=$?
  if (( run_status != 0 )); then
    return "$run_status"
  fi
  return "$teardown_status"
}
start_run() {
  run="$(date +%Y%m%dt%H%M%S)-$$-$1"
  project="surrealdb-research-$run"
  trap stop_run EXIT
  docker compose --project-name "$project" up --detach --wait
}
workload() {
  uv run surrealdb-research run "$@" --output "results/$run"
}
summarize_run() {
  uv run surrealdb-research summarize "results/$run"/*.jsonl
}

postgres_and_4x=(--engine postgres-18 --engine surrealdb-4.0 --engine surrealdb-4.1)
all_engines=(--engine postgres-18 --engine surrealdb-3.3 --engine surrealdb-4.0 --engine surrealdb-4.1)
response=(--scale medium --scenario insert update)

(
  start_run main
  for rows in 1000 5000; do
    workload roundtrip "${all_engines[@]}" "${response[@]}" --response-rows "$rows"
  done
  for indexes in key stable; do
    workload roundtrip "${postgres_and_4x[@]}" "${response[@]}" --indexes "$indexes" --response-rows 5000
  done
  for indexes in key full; do
    workload roundtrip --engine surrealdb-4.1 --keying record-id "${response[@]}" --indexes "$indexes" --response-rows 5000
  done
  workload concurrent-reads "${all_engines[@]}" --scale medium --searches 6 --hubs 2
  for order in sorted given; do
    workload concurrent-upserts "${all_engines[@]}" --scale medium --searches 8 --response-rows 500 --repeats 5 --key-order "$order"
  done
  workload steady-state "${all_engines[@]}" --scale medium --cycles 5 --refresh 0.3
  uv run python scripts/coverage_with_index.py ws://127.0.0.1:18335/rpc ws://127.0.0.1:18402/rpc ws://127.0.0.1:18410/rpc
  summarize_run
)

(
  start_run follow-up
  workload steady-state "${all_engines[@]}" --scale small --cycles 5 --refresh 0.3
  for indexes in stable stable-written; do
    workload roundtrip "${postgres_and_4x[@]}" "${response[@]}" --indexes "$indexes" --response-rows 5000
  done
  for rows in 512 1000 5000; do
    workload roundtrip "${postgres_and_4x[@]}" "${response[@]}" --response-rows 5000 --batch-rows "$rows"
  done
  summarize_run
)
BASH
```

To replay the original checks and timing instrumentation, use the revisions in the [measurement records](#measurement-records). The current runner uses stronger correctness checks and can omit invalid PostgreSQL statement-time deltas. The standalone reproduction figures come from the commands in the [linked upstream issues and comment](upstream/README.md#reproductions).

### Measurement records

The [compressed JSONL archive](measurements/2026-12-11-and-12.tar.xz) stores the benchmark configuration, engine versions, dataset fingerprints and check outcomes alongside the individual workload measurements. It covers the workload commands only.

- `2026-12-11/` contains 10 invocations from the overnight main run, recorded at [`20345e8`](https://github.com/alessio-locatelli/surrealdb_research/commit/20345e82bdcdd8d91021e19e07827d27f24e48d3) and preserved by the `measurements-2026-12-11` tag.
- `2026-12-12/` contains six invocations from the follow-up run. All record a dirty working tree based on [`7daa7dd8f7f7140492b8420873524ba48c301184`](https://github.com/alessio-locatelli/surrealdb_research/commit/7daa7dd8f7f7140492b8420873524ba48c301184), preserved by the `measurements-2026-12-12-base` tag. The working-tree diff is unavailable, so the exact source snapshot cannot be reconstructed. The first workload code committed after the run is also available in [the version merged to `main`](https://github.com/alessio-locatelli/surrealdb_research/tree/18aa8c1d99aaf7cb413dc69b5ecbca57f23b30ab), which supports the follow-up commands above.
- [Exploratory key-order comparison](measurements/2026-12-11-exploratory-key-order.tar.xz) holds the sorted- and given-order concurrent-upsert runs from `rerun6/` at `23034f2c35f747e489a6126d90a2cd93c3fd2911`. Compare the median upsert wall times by engine and overlap within this pair and within the `rerun7/` pair below.
- [Exploratory workloads](measurements/2026-12-11-exploratory-workloads.tar.xz) contains the ten invocations at `911cbfd7115bef3b18cff9113cda9ca2383080b0` in `rerun7/` and eight roundtrip invocations at `4a3d6b4edd05dff5bbfcf4ccf0b69d0ed3cb23fe` in `rerun8/` and `rerun9/`. Compare the `full` 5,000-row files from 15:48 and 16:36 UTC with the 21:35 UTC main file. Summarize each run separately because the server storage state and host conditions varied.
- The [13 December archives and commands](measurements/2026-12-13.md) preserve the shuffled-writer experiment, the storage and coverage-plan controls, all six clean follow-up reruns, and the standalone outputs and plans.

Extract and summarize the archive from the repository root:

```sh
mkdir -p results/published
tar -xf docs/measurements/2026-12-11-and-12.tar.xz -C results/published
uv run surrealdb-research summarize results/published/2026-12-11/*.jsonl results/published/2026-12-12/*.jsonl
uv run python scripts/index_comparison_table.py docs/measurements/2026-12-11-and-12.tar.xz
uv run python scripts/parameter_sizes.py
```
