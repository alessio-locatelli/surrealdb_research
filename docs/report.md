# PostgreSQL and SurrealDB under an application-style route-planning workload

## Question

How do PostgreSQL and SurrealDB behave when an application does more than single-record CRUD: aggregate what it already stores, write a provider's answer as a bulk upsert by a composite natural key, aggregate again and read the rows back, with several such searches at once and a daily retention cycle? Where does the time go: the server, the client library or the plan? And which of the differences are defects that SurrealDB could fix?

The measurements in this repository are local. My experience with hosted services, in [Background](#background-my-experience-with-hosted-services), cannot be reproduced here. The report does not claim that either engine is faster in general.

## Background: my experience with hosted services

Before this repository existed, I ran a workload of this shape (aggregate, bulk upsert by a composite key, aggregate again, read back) in production on a paid, dedicated Surreal Cloud instance with SurrealDB 3.3, and replayed its database steps on Neon's free tier with PostgreSQL 18, in November and December 2026. This is personal experience from an application whose data and code are not public, not a controlled comparison, so it cannot be reproduced from this repository.

|                          | Paid, dedicated Surreal Cloud, SurrealDB 3.3  | Neon free tier, PostgreSQL 18                                    |
| ------------------------ | --------------------------------------------- | ---------------------------------------------------------------- |
| How I measured it        | The application's tracing spans in production | A replay of the same database steps with the application's data  |
| Client                   | The application, about 25 ms per small query  | My workstation, about 45 ms per small query                      |
| Table                    | Roughly 800,000 rows                          | Roughly 300,000 rows                                             |
| One request's upserts    | About 5 to 6 s for a few thousand rows        | 35 to 80 ms of server time for 2,000 to 4,000 rows               |
| One request's whole work | –                                             | 1.3 to 1.5 s, with the aggregates, the read and every round trip |

- **The client's network latency does not explain the gap.** A small query from my replay took about twice as long as one from the application (about 45 against 25 ms), so a client with the application's latency would only shorten Neon's round trips. Nearly all of Neon's 1.3 to 1.5 s was round trips, transfer and client work.
- **The application's own data-access layer does not explain it either.** On local servers with the replay's data, that layer was no slower than calling the SurrealDB SDK directly.
- **Local servers point the same way.** With the replay's data loaded into both engines on identical local servers, one request's database work took about 60 ms on PostgreSQL and 1.1 to 1.3 s on SurrealDB 3.3.5, and this repository's roundtrips show the same direction ([Roundtrip](#roundtrip)).
- **The comparison has limits.** The replay's table was a smaller set of the application's data; the production table was larger, which can slow upserts on any engine and may favour Neon by an amount I did not measure. The two sides were measured differently, a tracing span against a replay's server and whole-request times, so the table shows magnitudes, not a ratio. And production had not moved to SurrealDB 4.x, which performs bulk updates 11 to 14 times faster than 3.3.5 in this repository; how much of the gap 4.x closes on Surreal Cloud I have not measured.

So far, I am happier with Neon for this kind of workload: its free tier did a whole request's database work in less time than the paid, dedicated SurrealDB instance spent on the upserts alone. If I am missing a setting, a plan or a usage pattern that changes this picture, I would welcome the feedback. This experience is what motivated the controlled, reproducible measurements below.

## Setup

All measurements are from 2026-12-11, on one workstation (8-thread AMD Ryzen 3 210, Linux 7.3, Podman 6.2.1), with the client on the same machine:

| Server          | Image ([compose.yaml](../compose.yaml)) | Storage and durability                                    |
| --------------- | --------------------------------------- | --------------------------------------------------------- |
| PostgreSQL 18.7 | `postgres:18.7-trixie`                  | `fsync=on`, `synchronous_commit=on`, `shared_buffers=2GB` |
| SurrealDB 3.3.5 | `surrealdb:v3.3.5`                      | RocksDB, `sync=every`                                     |
| SurrealDB 4.0.2 | `surrealdb:v4.0.2`                      | SurrealKV, `sync=every`                                   |
| SurrealDB 4.1.0 | `surrealdb:v4.1.0`                      | SurrealKV, `sync=every`                                   |

Each server ran alone on 2 CPUs and 8 GiB; the others were idle. SurrealDB 4.x opens `rocksdb:` paths with SurrealKV, so 3.3.5 against 4.x compares a version and a storage engine together, not either one alone.

The client is Python 3.15.2 with psycopg 3.3.9 (binary arrays and pipelined reads) and the SurrealDB Python SDK 3.0.0 over WebSocket (CBOR, query streaming on). Data comes from the generator in [`dataset.py`](../src/surrealdb_research/dataset.py) with seed 20261201: 120 stops of uneven density in 30 regions, route plans with a six-field natural key, 21 fields per record and a link of 110 to 630 characters. The `medium` scale holds 150,000 route plans (fingerprint `9b0bc1b8804e171e`).

A search uses the three busiest stops (`--hubs 3`) unless stated otherwise. Its coverage aggregate runs six `GROUP BY day` statements (departing and arriving per stop, on its corridors to the 115 stops of other regions, fresh rows, the next 30 days and a price cap); its upsert writes one autocommitted statement per 1,000 rows, in natural-key order on every engine; its read returns the three stops' itineraries, 11 fields of every fresh route plan (about 7,400 rows). Index sets are the same on every engine:

- `key`: only the natural key (PostgreSQL primary key, SurrealDB unique index);
- `stable`: plus `(origin, departing)` and `(destination, arriving)`;
- `full`: plus `(origin, departing, written_at)`, `(destination, arriving, written_at)`, `base_price`, `arrive_utc` and `depart_utc`, of which `written_at` and `base_price` change on every update.

Times are medians of 10 searches after one warm-up, in milliseconds. A search's sum of phases adds its phases' client times; it leaves out the checks and the recording between phases, so it is not the end-to-end latency an application would see. "Server" is the planning and execution time that PostgreSQL's `pg_stat_statements` accumulates during a phase, or the sum of the `time` SurrealDB reports for each statement of a phase, failed attempts included; it excludes network transfer and client decoding. The two are measured differently, so server-time ratios between the engines indicate magnitudes rather than equal work. Every aggregate and read was compared with an in-memory model outside the timed interval, and after every upsert each written key had to be stored exactly once with every field as written. The exception is [concurrent upserts](#concurrent-upserts), whose overlapping reads have no single correct answer and were not checked. **Every check of every run below passed**, so the tables compare correct answers only.

## Roundtrip

`full` indexes, 150,000 route plans, client time (server time). Each run measures the `insert` scenario and then the `update` scenario on the same evolving table, with one continuing simulated clock, so the update rows show updates on the table the inserts grew rather than an isolated treatment:

| Response          | Scenario | Engine          |  Coverage |        Upsert | Coverage again |        Read | Sum of phases |
| ----------------- | -------- | --------------- | --------: | ------------: | -------------: | ----------: | ------------: |
| 1,000 route plans | insert   | PostgreSQL 18.7 |   44 (44) |       29 (16) |        46 (46) |     54 (40) |           171 |
|                   |          | SurrealDB 3.3.5 | 494 (492) |     196 (158) |      477 (475) |   405 (325) |         1,569 |
|                   |          | SurrealDB 4.0.2 | 425 (422) |      122 (84) |      427 (425) |   477 (396) |         1,457 |
|                   |          | SurrealDB 4.1.0 | 402 (397) |       91 (59) |      399 (398) |   399 (277) |         1,276 |
|                   | update   | PostgreSQL 18.7 |   47 (46) |       42 (21) |        49 (48) |     71 (48) |           211 |
|                   |          | SurrealDB 3.3.5 | 432 (430) | 1,635 (1,591) |      423 (421) |   466 (347) |         2,981 |
|                   |          | SurrealDB 4.0.2 | 476 (474) |     193 (153) |      482 (480) |   609 (493) |         1,765 |
|                   |          | SurrealDB 4.1.0 | 453 (451) |     158 (124) |      460 (458) |   481 (352) |         1,542 |
| 5,000 route plans | insert   | PostgreSQL 18.7 |   62 (61) |      173 (84) |        64 (62) |    131 (88) |           429 |
|                   |          | SurrealDB 3.3.5 | 568 (566) |   1,020 (807) |      600 (598) |   820 (621) |         3,254 |
|                   |          | SurrealDB 4.0.2 | 660 (658) |     583 (398) |      678 (676) |   980 (783) |         3,032 |
|                   |          | SurrealDB 4.1.0 | 559 (557) |     511 (348) |      576 (574) |   795 (567) |         2,429 |
|                   | update   | PostgreSQL 18.7 |   66 (64) |      194 (94) |        74 (73) |   186 (110) |           518 |
|                   |          | SurrealDB 3.3.5 | 755 (752) | 8,388 (8,185) |      788 (786) | 1,306 (787) |        11,272 |
|                   |          | SurrealDB 4.0.2 | 821 (819) |     921 (728) |      838 (836) | 1,359 (994) |         3,938 |
|                   |          | SurrealDB 4.1.0 | 823 (821) |     766 (599) |      842 (841) | 1,317 (670) |         3,821 |

- **Upserts improved most from 3.3.5 to 4.x**: updating 5,000 route plans takes 0.6 to 0.7 s of server time on 4.x against 8.2 s on 3.3.5, and inserting them 0.3 to 0.4 s against 0.8 s. On 4.1.0 an upsert still takes 3.7 to 6.4 times PostgreSQL's server time.
- **On 4.x, the coverage aggregate takes the largest share of SurrealDB's server time**, at 9 to 13 times PostgreSQL's server time (on 3.3.5, updates take more). Whether 4.1.0's aggregate is slower than 4.0.2's depends on the run: for 1,000-route-plan inserts it took 397 against 422 ms of server time in this run, but 516 against 327 ms and 447 against 360 ms in two earlier runs on the same day. The plans show what the server does: SurrealDB intersects every indexed conjunct, including `base_price <= 400`, which matches most rows, and from 4.1.0 also expands the 115-stop `IN` list into 115 index scans. Reading only the selective index (`WITH INDEX`) returns the same aggregates in 108 ms on 4.1.0 instead of 337 ms, 125 instead of 284 on 4.0.2 and 169 instead of 347 on 3.3.5 (six statements on a freshly loaded `medium` table, median server time of 7 runs, [`coverage_with_index.py`](../scripts/coverage_with_index.py)). [`bitmap_and.py`](../reproductions/bitmap_and.py) reproduces this in isolation; the draft report is [surrealdb-bitmap-and-selectivity.md](upstream/surrealdb-bitmap-and-selectivity.md).
- **Reads spend much of their time in the client.** On 4.1.0 the 5,000-route-plan update's read takes 1,317 ms, 670 ms of it on the server, and with `stable` indexes 1,256 ms, 303 ms of it on the server. For a 50,000-route-plan read, [`sdk_decode.py`](../reproductions/sdk_decode.py) shows that decoding the response with the Python SDK's CBOR decoder takes most of the time that the client adds; see [Client cost](#client-cost).

### Index sets and record ids

5,000-route-plan responses, client time (server time). PostgreSQL's times change little with the index set; SurrealDB's coverage changes most:

| Indexes  | Engine          | Insert: coverage | Insert: upsert | Update: coverage | Update: upsert | Update: sum of phases |
| -------- | --------------- | ---------------: | -------------: | ---------------: | -------------: | --------------------: |
| `key`    | PostgreSQL 18.7 |          61 (60) |        94 (42) |          66 (65) |       104 (41) |                   437 |
|          | SurrealDB 4.0.2 |        901 (899) |      425 (213) |        974 (972) |      518 (313) |                 4,075 |
|          | SurrealDB 4.1.0 |        970 (968) |      387 (218) |    1,468 (1,466) |      460 (292) |                 5,609 |
| `stable` | PostgreSQL 18.7 |          59 (58) |       100 (46) |          67 (66) |       113 (48) |                   429 |
|          | SurrealDB 4.0.2 |        260 (258) |      459 (259) |        282 (280) |      565 (359) |                 2,329 |
|          | SurrealDB 4.1.0 |        510 (508) |      447 (277) |        579 (577) |      479 (311) |                 2,909 |
| `full`   | PostgreSQL 18.7 |          62 (61) |       173 (84) |          66 (64) |       194 (94) |                   518 |
|          | SurrealDB 4.0.2 |        660 (658) |      583 (398) |        821 (819) |      921 (728) |                 3,938 |
|          | SurrealDB 4.1.0 |        559 (557) |      511 (348) |        823 (821) |      766 (599) |                 3,821 |

- Indexing the mutable `written_at` and `base_price` (`full` against `stable`) doubles the server time of SurrealDB's updates (311 to 599 ms on 4.1.0), as it does PostgreSQL's (48 to 94 ms), and makes SurrealDB's coverage slower, not faster, because of the intersections described above. For this workload `stable` is SurrealDB's best index set: 4.0.2 completes an update search in 2.3 s against 3.9 s with `full`.
- With only the natural key, 4.1.0's coverage takes 1.47 s against 0.97 s on 4.0.2 for updates. The unique index starts with `origin`, so the arriving statements' `origin IN [115 stops]` can use it: `EXPLAIN` shows a `UnionIndexScan` of one `IndexScan` per stop on 4.1.0, where 4.0.2 reads the table with a `TableScan`, which is faster here.
- Keying records by the natural key (`--keying record-id`, with no unique index) did not change 4.1.0's upserts much: 363 and 560 ms of server time for inserts and updates with `full` indexes, against 348 and 599 ms with the unique index. With only the record id, the coverage has no index to start from and takes 1.9 to 2.0 s in this run and 1.0 to 1.1 s in an earlier one.

## Concurrency

### Concurrent reads

Six searches at once, each over two different stops, on six connections, `full` indexes, 150,000 route plans, client time (server time) per search, and the wall time of a round of six:

| Engine          |  Coverage |      Read | Sum of phases | Round |
| --------------- | --------: | --------: | ------------: | ----: |
| PostgreSQL 18.7 |        17 |        43 |            66 |    91 |
| SurrealDB 3.3.5 | 724 (704) | 230 (198) |           957 | 1,135 |
| SurrealDB 4.0.2 | 440 (408) | 192 (129) |           622 |   874 |
| SurrealDB 4.1.0 | 650 (624) | 170 (103) |           829 | 1,078 |

All 60 searches per engine returned correct results. These statements run as index scans, not table scans, so they do not exercise the defect described in [Correctness](#correctness). PostgreSQL's server times are not separable under concurrency and are not shown. Each search's answers are compared with the model after the round, so the comparisons delay neither the other searches nor the round.

### Concurrent upserts

Eight searches at once on eight connections, each updating 500 route plans of the same three stops; the responses share none, half or all of their keys, and each search writes its own `written_at`, one microsecond apart. Conflicting SurrealDB statements are retried up to three times, after a random wait of 10 to 50 ms before the second attempt, 20 to 100 ms before the third and 30 to 150 ms before the fourth. Each configuration ran with the upsert keys sorted and in the responses' order. 40 searches per engine, overlap and key order; client time (server time) of each search's upsert, and the wall time of a round of eight searches with their reads. The reads that overlap other writers have no single correct answer, so they are not checked and are left out of the medians; the round times include them, and a round counts as correct when the route plans stored after it are, not because each of its reads was:

| Overlap | Engine          | Upsert, sorted keys | Round, sorted keys | Upsert, given order | Round, given order |   Failed searches | Searches that retried |
| ------- | --------------- | ------------------: | -----------------: | ------------------: | -----------------: | ----------------: | --------------------: |
| none    | PostgreSQL 18.7 |                 106 |              1,124 |                 107 |              1,192 |                 0 |                     0 |
|         | SurrealDB 3.3.5 |       2,606 (2,532) |             12,327 |       2,549 (2,500) |             12,318 |                 0 |                     0 |
|         | SurrealDB 4.0.2 |           595 (524) |              7,230 |           708 (663) |              7,471 |                 0 |                     0 |
|         | SurrealDB 4.1.0 |           519 (480) |              7,757 |           545 (504) |              7,899 |                 0 |                     0 |
| half    | PostgreSQL 18.7 |                 110 |              1,131 |                 125 |              1,181 |                 0 |                     0 |
|         | SurrealDB 3.3.5 |       5,951 (5,693) |                  – |       6,096 (5,958) |                  – | **20** and **20** |             35 and 35 |
|         | SurrealDB 4.0.2 |       2,843 (2,773) |              9,915 |       2,352 (2,187) |              9,735 |                 0 |                     0 |
|         | SurrealDB 4.1.0 |       2,398 (2,304) |             10,538 |       2,145 (2,053) |             10,438 |                 0 |                     0 |
| all     | PostgreSQL 18.7 |                 111 |              1,149 |                 120 |              1,166 |                 0 |                     0 |
|         | SurrealDB 3.3.5 |       6,032 (5,864) |                  – |       6,275 (6,068) |                  – | **20** and **20** |             35 and 35 |
|         | SurrealDB 4.0.2 |       2,170 (2,069) |             10,439 |       2,323 (2,226) |             10,561 |                 0 |                     0 |
|         | SurrealDB 4.1.0 |       2,347 (2,309) |             11,693 |       2,005 (1,950) |             11,554 |                 0 |                     0 |

- On 3.3.5, half of the overlapping searches failed after four attempts with "Transaction conflict: Resource busy. This transaction can be retried", in either key order, and every round with overlapping keys contained a failed search, so it has no round time. 3.3.5's upsert medians cover the 20 searches that succeeded, and their server time includes the failed attempts. On 4.0.2 and 4.1.0 no statement conflicted in these runs, and an overlapping upsert took 3.3 to 4.8 times as long as a disjoint one, which is consistent with writers waiting for each other; the runs did not instrument waiting. This is an improvement in reliability from 3.3.5 to 4.x, which here also changes the storage engine from RocksDB to SurrealKV, and not a defect.
- The key order made no consistent difference on SurrealDB 4.x: the responses' order took −15 to +5 % longer than the sorted one on 4.1.0 and −17 to +19 % on 4.0.2. Two earlier runs of the same workload on the same day gave 4.0.2 differences from −4 to +55 %, so 5 rounds of 8 correlated searches per cell cannot tell the two orders apart. PostgreSQL's upserts took 1 to 14 % longer in the responses' order, without a deadlock.
- On every engine, every written key's stored row equalled, in every field, one of its committed writes, or its original row where none of its writes committed, the aggregate and read after each round matched a model of the state the engine ended in, and the route plans restored after each round equalled the common state. This checks each row on its own: it does not show that the final rows match one serial order of the writers' batches.

## Steady state

Five simulated days on 150,000 route plans, `full` indexes. Each day prunes the route plans that have arrived, reprices 30 % of the route plans departing in the next 30 days and adds a day of new departures, about 46,900 upserted route plans a day, then runs one coverage aggregate and one read. Median of the five days, client time (server time):

| Engine          |         Prune | Refresh (46,900 route plans) |  Coverage |      Read | Sum of phases |
| --------------- | ------------: | ---------------------------: | --------: | --------: | ------------: |
| PostgreSQL 18.7 |        14 (5) |                  1,459 (818) |   46 (44) |   52 (28) |         1,576 |
| SurrealDB 3.3.5 | 1,787 (1,786) |              75,537 (73,554) | 538 (536) | 438 (349) |        78,986 |
| SurrealDB 4.0.2 |     402 (400) |                8,143 (6,329) | 558 (556) | 475 (297) |         9,616 |
| SurrealDB 4.1.0 |     386 (385) |                7,117 (5,545) | 788 (786) | 535 (244) |         8,820 |

The table stayed at 145,800 to 146,200 route plans on every engine, and every day's count, aggregate, read and written rows matched the model. The daily refresh is 11 times faster on 4.1.0 than on 3.3.5 and 4.9 times slower than on PostgreSQL; pruning 4,770 to 8,740 route plans a day costs SurrealDB 4.x 0.4 s and PostgreSQL 14 ms.

## Correctness

Profiling the workload found one silent correctness defect, reproduced in isolation by [`truncated_scan.py`](../reproductions/truncated_scan.py) and [`concurrent_scan.py`](../reproductions/concurrent_scan.py): on SurrealDB 4.0.2, 4.1.0 and `4.2.0-nightly+20261209.b957e6d` with SurrealKV, a `SELECT` that runs as a table scan sometimes returns only part of the table when other table scans run at the same time, with status OK and no error. On 4.1.0, three identical `SELECT VALUE n FROM t` over 2,000 records sent at once on one connection returned 256 records in 92 of 100 rounds. Sequential queries, index scans, the memory engine and 3.3.5 (RocksDB or SurrealKV) were not affected in any run. The draft report is [surrealdb-concurrent-table-scan.md](upstream/surrealdb-concurrent-table-scan.md).

The concurrent workloads in this report did not hit the defect: with `full` indexes, `EXPLAIN` shows bitmap index scans and no `TableScan` for every coverage and itinerary statement on 3.3.5, 4.0.2 and 4.1.0 ([`explain_plans.py`](../scripts/explain_plans.py)), and their upserts insert through the unique index. The configurations that scan the table, with only the natural key or the record id, ran one search at a time. An application that runs concurrent table scans on SurrealKV with 4.1.0 or the 4.2 nightly, or with wider records on 4.0.2, should check their results or avoid that plan until this is fixed.

## Client cost

Reading 50,000 route plans (32.3 MB of CBOR) through the Python SDK 3.0.0 from 4.1.0 without streaming takes 1.65 s of client time for 0.09 s of server time, and decoding the captured response again with the SDK's decoder alone takes 1.44 s ([`sdk_decode.py`](../reproductions/sdk_decode.py)). cbor2's compiled decoder, with a Python hook that builds the same SDK types, produces an equal result in 0.71 s, and in 0.18 s without building them. With streaming, the client time is 1.58 s. For this 50,000-route-plan `SELECT *`, the SDK's decoder is therefore a larger cost than the server; the workload's narrower reads were not profiled, so their decoder share is not known; the draft report is [surrealdb-py-decode-performance.md](upstream/surrealdb-py-decode-performance.md).

The same SDK reports a WebSocket text frame, such as a gateway's size-limit refusal, as "could not decode a websocket frame: string argument without an encoding" and loses the frame's text ([`text_error_frame.py`](../reproductions/text_error_frame.py), [draft](upstream/surrealdb-py-text-frame.md)).

PostgreSQL's client cost is smaller but not negligible: a 5,000-route-plan upsert takes 170 to 195 ms in the client against 84 to 94 ms of planning and execution on the server. The residual, which this report does not break down, includes encoding, transfer and commit.

## Planner regression inside loops

Not part of the workloads above, but found in the same code path: on 4.0.2, 4.1.0 and the nightly, a statement inside `FOR $key IN $keys { … }` that filters by `$key[0]`, `$key.field` or `LET` copies of them reads the whole table instead of the composite unique index that 3.3.5 used. Deleting 200 keys from 10,000 records takes about 12 s on 4.1.0 against 72 ms on 3.3.5; sending one statement per key, `$keys[0][0]` and so on, in one transaction takes 183 ms ([`loop_index.py`](../reproductions/loop_index.py)). The behaviour belongs to <https://github.com/surrealdb/surrealdb/issues/7663>, which <https://github.com/surrealdb/surrealdb/pull/7689> proposes to fix; the draft comment is [surrealdb-for-loop-index-comment.md](upstream/surrealdb-for-loop-index-comment.md).

## How this compares with SurrealDB's benchmarks

[crud-bench](https://github.com/surrealdb/crud-bench) and its published results (<https://surrealdb.com/surrealdb/benchmarks>, last run 3 November 2026) measure isolated operations through a Rust harness. This report measures application-level sequences instead: upserts by a composite natural key into a table whose mutable fields are indexed, interleaved with aggregates over the same rows; overlapping writers; a retention cycle; and the Python SDK's overhead. crud-bench lists concurrent create/update/read workloads as not implemented yet.

## Conclusions

- **Concurrent table scans on SurrealKV can silently return too few rows** on every 4.x release tested ([Correctness](#correctness)). Of all findings, this one most needs an investigation.
- **On 4.x, the coverage aggregate takes the largest share of SurrealDB's server time, and at least half of it comes from the plan.** The aggregate intersects non-selective indexes, and from 4.1.0 plans a long non-selective `IN` list as one index scan per value; reading only the selective index halves its server time or better ([Roundtrip](#roundtrip)). Inside `FOR`, 4.x reads the whole table for lookups such as `$key[0]` ([Planner regression inside loops](#planner-regression-inside-loops)).
- **The Python SDK's decoder dominates the client time of a large read**, and a compiled decoder that builds the same types needs half the time ([Client cost](#client-cost)).
- **4.x is a large improvement over 3.3.5 for this workload**, and overlapping upserts no longer fail, but PostgreSQL 18.7 still completes a search 6 to 8 times faster. For a 5,000-route-plan update on 4.1.0, the two aggregates account for about half of that gap, the read for a third and the upsert for the rest.
- **My hosted experience points the same way**, though it was not a controlled comparison: Neon's free tier did a whole request's database work in 1.3 to 1.5 s, while a paid, dedicated Surreal Cloud instance on SurrealDB 3.3 spent about 5 to 6 s on the same request's upserts ([Background](#background-my-experience-with-hosted-services)).

## Limitations

- One workstation, one client process on the same machine, 10 searches per cell (40 for concurrency); the medians are indicative. Their dispersion is in the raw results, which are not published. Percentiles need at least 20 samples and are not shown.
- Repeated runs on the same day moved individual SurrealDB medians by up to about 1.9 times (for example, the coverage with only the record id took 1.0 s in one run and 1.9 s in another), while PostgreSQL's stayed within about 20 %. The SurrealDB data volumes were reused across runs and had grown to 2.5 to 2.9 GB, and a run in which every engine, PostgreSQL included, was about 1.5 times slower was discarded. Differences of less than about two times between SurrealDB versions are therefore not established by one run.
- The searches of one concurrent round share the server and wait for one another, so the 40 searches of a concurrency cell are 5 correlated groups of 8, not 40 independent samples. CPU, memory and disk use of the servers were not recorded.
- This repository measured no hosted service. The hosted experience in [Background](#background-my-experience-with-hosted-services) compares SurrealDB 3.3 on Surreal Cloud with PostgreSQL 18 on Neon and cannot be reproduced here; SurrealDB 4.x on Surreal Cloud and SurrealDB Earth's request-unit metering are not covered.
- The SurrealDB client is the Python SDK. A Rust or JavaScript client would decode responses differently, so the client-side shares above do not transfer to them.
- The workload is one synthetic application shape. Other schemas, query shapes or index choices can reverse individual results.

## Reproduction

```sh
docker compose up --detach --wait
uv sync
E="--engine postgres-18 --engine surrealdb-3.3 --engine surrealdb-4.0 --engine surrealdb-4.1"
for rows in 1000 5000; do
  uv run surrealdb-research run roundtrip $=E --scale medium --scenario insert update --response-rows $rows
done
for indexes in key stable; do
  uv run surrealdb-research run roundtrip --engine postgres-18 --engine surrealdb-4.0 --engine surrealdb-4.1 \
    --scale medium --indexes $indexes --scenario insert update --response-rows 5000
done
for indexes in key full; do
  uv run surrealdb-research run roundtrip --engine surrealdb-4.1 --keying record-id \
    --scale medium --indexes $indexes --scenario insert update --response-rows 5000
done
uv run surrealdb-research run concurrent-reads $=E --scale medium --searches 6 --hubs 2
for order in sorted given; do
  uv run surrealdb-research run concurrent-upserts $=E --scale medium --searches 8 --response-rows 500 --repeats 5 \
    --key-order $order
done
uv run surrealdb-research run steady-state $=E --scale medium --cycles 5 --refresh 0.3
uv run surrealdb-research summarize results/*.jsonl
```

`$=E` splits the engine list in Zsh; use `$E` in Bash. `uv run python scripts/coverage_with_index.py ws://127.0.0.1:18335/rpc ws://127.0.0.1:18402/rpc ws://127.0.0.1:18410/rpc` measures the `WITH INDEX` comparison in [Roundtrip](#roundtrip), and the reproduction figures come from the commands in each draft report. The roundtrip figures come from evening runs on 2026-12-11 with the code in this version of the repository. The other figures come from an afternoon run on the same day, whose code lacked only changes that do not alter the measured statements or what their timers enclose: the scenario clock that now continues from `insert` to `update`, the row-count check after each search, stopping a run when a sequential search fails or answers wrongly, and the reporting changes. The bitmap plans quoted in the draft reports come from the CI runs of the same scripts.
