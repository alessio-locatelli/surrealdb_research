# PostgreSQL and SurrealDB under an application-style route-planning workload

## Question

How do PostgreSQL and SurrealDB behave when an application does more than single-record CRUD: aggregate what it already stores, write a provider's answer as a bulk upsert by a composite natural key, aggregate again and read the rows back, with several such searches at once and a daily retention cycle? Where does the time go: the server, the client library or the plan? And which of the differences are defects that SurrealDB could fix?

The measurements in this repository are local. My experience with hosted services, in [Background](#background-my-experience-with-hosted-services), cannot be reproduced here. The report does not claim that either engine is faster in general.

## Conclusions

- **Concurrent table scans on SurrealKV can silently return too few rows** on every 4.x release tested ([Correctness](#correctness)). Of all findings, this one most needs an investigation.
- **On 4.x, the coverage aggregate takes the largest share of SurrealDB's server time, and at least half of it comes from the plan.** The aggregate intersects non-selective indexes, and from 4.1.0 plans a long non-selective `IN` list as one index scan per value; reading only the selective index halves its server time or better ([Roundtrip](#roundtrip)). Inside `FOR`, 4.x reads the whole table for lookups such as `$key[0]` ([Planner regression inside loops](#planner-regression-inside-loops)).
- **The Python SDK's decoder dominates the client time of a large read**, and a compiled decoder that builds the same types needs half the time ([Client cost](#client-cost)).
- **4.x is a large improvement over 3.3.5 for this workload**, and overlapping upserts no longer fail, but PostgreSQL 18.7 still completes a search 6 to 7 times faster. For a 5,000-route-plan update on 4.1.0, the two aggregates account for about half of that gap, the read for a third and the upsert for the rest.
- **My hosted experience points the same way**, though it was not a controlled comparison: Neon's free tier did a whole replayed request's database work in 1.3 to 1.5 s, while a paid, dedicated Surreal Cloud instance on SurrealDB 3.3 spent about 5 to 6 s on the upserts of a production request of similar size ([Background](#background-my-experience-with-hosted-services)).

## Background: my experience with hosted services

Before this repository existed, I ran a workload of this shape (aggregate, bulk upsert by a composite key, aggregate again, read back) in production on a paid, dedicated Surreal Cloud instance with SurrealDB 3.3, and replayed its database steps on Neon's free tier with PostgreSQL 18, in November and December 2026. This is personal experience from an application whose data and code are not public, not a controlled comparison, so it cannot be reproduced from this repository.

|                          | Paid, dedicated Surreal Cloud, SurrealDB 3.3  | Neon free tier, PostgreSQL 18                                       |
| ------------------------ | --------------------------------------------- | ------------------------------------------------------------------- |
| How I measured it        | The application's tracing spans in production | Replays of two searches' database steps with the application's data |
| Client                   | The application, about 25 ms per small query  | My workstation, about 45 ms per small query                         |
| Table                    | Roughly 800,000 rows                          | Roughly 300,000 rows                                                |
| One request's upserts    | About 5 to 6 s for a few thousand rows        | 35 to 80 ms of server time for 2,000 to 4,000 rows                  |
| One request's whole work | –                                             | 1.3 to 1.5 s, with the aggregates, the read and every round trip    |

- **My Neon client had the longer round trip.** A small query from my replay took about twice as long as one from the application (about 45 against 25 ms), so a client with the application's latency would only have shortened Neon's round trips. Nearly all of Neon's 1.3 to 1.5 s was round trips, transfer and client work. How much transfer, batching and server load each contribute to the difference between the two services, I have not determined.
- **The application's own data-access layer added little.** On local servers with the replay's data, its stage times for the three larger replayed searches added up to 0.99 to 1.09 times those of calling the SurrealDB SDK directly, within the run-to-run spread; for the smallest search it added about 10 to 40 ms.
- **Local servers point the same way.** With the replay's data loaded into both engines on identical local servers, one request's database work took about 60 ms on PostgreSQL and 1.1 to 1.3 s on SurrealDB 3.3.5, and this repository's roundtrips show the same direction ([Roundtrip](#roundtrip)).
- **The comparison has limits.** The traced production request and the two replayed searches are different requests of similar size: the production request saved more rows than the smaller replay and fewer than the larger one. The replay's table was a smaller set of the application's data; the production table was larger, which can slow upserts on any engine and may favour Neon by an amount I did not measure. The two sides were measured differently, a tracing span against a replay's server and whole-request times, so the table shows magnitudes, not a ratio. And production had not moved to SurrealDB 4.x, whose bulk updates take 12 to 13 times less server time than 3.3.5's in this repository (9 to 11 times less client time); how much of the gap 4.x closes on Surreal Cloud I have not measured.

So far, I am happier with Neon for this kind of workload: its free tier did a whole replayed request's database work in less time than the paid, dedicated SurrealDB instance spent on the upserts alone of a production request of similar size. If I am missing a setting, a plan or a usage pattern that changes this picture, I would welcome the feedback. This experience is what motivated the controlled, reproducible measurements below.

## Setup

Unless a sentence names another run, the measurements come from one run in the night from 2026-12-11 to 2026-12-12, on one workstation (8-thread AMD Ryzen 3 210, Linux 7.3, Podman 6.2.1), with the client on the same machine:

| Server          | Image ([compose.yaml](../compose.yaml)) | Storage and durability                                    |
| --------------- | --------------------------------------- | --------------------------------------------------------- |
| PostgreSQL 18.7 | `postgres:18.7-trixie`                  | `fsync=on`, `synchronous_commit=on`, `shared_buffers=2GB` |
| SurrealDB 3.3.5 | `surrealdb:v3.3.5`                      | RocksDB, `sync=every`                                     |
| SurrealDB 4.0.2 | `surrealdb:v4.0.2`                      | SurrealKV, `sync=every`                                   |
| SurrealDB 4.1.0 | `surrealdb:v4.1.0`                      | SurrealKV, `sync=every`                                   |

Each server ran alone on 2 CPUs and 8 GiB and started the run on a new, empty data volume; the others were idle. SurrealDB 4.x opens `rocksdb:` paths with SurrealKV, so 3.3.5 against 4.x compares a version and a storage engine together, not either one alone.

The client is Python 3.15.2 with psycopg 3.3.9 (binary arrays and pipelined reads) and the SurrealDB Python SDK 3.0.0 over WebSocket (CBOR, query streaming on). Data comes from the generator in [`dataset.py`](../src/surrealdb_research/dataset.py) with seed 20261201: 120 stops of uneven density in 30 regions, route plans with a six-field natural key, 21 fields per record and a link of 110 to 630 characters. The `medium` scale holds 150,000 route plans (fingerprint `9b0bc1b8804e171e`).

A search uses the three busiest stops (`--hubs 3`) unless stated otherwise. Its coverage aggregate runs six `GROUP BY day` statements (departing and arriving per stop, on its corridors to the 115 to 117 stops of other regions, fresh rows, the next 30 days and a price cap); its upsert writes one autocommitted statement per 1,000 rows, in natural-key order on every engine; its read returns the three stops' itineraries, 11 fields of every fresh route plan (about 7,400 rows). Index sets are the same on every engine:

- `key`: only the natural key (PostgreSQL primary key, SurrealDB unique index);
- `stable`: the natural key plus `(origin, departing)` and `(destination, arriving)`;
- `full`: the natural key plus `(origin, departing, written_at)` and `(destination, arriving, written_at)` in place of `stable`'s two, and `base_price`, `arrive_utc` and `depart_utc`; `written_at` and `base_price` change on every update.

Times are medians of 10 searches after one warm-up, in milliseconds. A search's sum of phases adds its phases' client times; it leaves out the checks and the recording between phases, so it is not the end-to-end latency an application would see. "Server" is the planning and execution time that PostgreSQL's `pg_stat_statements` accumulates during a phase, or the sum of the `time` SurrealDB reports for each statement of a phase, failed attempts included; it excludes network transfer and client decoding. The two are measured differently, so server-time ratios between the engines indicate magnitudes rather than equal work. Every aggregate and read was compared with an in-memory model outside the timed interval, and after every upsert each written key had to be stored exactly once with every field as written. The exception is [concurrent upserts](#concurrent-upserts), whose overlapping reads have no single correct answer and were not checked. **Every check of every run below passed**, so the tables compare correct answers only.

## Roundtrip

`full` indexes, 150,000 route plans, client time (server time). Each run measures the `insert` scenario and then the `update` scenario on the same evolving table, with one continuing simulated clock, so the update rows show updates on the table the inserts grew rather than an isolated treatment:

| Response          | Scenario | Engine          |  Coverage |        Upsert | Coverage again |        Read | Sum of phases |
| ----------------- | -------- | --------------- | --------: | ------------: | -------------: | ----------: | ------------: |
| 1,000 route plans | insert   | PostgreSQL 18.7 |   44 (43) |       31 (16) |        45 (44) |     56 (39) |           176 |
|                   |          | SurrealDB 3.3.5 | 474 (471) |     192 (153) |      458 (456) |   395 (319) |         1,523 |
|                   |          | SurrealDB 4.0.2 | 332 (330) |      102 (62) |      319 (317) |   415 (312) |         1,177 |
|                   |          | SurrealDB 4.1.0 | 391 (389) |       86 (53) |      397 (396) |   384 (271) |         1,255 |
|                   | update   | PostgreSQL 18.7 |   46 (45) |       49 (22) |        51 (50) |     78 (54) |           232 |
|                   |          | SurrealDB 3.3.5 | 446 (444) | 1,624 (1,584) |      438 (437) |   464 (348) |         2,948 |
|                   |          | SurrealDB 4.0.2 | 373 (371) |     178 (134) |      367 (365) |   563 (393) |         1,487 |
|                   |          | SurrealDB 4.1.0 | 459 (457) |     153 (119) |      450 (448) |   486 (322) |         1,562 |
| 5,000 route plans | insert   | PostgreSQL 18.7 |   53 (52) |      152 (82) |        57 (56) |    113 (74) |           382 |
|                   |          | SurrealDB 3.3.5 | 559 (557) |     973 (770) |      533 (530) |   770 (581) |         2,825 |
|                   |          | SurrealDB 4.0.2 | 431 (429) |     520 (317) |      445 (444) |   849 (654) |         2,245 |
|                   |          | SurrealDB 4.1.0 | 513 (512) |     453 (291) |      541 (539) |   791 (494) |         2,348 |
|                   | update   | PostgreSQL 18.7 |   69 (68) |      188 (98) |        74 (73) |   183 (102) |           503 |
|                   |          | SurrealDB 3.3.5 | 759 (757) | 8,305 (8,090) |      755 (753) | 1,343 (815) |        11,242 |
|                   |          | SurrealDB 4.0.2 | 670 (667) |     882 (675) |      675 (673) | 1,331 (886) |         3,583 |
|                   |          | SurrealDB 4.1.0 | 801 (799) |     775 (609) |      802 (800) | 1,314 (710) |         3,650 |

- **Upserts improved most from 3.3.5 to 4.x**: updating 5,000 route plans takes 0.6 to 0.7 s of server time on 4.x against 8.1 s on 3.3.5, and inserting them about 0.3 s against 0.8 s. On 4.1.0 an upsert still takes 3.2 to 6.2 times PostgreSQL's server time.
- **On 4.x, the coverage aggregate takes the largest share of SurrealDB's server time**, at 7 to 12 times PostgreSQL's server time (on 3.3.5, updates take more). In this run 4.1.0's aggregate took about 1.2 times 4.0.2's server time in every cell (for 1,000-route-plan inserts, 389 against 330 ms); in earlier runs on reused data volumes the same comparison gave 397 against 422 ms, 516 against 327 ms and 447 against 360 ms. The plans show what the server does: SurrealDB intersects every indexed conjunct, including `base_price <= 400`, which matches most rows, and from 4.1.0 also expands the `IN` list of about 115 stops into one index scan per stop. Reading only the selective index (`WITH INDEX`) returns the same aggregates in 102 ms on 4.1.0 instead of 333 ms, 136 instead of 313 on 4.0.2 and 163 instead of 347 on 3.3.5 (six statements on a freshly loaded `medium` table, median server time of 7 runs, [`coverage_with_index.py`](../scripts/coverage_with_index.py)). [`bitmap_and.py`](../reproductions/bitmap_and.py) reproduces this in isolation. See [surrealdb/surrealdb#7766](https://github.com/surrealdb/surrealdb/issues/7766).
- **Reads spend much of their time in the client.** On 4.1.0 the 5,000-route-plan update's read takes 1,314 ms, 710 ms of it on the server, and with `stable` indexes 1,243 ms, 340 ms of it on the server. For a 50,000-route-plan read, [`sdk_decode.py`](../reproductions/sdk_decode.py) shows that decoding the response with the Python SDK's CBOR decoder takes most of the time that the client adds; see [Client cost](#client-cost).

### Index sets and record ids

5,000-route-plan responses, client time (server time). PostgreSQL's times change little with the index set; SurrealDB's coverage changes most:

| Indexes  | Engine          | Insert: coverage | Insert: upsert | Update: coverage | Update: upsert | Update: sum of phases |
| -------- | --------------- | ---------------: | -------------: | ---------------: | -------------: | --------------------: |
| `key`    | PostgreSQL 18.7 |          54 (54) |        94 (34) |          67 (66) |       105 (42) |                   430 |
|          | SurrealDB 4.0.2 |        444 (442) |      382 (183) |        560 (555) |      495 (290) |                 3,032 |
|          | SurrealDB 4.1.0 |        878 (876) |      354 (192) |    1,447 (1,444) |      453 (283) |                 4,914 |
| `stable` | PostgreSQL 18.7 |          56 (54) |       105 (45) |          66 (65) |       114 (47) |                   431 |
|          | SurrealDB 4.0.2 |        236 (231) |      455 (253) |        278 (276) |      524 (312) |                 2,350 |
|          | SurrealDB 4.1.0 |        501 (499) |      412 (247) |        577 (575) |      472 (302) |                 2,861 |
| `full`   | PostgreSQL 18.7 |          53 (52) |       152 (82) |          69 (68) |       188 (98) |                   503 |
|          | SurrealDB 4.0.2 |        431 (429) |      520 (317) |        670 (667) |      882 (675) |                 3,583 |
|          | SurrealDB 4.1.0 |        513 (512) |      453 (291) |        801 (799) |      775 (609) |                 3,650 |

- Going from `stable` to `full` doubles the server time of SurrealDB's updates (302 to 609 ms on 4.1.0), as it does PostgreSQL's (47 to 98 ms), and makes SurrealDB's coverage slower, not faster, because of the intersections described above. `full` indexes the mutable `written_at` and `base_price`, but it also widens the two read indexes and adds two on timestamps that updates leave unchanged, so these runs compare the two configurations; the next bullet isolates the timestamp. For this workload `stable` is SurrealDB's best index set: 4.0.2 completes an update search in 2.4 s against 3.6 s with `full`.
- With only the natural key, 4.1.0's coverage takes 1.45 s against 0.56 s on 4.0.2 for updates. The unique index starts with `origin`, so the arriving statements' `origin IN [about 115 stops]` can use it: `EXPLAIN` shows a `UnionIndexScan` of one `IndexScan` per stop on 4.1.0, where 4.0.2 reads the table with a `TableScan`, which is faster here.
- **Indexing only the mutable timestamp costs SurrealDB about 60 % more server time per update.** The [2026-12-12 follow-up run](#measurement-records), on new data volumes, compared `stable` with `stable-written`, which extends `stable`'s two indexes by `written_at` and changes nothing else (5,000-route-plan responses, `insert` then `update`). Adding `written_at` raised the update upsert's server time from 315 to 508 ms on 4.0.2, from 296 to 477 ms on 4.1.0 and from 48 to 66 ms on PostgreSQL, and changed the inserts' little (225 to 230, 226 to 215 and 50 to 58 ms). The plans kept their shape ([`explain_plans.py`](../scripts/explain_plans.py) `--indexes`), and the reads, which filter on `written_at`, took less server time: the update searches' read took 269 instead of 443 ms of server time on 4.0.2 and 224 instead of 321 ms on 4.1.0, but its client time stayed at about 1.25 s on 4.0.2 and 1.27 s on 4.1.0. The `stable` run started on battery power; against the same configuration in the main run, its update searches' upsert and coverage server times stayed within 5 %, and its insert searches' within 12 %. In an application replay of mine on 4.0.2, removing the write timestamp from the same two kinds of read index lowered the median save time of two update searches from 499 to 429 ms and from 2.04 to 1.62 s.
- Keying records by the natural key (`--keying record-id`, with no unique index) did not change 4.1.0's upserts much: 332 and 648 ms of server time for inserts and updates with `full` indexes, against 291 and 609 ms with the unique index. With only the record id, the coverage has no index to start from and takes 1.2 s in this run, and took 1.0 to 2.0 s in earlier runs on reused data volumes.

### Rows per statement

The same responses written with 512, 1,000 (the default above) and 5,000 route plans per statement, `full` indexes, 5,000-route-plan responses, in the separate run on 2026-12-12; upsert client time (server time) in ms, and the approximate size of one statement's row parameters, from encoding the first 512, 1,000 and 5,000 route plans of the generated `medium` snapshot with each engine's encoder (psycopg's binary arrays; the SurrealDB SDK's CBOR for `$rows`, without the statement text and the RPC envelope); the measured responses come from the search generator, and the first insert and update responses encode to within 2 % of these sizes:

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

- **One 5,000-row update statement cost SurrealDB 4.x more than five of 1,000 rows**: 2.3 to 2.6 times the client time and 2.7 to 3.0 times the server time, on 4.0.2 and 4.1.0 alike, while the inserts took about as long and PostgreSQL's upserts got faster. Every written row passed its check. A [standalone reproduction](../reproductions/bulk_upsert.py) confirms the slowdown on 4.1.0 and the December 11 development build with SurrealKV. Splitting the statement saved time when each smaller statement committed separately. [SurrealDB issue #7767](https://github.com/surrealdb/surrealdb/issues/7767) identifies repeated savepoint rollbacks over a growing write set as a likely cause based on source-code analysis.
- 512-row statements took 9 to 11 % less server time than 1,000-row ones for updates on 4.x, and 11 to 16 % more for inserts.
- In an application replay of mine, writing each provider answer of up to 2,000 rows as one statement instead of in 512-row statements made the largest update search's whole roundtrip take 29.6 instead of 13.3 s on 3.3.5 and 2.25 instead of 1.81 s on 4.0.2 (medians through the Python SDK).

## Concurrency

### Concurrent reads

Six searches at once, each over two different stops, on six connections, `full` indexes, 150,000 route plans, client time (server time) per search, and the wall time of a round of six:

| Engine          |  Coverage |      Read | Sum of phases | Round |
| --------------- | --------: | --------: | ------------: | ----: |
| PostgreSQL 18.7 |        18 |        37 |            58 |    87 |
| SurrealDB 3.3.5 | 742 (727) | 244 (203) |         1,007 | 1,197 |
| SurrealDB 4.0.2 | 472 (423) | 191 (131) |           675 |   897 |
| SurrealDB 4.1.0 | 670 (645) | 174 (109) |           847 | 1,080 |

All 60 searches per engine returned correct results. These statements run as index scans, not table scans, so they do not exercise the defect described in [Correctness](#correctness). PostgreSQL's server times are not separable under concurrency and are not shown. Each search's answers are compared with the model after the round, so the comparisons delay neither the other searches nor the round.

### Concurrent upserts

Eight searches at once on eight connections, each updating 500 route plans of the same three stops; the responses share none, half or all of their keys, and each search writes its own `written_at`, one microsecond apart. Conflicting SurrealDB statements are retried up to three times, after a random wait of 10 to 50 ms before the second attempt, 20 to 100 ms before the third and 30 to 150 ms before the fourth. Each configuration ran with the upsert keys sorted and in the responses' order. 40 searches per engine, overlap and key order; client time (server time) of each search's upsert, and the wall time of a round of eight searches with their reads. The reads that overlap other writers have no single correct answer, so they are not checked and are left out of the medians; the round times include them, and a round counts as correct when the route plans stored after it are, not because each of its reads was:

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

- On 3.3.5, half of the overlapping searches failed after four attempts with "Transaction conflict: Resource busy. This transaction can be retried", in either key order, and every round with overlapping keys contained a failed search, so it has no round time. 3.3.5's upsert medians cover the 20 searches that succeeded, and their server time includes the failed attempts. On 4.0.2 and 4.1.0 no statement conflicted in these runs, and an overlapping upsert took 3.3 to 4.6 times as long as a disjoint one, which is consistent with writers waiting for each other; the runs did not instrument waiting. This is an improvement in reliability from 3.3.5 to 4.x, which here also changes the storage engine from RocksDB to SurrealKV, and not a defect.
- The key order made no consistent difference on SurrealDB 4.x: the responses' order took −14 to +2 % longer than the sorted one on 4.1.0 and −26 to −3 % on 4.0.2. Earlier runs of the same workload gave 4.0.2 differences from −17 to +55 %, so 5 rounds of 8 correlated searches per cell cannot tell the two orders apart. PostgreSQL's upserts took −1 to +33 % longer in the responses' order, without a deadlock.
- On every engine, every written key's stored row equalled, in every field, one of its committed writes, or its original row where none of its writes committed, the aggregate and read after each round matched a model of the state the engine ended in, and the route plans restored after each round equalled the common state. This checks each row on its own: it does not show that the final rows match one serial order of the writers' batches.

## Steady state

Five simulated days on 150,000 route plans, `full` indexes. Each day prunes the route plans that have arrived, reprices 30 % of the route plans departing in the next 30 days and adds a day of new departures, about 46,900 upserted route plans a day, then runs one coverage aggregate and one read. Median of the five days, client time (server time):

| Engine          |         Prune | Refresh (46,900 route plans) |  Coverage |      Read | Sum of phases |
| --------------- | ------------: | ---------------------------: | --------: | --------: | ------------: |
| PostgreSQL 18.7 |        15 (4) |                  1,548 (858) |   34 (33) |   52 (27) |         1,663 |
| SurrealDB 3.3.5 | 1,640 (1,639) |              75,731 (73,660) | 504 (502) | 444 (350) |        78,466 |
| SurrealDB 4.0.2 |     391 (390) |                8,135 (6,261) | 487 (486) | 468 (301) |         9,727 |
| SurrealDB 4.1.0 |     330 (329) |                7,192 (5,635) | 757 (756) | 392 (238) |         8,890 |

The table stayed at 145,800 to 146,200 route plans on every engine, and every day's count, aggregate, read and written rows matched the model. The daily refresh is 10.5 times faster on 4.1.0 than on 3.3.5 and 4.6 times slower than on PostgreSQL; pruning 4,770 to 8,740 route plans a day costs SurrealDB 4.x 0.3 to 0.4 s and PostgreSQL 15 ms.

## Correctness

Profiling the workload found one silent correctness defect, reproduced in isolation by [`truncated_scan.py`](../reproductions/truncated_scan.py) and [`concurrent_scan.py`](../reproductions/concurrent_scan.py): on SurrealDB 4.0.2, 4.1.0 and `4.2.0-nightly+20261209.b957e6d` with SurrealKV, a `SELECT` that runs as a table scan sometimes returns only part of the table when other table scans run at the same time, with status OK and no error. On 4.1.0, three identical `SELECT VALUE n FROM t` over 2,000 records sent at once on one connection returned 256 records in 91 of 100 rounds. Sequential queries, index scans, the memory engine and 3.3.5 (RocksDB or SurrealKV) were not affected in any run. See [surrealdb/surrealdb#7765](https://github.com/surrealdb/surrealdb/issues/7765).

The concurrent workloads in this report did not hit the defect: with `full` indexes, `EXPLAIN` shows bitmap index scans and no `TableScan` for the coverage and itinerary statements of each of the 12 busiest stops, which include every stop these workloads search, on 3.3.5, 4.0.2 and 4.1.0 ([`explain_plans.py`](../scripts/explain_plans.py), on a freshly loaded `small` table at the first search's time, not on the evolving tables of the runs), and their upserts insert through the unique index. Every answer of these runs that has a single correct value also matched the model. The configurations that scan the table, with only the natural key or the record id, ran one search at a time. An application that runs concurrent table scans on SurrealKV with 4.1.0 or the 4.2 nightly, or with wider records on 4.0.2, should check their results or avoid that plan until this is fixed.

## Client cost

Reading 50,000 route plans (32.3 MB of CBOR) through the Python SDK 3.0.0 from 4.1.0 without streaming takes 1.67 s of client time for 0.09 s of server time, and decoding the captured response again with the SDK's decoder alone takes 1.48 s ([`sdk_decode.py`](../reproductions/sdk_decode.py)). cbor2's compiled decoder, with a Python hook that builds the same SDK types, produces an equal result in 0.70 s, and in 0.18 s without building them. With streaming, the client time is 1.58 s. For this 50,000-route-plan `SELECT *`, the SDK's decoder is therefore a larger cost than the server; the workload's narrower reads were not profiled, so their decoder share is not known. See [surrealdb/surrealdb.py#465](https://github.com/surrealdb/surrealdb.py/issues/465).

The same SDK reports a WebSocket text frame, such as a gateway's size-limit refusal, as "could not decode a websocket frame: string argument without an encoding" and loses the frame's text ([`text_error_frame.py`](../reproductions/text_error_frame.py), [surrealdb/surrealdb.py#466](https://github.com/surrealdb/surrealdb.py/issues/466)).

PostgreSQL's client cost is smaller but not negligible: a 5,000-route-plan upsert takes 150 to 190 ms in the client against 82 to 98 ms of planning and execution on the server. The residual, which this report does not break down, includes encoding, transfer and commit.

## Planner regression inside loops

Not part of the workloads above, but found in the same code path: on 4.0.2, 4.1.0 and the nightly, a statement inside `FOR $key IN $keys { … }` that filters by `$key[0]`, `$key.field` or `LET` copies of them reads the whole table instead of the composite unique index that 3.3.5 used. Deleting 200 keys from 10,000 records takes about 11 s on 4.1.0 against 60 ms on 3.3.5; sending one statement per key, `$keys[0][0]` and so on, in one transaction takes 170 ms ([`loop_index.py`](../reproductions/loop_index.py)). See the [reproduction on SurrealDB issue #7663](https://github.com/surrealdb/surrealdb/issues/7663#issuecomment-7650198644) and the [proposed fix](https://github.com/surrealdb/surrealdb/pull/7689).

## How this compares with SurrealDB's benchmarks

[crud-bench](https://github.com/surrealdb/crud-bench) and its published results (<https://surrealdb.com/surrealdb/benchmarks>, last run 3 November 2026) measure isolated operations through a Rust harness. This report measures application-level sequences instead: upserts by a composite natural key into a table whose mutable fields are indexed, interleaved with aggregates over the same rows; overlapping writers; a retention cycle; and the Python SDK's overhead. crud-bench lists concurrent create/update/read workloads as not implemented yet.

## Limitations

- One workstation, one client process on the same machine, and a limited number of searches per configuration. Roundtrips have 10 searches per cell, concurrent reads have 60 per engine in 10 rounds of 6, and concurrent upserts have 40 per engine, overlap and key order in 5 rounds of 8. The medians are indicative. The [measurement records](#measurement-records) contain the individual timings.
- The main figures come from one run, and the `stable-written` and rows-per-statement figures from a second one ([Reproduction](#reproduction)). Earlier runs on 2026-12-11, whose reused SurrealDB data volumes had grown to 2.5 to 2.9 GB, moved individual SurrealDB medians by up to about 1.9 times: the coverage with only the record id took 1.0 s and 1.9 s there, and 1.2 s in this run. Against the previous complete run, this run's medians differ by factors of 0.7 to 1.6 on SurrealDB 4.x and of 0.8 to 1.3 on PostgreSQL. A run in which every engine, PostgreSQL included, was about 1.5 times slower was discarded. Differences of less than about two times between SurrealDB versions are therefore not established by one run.
- Searches in each concurrent round share the server and can wait for one another, so timings within a round are correlated. CPU, memory and disk use of the servers were not recorded.
- This repository measured no hosted service. The hosted experience in [Background](#background-my-experience-with-hosted-services) compares SurrealDB 3.3 on Surreal Cloud with PostgreSQL 18 on Neon and cannot be reproduced here; SurrealDB 4.x on Surreal Cloud and SurrealDB Earth's request-unit metering are not covered.
- The SurrealDB client is the Python SDK. A Rust or JavaScript client would decode responses differently, so the client-side shares above do not transfer to them.
- The workload is one synthetic application shape. Other schemas, query shapes or index choices can reverse individual results.

## Reproduction

```sh
run=$(date +%Y%m%dT%H%M%S)
docker compose --project-name "surrealdb-research-$run" up --detach --wait
uv sync
E="--engine postgres-18 --engine surrealdb-3.3 --engine surrealdb-4.0 --engine surrealdb-4.1"
O="--output results/$run"
for rows in 1000 5000; do
  uv run surrealdb-research run roundtrip $=E $=O --scale medium --scenario insert update --response-rows $rows
done
for indexes in key stable; do
  uv run surrealdb-research run roundtrip --engine postgres-18 --engine surrealdb-4.0 --engine surrealdb-4.1 $=O \
    --scale medium --indexes $indexes --scenario insert update --response-rows 5000
done
for indexes in key full; do
  uv run surrealdb-research run roundtrip --engine surrealdb-4.1 --keying record-id $=O \
    --scale medium --indexes $indexes --scenario insert update --response-rows 5000
done
uv run surrealdb-research run concurrent-reads $=E $=O --scale medium --searches 6 --hubs 2
for order in sorted given; do
  uv run surrealdb-research run concurrent-upserts $=E $=O --scale medium --searches 8 --response-rows 500 --repeats 5 \
    --key-order $order
done
uv run surrealdb-research run steady-state $=E $=O --scale medium --cycles 5 --refresh 0.3
uv run surrealdb-research summarize "results/$run"/*.jsonl
uv run python scripts/coverage_with_index.py ws://127.0.0.1:18335/rpc ws://127.0.0.1:18402/rpc ws://127.0.0.1:18410/rpc
docker compose --project-name "surrealdb-research-$run" down --volumes
```

The `stable-written` comparison, the rows-per-statement table and the steady-state prune check come from the [follow-up run](#measurement-records). It used a separate Compose project with new, empty data volumes and ran these commands in order:

```sh
run=$(date +%Y%m%dT%H%M%S)
docker compose --project-name "surrealdb-research-$run" up --detach --wait
E="--engine postgres-18 --engine surrealdb-4.0 --engine surrealdb-4.1"
O="--output results/$run"
uv run surrealdb-research run steady-state --engine postgres-18 --engine surrealdb-3.3 --engine surrealdb-4.0 \
  --engine surrealdb-4.1 $=O --scale small --cycles 5 --refresh 0.3
for indexes in stable stable-written; do
  uv run surrealdb-research run roundtrip $=E $=O --scale medium --indexes $indexes --scenario insert update --response-rows 5000
done
for rows in 512 1000 5000; do
  uv run surrealdb-research run roundtrip $=E $=O --scale medium --scenario insert update --response-rows 5000 --batch-rows $rows
done
uv run surrealdb-research summarize "results/$run"/*.jsonl
docker compose --project-name "surrealdb-research-$run" down --volumes
```

A new Compose project name gives every server new, empty data volumes, which the [Limitations](#limitations) show matter for SurrealDB; the ports in [compose.yaml](../compose.yaml) must be free, so stop other projects that use them first. `$=E` and `$=O` split the option lists in Zsh; use `$E` and `$O` in Bash. `coverage_with_index.py` measures the `WITH INDEX` comparison in [Roundtrip](#roundtrip), and the reproduction figures come from the commands in the linked upstream issues and comment. Unless a sentence names another run, the measurements in this report and in the linked reports come from one run of the first block's commands and of the reproduction scripts on servers started with new, empty data volumes. The code changed since then outside the timed statements and their timers. Arguments are validated before a run touches a database, a lost PostgreSQL connection ends a run, summaries keep runs apart, and the plan probe covers more stops. The steady-state figures come from the main run, which predates the arrived-row prune check. In the follow-up at the `small` scale, every engine passed that check on all five days. The plans quoted in [the long `IN` list issue](https://github.com/surrealdb/surrealdb/issues/7766) come from the CI runs of the same script.

### Measurement records

The [compressed JSONL archive](measurements/2026-12-11-and-12.tar.xz) contains the 10 workload invocations from the main run and the 6 from the follow-up run. Each file includes the recorded configuration, engine versions, dataset fingerprint, checks and individual timings. The standalone reproductions and the `WITH INDEX` probe report their results separately.

- `2026-12-11/` contains the main run, recorded at [`20345e8`](https://github.com/alessio-locatelli/surrealdb_research/commit/20345e82bdcdd8d91021e19e07827d27f24e48d3) and preserved by the `measurements-2026-12-11` tag.
- `2026-12-12/` contains the follow-up figures for `stable-written` and rows per statement, along with the steady-state prune check. The records identify a dirty working tree based on [`7daa7dd8f7f7140492b8420873524ba48c301184`](https://github.com/alessio-locatelli/surrealdb_research/commit/7daa7dd8f7f7140492b8420873524ba48c301184), preserved by the `measurements-2026-12-12-base` tag. The setup records confirm that `stable-written` added `written_at` to both `stable` indexes. The base commit already had the arrived-row prune check. The working-tree diff is unavailable, so the exact source snapshot cannot be reconstructed. The first workload code committed after the run is also available in [the version merged to `main`](https://github.com/alessio-locatelli/surrealdb_research/tree/18aa8c1d99aaf7cb413dc69b5ecbca57f23b30ab), which supports the follow-up commands above.

From the repository root, extract the archive and summarize both sets of files:

```sh
mkdir -p results/published
tar -xf docs/measurements/2026-12-11-and-12.tar.xz -C results/published
uv run surrealdb-research summarize results/published/2026-12-11/*.jsonl results/published/2026-12-12/*.jsonl
```
