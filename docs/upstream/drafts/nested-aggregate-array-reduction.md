# GROUP BY rejects a per-row array reduction inside an aggregate on 4.1.0

## What happened

My coverage query computes a value from each record before grouping the results. On SurrealDB 3.3.5, this works when the per-row expression is a function over an explicit array. SurrealDB 4.0.2, 4.1.0 and the tested 4.2 nightly reject the nested expression with `Invalid query: Nested aggregate functions are not supported`.

In the example below, `math::min([x, y])` reduces two fields from one row. `math::max` then aggregates those per-row values across the group. I would expect the query to return the same value as the two-stage version. Is the per-row form an intended 4.x restriction or a compatibility regression?

## Reproduction

Run these statements in a disposable database.

```surql
REMOVE TABLE IF EXISTS nested_aggregate;
DEFINE TABLE nested_aggregate SCHEMALESS;
CREATE nested_aggregate:one SET bucket = 'example', x = 1, y = 4;
CREATE nested_aggregate:two SET bucket = 'example', x = 5, y = 3;

SELECT math::min([x, y]) AS row_min FROM nested_aggregate ORDER BY id;
SELECT bucket, math::max(math::min([x, y])) AS largest_row_min FROM nested_aggregate GROUP BY bucket;
SELECT bucket, math::max(row_min) AS largest_row_min FROM (SELECT bucket, math::min([x, y]) AS row_min FROM nested_aggregate) GROUP BY bucket;
```

The standalone array reduction returns `[{ row_min: 1 }, { row_min: 3 }]`. The expected grouped result is `[{ bucket: 'example', largest_row_min: 3 }]`. On the tested 4.x releases and nightly, the direct grouped query is rejected and the subquery that computes `row_min` first returns the expected result.

## Tested versions

The fixture ran on Linux x86-64 over the server's SQL endpoint. The local containers used these images.

| Server                                                                                                       | Storage   | Direct grouped query |
| ------------------------------------------------------------------------------------------------------------ | --------- | -------------------- |
| `3.3.5` · `sha256:3db515b88e79737aa828c05fbf1515748004ba57495ff89a013851cc3f1ad4b9`                          | RocksDB   | Returns `3`          |
| `4.0.2` · `sha256:78f3d9b702c9c5b4d8b3906d53b9936c641d20c6427a1414978deda5523f47a6`                          | SurrealKV | Rejected             |
| `4.1.0` · `sha256:815b6c5014bba3d4056cceae3f2cd5bfe0264fb55033ee2298978a190b91d56e`                          | SurrealKV | Rejected             |
| `4.2.0-nightly+20261211.ea14131` · `sha256:6dd1aebc0e3e0779fffe9f61c46b78ad44dedd3d59579178de7dcee4f23ca4cc` | memory    | Rejected             |

A related nested-aggregate case uses `math::mean`. This fixture isolates an inner reduction that takes an explicit array built from the current row's fields. [SurrealDB issue #3758](https://github.com/surrealdb/surrealdb/issues/3758)
