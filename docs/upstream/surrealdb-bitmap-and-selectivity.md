# Draft: SurrealDB issue — 4.1.0 plans a non-selective long `IN` list with one index scan per value

- Destination: <https://github.com/surrealdb/surrealdb/issues/new?template=1-bug.yml>
- Status: draft, not posted.
- Duplicate search (2026-12-10): searched open and closed issues for "BitmapAnd", "BitmapOr", "selectivity", "non-selective index", "cost based planner" and "IN list index". <https://github.com/surrealdb/surrealdb/issues/7632> reports that an `IN` list of more than 32 values loses its index on 3.3.4, and also that a `BitmapAnd` pays for resolving the bitmap of a non-selective index. This report adds what changed in 4.1.0 when long `IN` lists got their index back. <https://github.com/surrealdb/surrealdb/issues/7631> (closed) is about `LIMIT` without `ORDER BY`.

---

**Title:** 4.1.0 regression: an `IN` list of more than 32 values that matches most records is planned as one index scan per value, 3.1 times as slow as on 4.0.2 and 1.6 times as slow as a table scan

### What component does this affect?

SurrealDB Server

### Describe the bug

From 4.1.0, an `IN` list of more than 32 values is planned with its index again: a `BitmapOr` of one `BitmapIndexScan` per value inside the `BitmapAnd` of the other indexed conjuncts. This helps when the `IN` is selective, which is the case in #7632. When the `IN` matches most of the table, the same plan makes the query 3.1 times as slow as on 4.0.2, and 1.6 times as slow as a full table scan (`WITH NOINDEX`). Reading only the selective index (`WITH INDEX`) is 20 times faster.

The query, over 150,000 schemaless records:

```surql
SELECT day, count() AS n FROM t
WHERE hub = 'h0' AND flag = true AND other IN $others AND price <= 900
GROUP BY day;
```

- `t_hub ON hub, flag, written`: selective; `hub = 'h0' AND flag = true` matches 650 records. `flag` alternates in blocks of 14,400 records, so it is true for 52 % of the records and of each `hub` value's records, and for 50 to 55 % of each `other` value's records: the final partial block gives `other = 'h49'` 720 true flags in 1,320 records and `other = 'h50'` 600 in 1,200.
- `t_other ON other, flag, written`: `other IN $others` with 115 of 120 values matches 96 % of the table.
- `t_price ON price`: `price <= 900` matches 90 % of the table.

Median server time (`time` of the statement) of 7 runs, in ms; each run sends the three plans in a rotated order. Every server started on an empty data volume:

| `$others`  | Plan               | 3.3.5 | 4.0.2 |    4.1.0 | 4.2.0-nightly+20261209.b957e6d |
| ---------- | ------------------ | ----: | ----: | -------: | -----------------------------: |
| 8 values   | planner's choice   |  15.5 |  18.3 |      7.5 |                            8.9 |
|            | `WITH INDEX t_hub` |   2.3 |   2.6 |      2.0 |                            2.5 |
|            | `WITH NOINDEX`     |  33.8 |  32.5 |     30.0 |                           35.1 |
| 32 values  | planner's choice   |  24.9 |  28.2 |     24.7 |                           26.1 |
|            | `WITH INDEX t_hub` |   2.4 |   3.5 |      2.1 |                            2.2 |
|            | `WITH NOINDEX`     |  35.4 |  29.9 |     32.0 |                           35.6 |
| 33 values  | planner's choice   |  16.0 |  16.2 | **26.0** |                       **25.0** |
|            | `WITH INDEX t_hub` |   2.1 |   2.6 |      2.7 |                            2.1 |
|            | `WITH NOINDEX`     |  35.0 |  30.7 |     33.2 |                           33.9 |
| 115 values | planner's choice   |  16.2 |  17.0 | **53.5** |                       **53.9** |
|            | `WITH INDEX t_hub` |   2.2 |   3.0 |      2.6 |                            2.6 |
|            | `WITH NOINDEX`     |  37.2 |  35.9 |     33.2 |                           31.1 |

Every plan and run returned the `(day, count)` groups that the script computes from the generator's formulas.

The planner's plans with 115 values, as printed by `bitmap_and.py --plans` (repeated operators collapsed, index names kept):

```text
4.0.2                                        4.1.0
SelectProject                                SelectProject
    Aggregate                                    Aggregate
        Filter                                       Filter
            BitmapScan                                   BitmapScan
                BitmapAnd                                    BitmapAnd
                    BitmapIndexScan t_hub                        BitmapIndexScan t_hub
                    BitmapIndexScan t_price                      BitmapIndexScan t_price
                                                                 BitmapOr
                                                                     BitmapIndexScan t_other x 115
```

Up to 32 values, every version tested plans the same `BitmapAnd`, with a `BitmapOr` of one `BitmapIndexScan t_other` per value. From 33 values, 3.3.5 and 4.0.2 drop the `BitmapOr` and filter on the `IN`, as described in #7632, while 4.1.0 and the nightly keep it (38 scan operators for 33 values, 120 for 115); with 115 values the query takes 53.5 ms on 4.1.0 against 17.0 ms on 4.0.2 and 33.2 ms for a table scan.

The rows with 8 and 32 values are controls below the threshold; their gap to `WITH INDEX t_hub` on every version is the intersection cost that #7632 already describes. The rows with 33 and 115 values show what is new in 4.1.0: 4.1.0 and the nightly take 1.5 to 1.6 times as long as 4.0.2 with 33 values, and 3.1 to 3.2 times with 115. Absolute times vary between runs: on servers whose data volumes had been reused for other workloads, the plans took up to 3 times as long on 4.x and up to 1.3 times as long on 3.3.5. The ratio between 4.1.0 and 4.0.2 with 115 values was 3.2 and 3.8 in two such runs, so the regression is not noise.

In a synthetic application-style benchmark with the same query shape (`other IN` 115 of 120 values), six such statements took 333 ms of server time on 4.1.0 against 313 ms on 4.0.2, and 102 ms on 4.1.0 with `WITH INDEX` on the selective index, with identical results.

### Steps to reproduce

1. `docker run --rm --user root -p 127.0.0.1:8000:8000 surrealdb/surrealdb:v4.1.0 start --user root --pass root 'surrealkv:/data/database?sync=every'`
2. `uv run bitmap_and.py ws://127.0.0.1:8000/rpc` with the script below. It creates `repro`/`bitmap`/`t` with 150,000 records and the three indexes, runs the query with 8, 32, 33 and 115 values in `$others`, each with the planner's choice, `WITH INDEX t_hub` and `WITH NOINDEX`, and checks that every plan and run returns the `(day, count)` groups computed from the generator's formulas (7 days; 43 to 574 records). `--plans` also prints the planner's plan for each list length. Run it only against a disposable server: it removes and recreates the table `t` in namespace `repro`, database `bitmap`.

<details>
<summary>bitmap_and.py</summary>

```python
# /// script
# requires-python = ">=3.12"
# dependencies = ["websockets==17.4"]
# ///
import argparse
import asyncio
import json
import re
import statistics
from collections import Counter
from typing import Any

import websockets

QUERY = (
    "SELECT day, count() AS n FROM t {hint} WHERE hub = 'h0' AND flag = true AND other IN $others"
    " AND price <= 900 GROUP BY day;"
)
INDEX = re.compile(r"\bindex: ([^,\]\s]+)")
HINTS = {
    "planner's choice": "",
    "WITH INDEX t_hub": "WITH INDEX t_hub",
    "WITH NOINDEX": "WITH NOINDEX",
}


class Rpc:
    def __init__(self, socket: Any) -> None:
        self._socket = socket
        self._next = 0

    async def call(self, method: str, *params: object) -> Any:
        self._next += 1
        await self._socket.send(json.dumps({"id": self._next, "method": method, "params": params}))
        answer = json.loads(await self._socket.recv())
        if "error" in answer:
            raise RuntimeError(answer["error"])
        return answer["result"]

    async def query(self, sql: str, variables: dict[str, Any] | None = None) -> list[Any]:
        statements = await self.call("query", sql, variables or {})
        for statement in statements:
            if statement["status"] != "OK":
                raise RuntimeError(statement["result"])
        return statements


UNITS = {"ns": 1e-6, "\u00b5s": 1e-3, "us": 1e-3, "ms": 1.0, "s": 1e3, "m": 6e4, "h": 3.6e6}
PART = re.compile(r"(\d+(?:\.\d+)?)(ns|\u00b5s|us|ms|s|m|h)")


def milliseconds(text: str) -> float:
    if not re.fullmatch(f"(?:{PART.pattern})+", text):
        raise ValueError(text)
    return sum(float(amount) * UNITS[unit] for amount, unit in PART.findall(text))


def compact(plan: str) -> list[str]:
    lines = [
        line.rstrip().split(" [")[0] + "".join(f" {name}" for name in INDEX.findall(line))
        for line in plan.splitlines()
        if line.strip()
    ]
    runs: list[list[Any]] = []
    for line in lines:
        if runs and runs[-1][0] == line:
            runs[-1][1] += 1
        else:
            runs.append([line, 1])
    return [line if repeats == 1 else f"{line} x {repeats}" for line, repeats in runs]


def expected_groups(rows: int, others: int) -> tuple[tuple[int, int], ...]:
    days = Counter(
        (i // 7) % 30
        for i in range(rows)
        if i % 120 == 0
        and (i // 14_400) % 2 == 0
        and 1 <= (i // 120) % 120 <= others
        and i % 1000 <= 900
    )
    return tuple(sorted(days.items()))


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url", nargs="+", help="for example ws://127.0.0.1:8000/rpc")
    parser.add_argument("--rows", type=int, default=150_000)
    parser.add_argument("--others", type=int, nargs="+", default=[8, 32, 33, 115])
    parser.add_argument("--repeats", type=int, default=7)
    parser.add_argument("--plans", action="store_true", help="print the planner's plan")
    arguments = parser.parse_args()
    for url in arguments.url:
        async with websockets.connect(url, subprotocols=["json"], max_size=None) as socket:
            rpc = Rpc(socket)
            await rpc.call("signin", {"user": "root", "pass": "root"})
            await rpc.query(
                "DEFINE NAMESPACE IF NOT EXISTS repro; USE NS repro; DEFINE DATABASE IF NOT EXISTS bitmap;"
            )
            await rpc.call("use", "repro", "bitmap")
            version = await rpc.call("version")
            await rpc.query(
                "REMOVE TABLE IF EXISTS t; DEFINE TABLE t SCHEMALESS;"
                f" FOR $i IN 0..{arguments.rows} {{"
                " CREATE t SET hub = 'h' + <string> ($i % 120), other = 'h' + <string> (math::floor($i / 120) % 120),"
                " flag = math::floor($i / 14400) % 2 = 0, day = math::floor($i / 7) % 30, price = $i % 1000, written = $i % 97 RETURN NONE; };"
                " DEFINE INDEX t_hub ON t FIELDS hub, flag, written;"
                " DEFINE INDEX t_other ON t FIELDS other, flag, written;"
                " DEFINE INDEX t_price ON t FIELDS price;"
            )
            print(
                f"{url} {version}: {arguments.rows} rows; one hub matches 1/120 of them,"
                " and flag alternates in blocks of 14,400 rows"
            )
            for count in arguments.others:
                variables = {"others": [f"h{n}" for n in range(1, count + 1)]}
                expected = expected_groups(arguments.rows, count)
                labels = list(HINTS)
                times: dict[str, list[float]] = {label: [] for label in labels}
                for repeat in range(arguments.repeats):
                    shift = repeat % len(labels)
                    for label in labels[shift:] + labels[:shift]:
                        (answer,) = await rpc.query(QUERY.format(hint=HINTS[label]), variables)
                        times[label].append(milliseconds(answer["time"]))
                        groups = tuple(sorted((row["day"], row["n"]) for row in answer["result"]))
                        if groups != expected:
                            raise SystemExit(
                                f"{label}, IN list of {count}: expected {expected}, got {groups}"
                            )
                for label in labels:
                    (plan,) = await rpc.query(
                        f"EXPLAIN {QUERY.format(hint=HINTS[label])}", variables
                    )
                    inputs = [
                        line.strip().split(" [")[0]
                        for line in str(plan["result"]).splitlines()
                        if "Scan" in line or "Bitmap" in line
                    ]
                    print(
                        f"  IN list of {count:3}, {label:17}: {statistics.median(times[label]):7.1f} ms;"
                        f" {len(inputs)} scan operators: {', '.join(sorted(set(inputs)))}"
                    )
                if arguments.plans:
                    (plan,) = await rpc.query(f"EXPLAIN {QUERY.format(hint='')}", variables)
                    print("\n".join(f"    {line}" for line in compact(str(plan["result"]))))
                print(
                    f"  IN list of {count:3}, every plan and run returned the (day, count) groups computed"
                    f" from the generator: {len(expected)} days, {sum(n for _, n in expected)} rows"
                )


if __name__ == "__main__":
    asyncio.run(main())
```

</details>

### Expected behaviour

Planning a long `IN` list with its index should not make a query slower than 4.0.2's plan for it, or slower than a table scan, when the `IN` matches almost every record. For example, the planner could leave an index out of the intersection when its input covers most of the table, or plan the `IN` as a filter when another conjunct already has a selective index.

### SurrealDB version

4.1.0 for linux on x86_64 (Docker image `surrealdb/surrealdb:v4.1.0@sha256:815b6c5014bba3d4056cceae3f2cd5bfe0264fb55033ee2298978a190b91d56e`, SurrealKV). Also 3.3.5 (RocksDB), 4.0.2 and `4.2.0-nightly+20261209.b957e6d` (SurrealKV). Each server in Podman with 2 CPUs and 8 GiB, `sync=every`.
