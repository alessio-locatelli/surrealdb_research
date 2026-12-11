# Draft: comment on SurrealDB issue #7663 — `$key[0]` inside `FOR`

- Destination: a comment on <https://github.com/surrealdb/surrealdb/issues/7663> ("queries inside DEFINE FUNCTION ignore indexes for arguments and parameter fields"), whose fix is proposed in <https://github.com/surrealdb/surrealdb/pull/7689>.
- Why a comment and not a new issue: the behaviour belongs to the same class (a value known only at run time does not reach an index, and `UPDATE`/`DELETE … WHERE` read the whole table). The one form that #7689's description does not mention is an array-index path into a loop variable, `$key[0]`.
- Status: draft, not posted. The forms below were not tested against the #7689 branch, which would require building the server from source; the statement about its code comes from reading it.

---

One more form that may be worth covering in #7689: an array-index path into a loop variable, `$key[0]`. Arrays of key parts are a natural shape for a batch of composite keys sent as one parameter. #7689's description mentions field paths (`$o.k`, `$row.a.b`), but not array indexes, and its code does not seem to admit them either: at 88ef059, `parameter_base` in `surrealdb/core/src/exec/ir/phys/access.rs` follows only field steps (`LogicalExpr::Access`), not index steps (`LogicalExpr::Index`), and none of the language tests it adds uses an operand such as `$key[0]`.

With a single-column index on `k` (5,000 records), 4.0.2, 4.1.0 and `4.2.0-nightly+20261209.b957e6d` plan the loop body differently depending on how it reaches the key; copying `$key[0]` into a `LET` restores the index:

| Loop body                                                                     | Plan          |
| ----------------------------------------------------------------------------- | ------------- |
| `FOR $key IN [1, 2] { SELECT id FROM s WHERE k = $key; }`                     | `IndexLookup` |
| `FOR $key IN [[1], [2]] { LET $k = $key[0]; SELECT id FROM s WHERE k = $k; }` | `IndexLookup` |
| `FOR $key IN [[1], [2]] { SELECT id FROM s WHERE k = $key[0]; }`              | `TableScan`   |
| `FOR $key IN [{k: 1}] { SELECT id FROM s WHERE k = $key.k; }`                 | `TableScan`   |
| `SELECT id FROM s WHERE k = $keys[0][0]` (top level, `$keys = [[1], [2]]`)    | `IndexScan`   |

`loop_index.py` below prints these five plans after the composite-index forms.

The pattern this came from is a batch delete by composite key: with a composite `UNIQUE` index on `a, b, c`, `FOR $key IN $keys { DELETE t WHERE a = $key[0] AND b = $key[1] AND c = $key[2] RETURN NONE; }` deletes 200 keys from 10,000 records in about 11 s on 4.1.0, against 60 ms on 3.3.5. With the composite index, even the `LET` copies scan the table, as the details below show; the timings there show the size of the effect, not the plan's share of it, because the loop and separate statements also execute differently.

<details>
<summary>All forms and versions, and the script: <code>uv run loop_index.py ws://127.0.0.1:8000/rpc</code></summary>

Client wall time for 200 keys over 10,000 records, one run each on a server started with an empty data volume, the table rebuilt before every run. After every run, the script checked that exactly the expected records remained, and for every `SELECT` form it ran the same loop once more, untimed, recording what the `SELECT` returned, to check that it found every key exactly once. Servers in Docker with 2 CPUs and 8 GiB: 3.3.5 on RocksDB, the 4.x versions on SurrealKV, `sync=every`. Run the script only against a disposable server: it removes and recreates the tables `t`, `s` and `seen` in namespace `repro`, database `loop`.

| Form                            | 3.3.5 |     4.0.2 |     4.1.0 | 4.2.0-nightly+20261209.b957e6d | 4.x plan                                                  |
| ------------------------------- | ----: | --------: | --------: | -----------------------------: | --------------------------------------------------------- |
| `SELECT`, `$key[i]`             | 13 ms |  2,646 ms |  1,825 ms |                       1,974 ms | `Foreach > … > Filter > TableScan`                        |
| `SELECT`, `$key.field`          | 13 ms |  2,239 ms |  1,566 ms |                       1,637 ms | `Foreach > … > Filter > TableScan`                        |
| `SELECT`, `LET` copies          | 18 ms |  2,427 ms |  1,774 ms |                       1,876 ms | `Foreach > … > Filter > TableScan`                        |
| `SELECT`, one statement per key | 74 ms |     85 ms |     77 ms |                         104 ms |                                                           |
| `DELETE`, `$key[i]`             | 60 ms |  9,779 ms | 10,600 ms |                      10,483 ms | `Foreach > … > WriteOperator > SelectProject > TableScan` |
| `DELETE`, `$key.field`          | 58 ms | 10,110 ms | 10,916 ms |                      10,791 ms | `Foreach > … > WriteOperator > SelectProject > TableScan` |
| `DELETE`, `LET` copies          | 61 ms | 10,539 ms | 11,453 ms |                      11,385 ms | `Foreach > … > WriteOperator > SelectProject > TableScan` |
| `DELETE`, one statement per key | 88 ms |    212 ms |    170 ms |                         184 ms |                                                           |

```python
# /// script
# requires-python = ">=3.12"
# dependencies = ["websockets==17.4"]
# ///
import argparse
import asyncio
import json
import random
import time
from collections import Counter
from typing import Any

import websockets

FORMS = {
    "loop, $key[i]": "FOR $key IN $keys {{ {verb} t WHERE a = $key[0] AND b = $key[1] AND c = $key[2]{tail}; }};",
    "loop, $key.field": "FOR $key IN $objects {{ {verb} t WHERE a = $key.a AND b = $key.b AND c = $key.c{tail}; }};",
    "loop, LET copies": (
        "FOR $key IN $keys {{ LET $a = $key[0]; LET $b = $key[1]; LET $c = $key[2];"
        " {verb} t WHERE a = $a AND b = $b AND c = $c{tail}; }};"
    ),
    "statements, $keys[row][i]": "{statements}",
}
TAILS = {"SELECT id FROM": "", "DELETE": " RETURN NONE"}
RECORDING = "CREATE seen SET found = (SELECT VALUE [a, b, c] FROM"
SINGLE = (
    "FOR $key IN [1, 2] { SELECT id FROM s WHERE k = $key; }",
    "FOR $key IN [[1], [2]] { LET $k = $key[0]; SELECT id FROM s WHERE k = $k; }",
    "FOR $key IN [[1], [2]] { SELECT id FROM s WHERE k = $key[0]; }",
    "FOR $key IN [{k: 1}] { SELECT id FROM s WHERE k = $key.k; }",
    "SELECT id FROM s WHERE k = $keys[0][0]",
)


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
        return [statement["result"] for statement in statements]


async def explain(rpc: Rpc, sql: str, variables: dict[str, Any]) -> str:
    (plan,) = await rpc.query(f"EXPLAIN {sql.removesuffix(';')}", variables)
    return " | ".join(
        line.strip().split(" [")[0] for line in str(plan).splitlines() if line.strip()
    )


def script(form: str, verb: str, keys: int) -> str:
    tail = TAILS.get(verb, ")")
    if form.startswith("statements"):
        return (
            "BEGIN; "
            + " ".join(
                f"{verb} t WHERE a = $keys[{row}][0] AND b = $keys[{row}][1] AND c = $keys[{row}][2]{tail};"
                for row in range(keys)
            )
            + " COMMIT;"
        )
    return FORMS[form].format(verb=verb, tail=tail)


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url", nargs="+", help="for example ws://127.0.0.1:8000/rpc")
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--keys", type=int, default=200)
    parser.add_argument("--single-rows", type=int, default=5_000)
    arguments = parser.parse_args()
    rng = random.Random(7)
    rows = [{"a": f"k{n % 97}", "b": n // 97, "c": n % 3, "v": n} for n in range(arguments.rows)]
    chosen = rng.sample(rows, arguments.keys)
    keys = [[row["a"], row["b"], row["c"]] for row in chosen]
    objects = [{"a": row["a"], "b": row["b"], "c": row["c"]} for row in chosen]
    for url in arguments.url:
        async with websockets.connect(url, subprotocols=["json"], max_size=None) as socket:
            rpc = Rpc(socket)
            await rpc.call("signin", {"user": "root", "pass": "root"})
            await rpc.query(
                "DEFINE NAMESPACE IF NOT EXISTS repro; USE NS repro; DEFINE DATABASE IF NOT EXISTS loop;"
            )
            await rpc.call("use", "repro", "loop")
            version = await rpc.call("version")
            print(f"{url} {version}: {arguments.rows} rows, {arguments.keys} keys")
            for verb in ("SELECT id FROM", "DELETE"):
                for form in FORMS:
                    await rpc.query(
                        "REMOVE TABLE IF EXISTS t; DEFINE TABLE t SCHEMALESS;"
                        " INSERT INTO t $rows RETURN NONE;"
                        " DEFINE INDEX t_abc ON t FIELDS a, b, c UNIQUE;",
                        {"rows": rows},
                    )
                    sql = script(form, verb, arguments.keys)
                    variables = {"keys": keys, "objects": objects}
                    plan = ""
                    if not form.startswith("statements"):
                        plan = await explain(rpc, sql, variables)
                    started = time.perf_counter()
                    await rpc.query(sql, variables)
                    elapsed = time.perf_counter() - started
                    if verb != "DELETE":
                        await rpc.query(
                            "REMOVE TABLE IF EXISTS seen; "
                            + script(form, RECORDING, arguments.keys),
                            variables,
                        )
                        (found,) = await rpc.query("SELECT VALUE found FROM seen;")
                        selected = Counter(tuple(row) for rows in found for row in rows)
                        assert selected == Counter(map(tuple, keys)), (
                            "the loop's SELECT did not find every key exactly once"
                        )
                    (left,) = await rpc.query("SELECT a, b, c FROM t;")
                    remaining = {(row["a"], row["b"], row["c"]) for row in left}
                    deleted = {tuple(key) for key in keys} if verb == "DELETE" else set()
                    expected = {(row["a"], row["b"], row["c"]) for row in rows} - deleted
                    assert remaining == expected, (
                        len(expected - remaining),
                        len(remaining - expected),
                    )
                    print(f"  {verb.split()[0]:6} {form:27} {elapsed * 1000:9.1f} ms  {plan}")
            await rpc.query(
                "REMOVE TABLE IF EXISTS s; DEFINE TABLE s SCHEMALESS;"
                " INSERT INTO s $rows RETURN NONE; DEFINE INDEX s_k ON s FIELDS k;",
                {"rows": [{"k": n} for n in range(arguments.single_rows)]},
            )
            print(f"  single-column index on k, {arguments.single_rows} rows, $keys = [[1], [2]]:")
            for sql in SINGLE:
                print(f"    {sql}\n      {await explain(rpc, sql, {'keys': [[1], [2]]})}")


if __name__ == "__main__":
    asyncio.run(main())
```

</details>
