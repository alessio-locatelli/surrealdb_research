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
