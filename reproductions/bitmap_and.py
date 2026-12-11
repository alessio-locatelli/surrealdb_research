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
