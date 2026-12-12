# /// script
# requires-python = ">=3.12"
# dependencies = []
# ///
import argparse
import json
import re
from base64 import b64encode
from http.client import HTTPConnection
from statistics import median
from typing import Any
from uuid import uuid4

INSERT = "INSERT INTO t ${batch} RETURN NONE;"
UPSERT = "INSERT INTO t ${batch} ON DUPLICATE KEY UPDATE v = $input.v RETURN NONE;"
UNITS = {"ns": 1e-6, "\u00b5s": 1e-3, "ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000}
DURATION = re.compile(r"(\d+(?:\.\d+)?)(ns|\u00b5s|ms|s|m|h)")


def milliseconds(duration: str) -> float:
    parts = DURATION.findall(duration)
    if "".join(value + unit for value, unit in parts) != duration or not parts:
        msg = f"Unexpected server duration {duration!r}"
        raise ValueError(msg)
    return sum(float(value) * UNITS[unit] for value, unit in parts)


def run(port: int, count: int, repeats: int) -> None:
    namespace = f"bulk_upsert_{uuid4().hex}"
    headers = {
        "Authorization": "Basic " + b64encode(b"root:root").decode("ascii"),
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Surreal-NS": namespace,
        "Surreal-DB": "repro",
    }
    connection = HTTPConnection("127.0.0.1", port, timeout=60)

    def rpc(method: str, *params: object) -> Any:
        connection.request(
            "POST", "/rpc", json.dumps({"method": method, "params": params}), headers
        )
        response = connection.getresponse()
        answer = json.loads(response.read())
        if response.status != 200 or "error" in answer:
            msg = f"{method}: HTTP {response.status}, {answer}"
            raise RuntimeError(msg)
        return answer["result"]

    def query(sql: str, **variables: object) -> list[dict[str, Any]]:
        statements = rpc("query", sql, variables)
        for statement in statements:
            if statement["status"] != "OK":
                raise RuntimeError(statement["result"])
        return statements

    seed = [{"k": k, "v": 0} for k in range(count)]
    expected = [{"k": k, "v": 1} for k in range(count)]
    batch_size = count // 5
    cases = (
        ("fresh inserts, indexed v", False, True, ("one", "five commits")),
        ("updates, unindexed v", True, False, ("one", "five commits")),
        ("updates, indexed v", True, True, ("one", "five commits", "five atomic")),
    )
    print(f"{rpc('version')}, {count:,} rows, {repeats} trials (server ms)")
    try:
        query(f"DEFINE NAMESPACE {namespace};")
        query("DEFINE DATABASE repro;")
        for label, update, indexed, modes in cases:
            samples: dict[str, list[float]] = {mode: [] for mode in modes}
            for trial in range(repeats):
                # Reverse case order on alternating trials.
                for mode in modes if trial % 2 == 0 else reversed(modes):
                    query(
                        "REMOVE TABLE IF EXISTS t; DEFINE TABLE t SCHEMALESS;"
                        " DEFINE INDEX by_k ON t FIELDS k UNIQUE;"
                        + (" DEFINE INDEX by_v ON t FIELDS v;" if indexed else "")
                    )
                    if update:
                        for start in range(0, count, batch_size):
                            query(
                                INSERT.format(batch="rows"), rows=seed[start : start + batch_size]
                            )
                    width = count if mode == "one" else batch_size
                    batches = {
                        f"rows{start}": expected[start : start + width]
                        for start in range(0, count, width)
                    }
                    if mode == "five atomic":
                        commands = " ".join(UPSERT.format(batch=name) for name in batches)
                        statements = query(f"BEGIN; {commands} COMMIT;", **batches)
                    else:
                        statements = [
                            statement
                            for name, rows in batches.items()
                            for statement in query(UPSERT.format(batch=name), **{name: rows})
                        ]
                    (stored,) = query("SELECT k, v FROM t ORDER BY k;")
                    if stored["result"] != expected:
                        msg = f"{label}, {mode}: stored rows differ from expected rows"
                        raise RuntimeError(msg)
                    samples[mode].append(sum(milliseconds(stmt["time"]) for stmt in statements))
            for mode, times in samples.items():
                print(
                    f"{label:25} {mode:12} {median(times):7.1f} ({min(times):.1f}-{max(times):.1f})"
                )
    finally:
        try:
            query(f"REMOVE NAMESPACE {namespace};")
        finally:
            connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Measure bulk upserts on a disposable local server."
    )
    parser.add_argument("--port", type=int, default=8000, help="loopback HTTP port (root/root)")
    parser.add_argument("--rows", type=int, default=5_000)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    if args.rows < 5 or args.rows % 5 or args.repeats < 1:
        parser.error("--rows must be a positive multiple of five and --repeats must be positive")
    run(args.port, args.rows, args.repeats)


if __name__ == "__main__":
    main()
