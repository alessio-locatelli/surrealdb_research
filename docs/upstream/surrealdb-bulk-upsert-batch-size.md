# Draft — Large duplicate-key updates scale superlinearly on SurrealKV

- Destination is the [SurrealDB bug tracker](https://github.com/surrealdb/surrealdb/issues/new?template=1-bug.yml).
- A search on 2026-12-12 found no matching issue or fix in `surrealdb/surrealdb` or `surrealdb/surrealkv` using bulk upsert, batch size, duplicate-key update, and savepoint rollback terms. [#7744](https://github.com/surrealdb/surrealdb/issues/7744) covers per-statement CPU overhead in memory. [#7469](https://github.com/surrealdb/surrealdb/issues/7469) covers savepoint release after successful writes.
- The development check used the latest official nightly available on 2026-12-12. The public GitHub `main` ref and the rolling `:main` image both predated that build.

---

### What component does this affect?

SurrealDB Server with SurrealKV.

### Describe the bug

Updating 5,000 existing records with one `INSERT … ON DUPLICATE KEY UPDATE` took 2.3 times the server time of five sequential 1,000-row statements that committed separately. Five statements inside one explicit transaction took about as long as the single statement. The input consists of two integers per row, with a unique index on the conflict key `k` and a standard secondary index on the updated value `v`.

Median server milliseconds (min–max), five trials on an AMD Ryzen 3 210 with 2 CPUs and 8 GiB per container. The script sums SurrealDB's reported statement durations, including any durations returned for transaction control, and verifies every stored key and value after each trial. It recreates the table for each trial and reuses the same store. The SurrealKV servers use `sync=every`.

| Server and workload                                        | One 5,000-row statement |  Five commits | Five statements in one transaction |
| ---------------------------------------------------------- | ----------------------: | ------------: | ---------------------------------: |
| 4.1.0, SurrealKV, indexed updates                          |           535 (518–543) | 229 (218–231) |                      539 (525–581) |
| 4.2.0-nightly+20261211.ea14131, SurrealKV, indexed updates |           522 (509–529) | 229 (223–337) |                      536 (522–553) |
| 4.1.0, memory, indexed updates                             |           145 (144–148) | 149 (141–151) |                      150 (146–152) |
| 4.1.0, SurrealKV, updates to unindexed `v`                 |           213 (203–224) | 148 (142–162) |                                  — |
| 4.1.0, SurrealKV, fresh inserts with both indexes          |            100 (97–103) | 107 (100–111) |                                  — |

Doubling the batch to 10,000 rows on 4.1.0 with SurrealKV raised the median for one indexed update statement from 535 to 2,125 ms (3.97×). One fresh insert with both indexes rose from 100 to 228 ms (2.29×).

In 4.1.0, the [insert retry path](https://docs.rs/crate/surrealdb-core/4.1.0/source/src/exec/vm/ir_lower/write_stmt.rs#347) rolls back the failed create attempt before retrying as an update. The [SurrealKV adapter](https://docs.rs/crate/surrealdb-kvs-surrealkv/4.1.0/source/src/lib.rs#1591) delegates to [`Transaction::rollback_to_savepoint` in SurrealKV 1.4.0](https://docs.rs/crate/surrealkv/1.4.0/source/src/transaction.rs#1542). Each rollback walks the entire pending write set several times, even though it only needs to undo changes since the last savepoint. That yields quadratic rollback work when each conflicting row adds distinct entries to the transaction's write set. An index on the updated field adds pending writes per row. The benchmark measures total statement time. This source-code path is a likely explanation for the observed superlinear cost and the larger gap with the index.

### Steps to reproduce

Start a disposable local server with an empty SurrealKV store.

```sh
docker run -d --rm --name upsert-repro --user root --cpus 2 --memory 8g \
  -p 127.0.0.1:8000:8000 surrealdb/surrealdb:v4.1.0 \
  start --bind 0.0.0.0:8000 --user root --pass root 'surrealkv:/tmp/db?sync=every'
```

Once the server is ready, save the script as `bulk_upsert.py` and run `python3 bulk_upsert.py` with Python 3.12 or newer. Pass `--rows 10000` for the scaling check. The script uses HTTP JSON-RPC and creates and removes a uniquely named namespace on the local server. Stop the container with `docker stop upsert-repro`.

For the tested nightly, use image `surrealdb/surrealdb@sha256:6dd1aebc0e3e0779fffe9f61c46b78ad44dedd3d59579178de7dcee4f23ca4cc`. For the in-memory control, use the stable image and pass `memory` as the storage argument.

```python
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
```

### Expected behaviour

Updating distinct duplicate keys in one transaction should scale approximately with the number of rows and indexes changed. Undoing a failed create should take work proportional to what that attempt changed, so that applications can retain atomicity for the full batch.

### SurrealDB version

4.1.0 stable and 4.2.0-nightly+20261211.ea14131, Linux x86-64.
