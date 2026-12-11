# Draft: surrealdb.py issue — CBOR decoding dominates the client time of bulk reads

- Destination: <https://github.com/surrealdb/surrealdb.py/issues/new?template=bug_report.yml> (no performance template exists; the bug template is the closest).
- Status: draft, not posted.
- Duplicate search (2026-12-10): searched open and closed issues for "cbor", "decode", "performance" and "slow". No issue covers decoding speed. Neither `main` at d86e7ef (2026-12-04) nor the `[Unreleased]` section of `CHANGELOG.md` changes `src/surrealdb/data/_decoder.py`.

---

**Title:** Decoding CBOR responses takes most of the client time of bulk reads (about 1.6 s for 50,000 records, 32 MB)

### Describe the bug

Reading 50,000 records through `AsyncSurreal.query_raw()` without streaming takes about 1.7 s of client wall time, while the server reports 0.09 s for the statement. Nearly all of the client time is spent in `surrealdb.data.cbor.decode()`, the strict pure-Python decoder in `src/surrealdb/data/_decoder.py`: decoding the same captured response again takes 1.48 s, and under `cProfile` `decode()` accounts for about 97 % of the profiled time of the query (4.6 s of 4.8 s, both inflated by the profiler).

For comparison, the compiled decoder of cbor2 6.3.0 decodes the same response, with a Python `tag_hook` that builds the SDK's own types for the tags in it (6, 8 and 12), in 0.70 s, and the result compares equal (`==`) to the SDK's. With a hook that leaves the tag payloads as they are, cbor2 takes 0.18 s, so a large part of the remaining 0.70 s is building `RecordID` and `PreciseDatetime` objects in Python.

The same decoder also dominated a filtered read in an application replay of mine against a local SurrealDB 3.3.5: reading about 43,000 rows changed since a timestamp took 28 to 32 % less wall time as one query than as 85 application-level pages of 512 rows, and in both forms the SDK's CBOR decoder was the largest single cost of the read in a profile. That replay's data and code are not public, so the script below is the reproducible evidence.

I am not suggesting cbor2 specifically; the SDK's decoder is stricter than cbor2 (it rejects integers outside i64, duplicate keys and unknown tags), and a replacement would have to keep that. The comparison only shows how much of the time is the decoder's rather than the transport's or the server's.

Measurements with surrealdb 3.0.0 on Python 3.15.2 against SurrealDB 4.1.0 on SurrealKV (Docker, 2 CPUs), 5 runs per mode, alternating which mode goes first, `SELECT * FROM route_plan` over 50,000 schemaless records with 20 fields each besides the record id (5 datetimes; 7 strings, including one of 150–450 characters and one that is null in about half of the records; 6 numbers; 2 booleans), 32.3 MB of CBOR without streaming. The records have one synthetic shape; a payload with more tags per record, or fewer, would shift the shares below. To keep the frames for decoding them again, the script wraps the SDK's frame router so that it also appends each incoming frame to a list; the timed queries include that append.

| Path                                   | Client wall time, median (min–max) | Server statement time, median |
| -------------------------------------- | ---------------------------------- | ----------------------------- |
| `streaming=True` (default, 202 frames) | 1.58 s (1.50–1.73)                 | 0.33 s                        |
| `streaming=False` (1 frame)            | 1.67 s (1.59–1.80)                 | 0.09 s                        |

| Decoding the captured 32.3 MB non-streaming response again, 5 rounds in rotating order, each keeping its values | Time, median (min–max) |
| --------------------------------------------------------------------------------------------------------------- | ---------------------- |
| `surrealdb.data.cbor.decode(frame, v2=True)`                                                                    | 1.48 s (1.43–1.62)     |
| `cbor2.loads(frame, tag_hook=…)` building the SDK's types, equal result                                         | 0.70 s (0.69–0.85)     |
| `cbor2.loads(frame, tag_hook=…)` keeping tag payloads                                                           | 0.18 s (0.18–0.31)     |

The 202 frames captured with streaming decode in 1.64 s, 0.73 s and 0.23 s. SurrealDB 4.0.2 gives the same client times (1.58 s and 1.68 s).

Possible directions, none of which I have measured: an optional compiled decoder (the repository already builds a Rust extension with maturin and PyO3 in `embedded/`, the optional `surrealdb-embedded` package), cheaper construction of `PreciseDatetime` and `RecordID`, or decoding a result row by row so that a stream's consumer can start before the whole response is decoded.

### Steps to reproduce

1. Start a server: `docker run --rm --user root -p 127.0.0.1:8000:8000 surrealdb/surrealdb:v4.1.0 start --user root --pass root 'surrealkv:/data/database?sync=every'`. With `memory` instead of the SurrealKV path, the decoders get the same kind of response, but the server's statement times differ from those above.
2. Run the script below with `uv run sdk_decode.py ws://127.0.0.1:8000/rpc`. It inserts 50,000 deterministic synthetic records into `repro`/`decode`/`route_plan`, times `SELECT * FROM route_plan` with streaming on and off, profiles one query, and then decodes the responses captured in each mode again with the SDK and with cbor2, in rotating order over `--repeats` rounds. It stops with an error unless cbor2 with the SDK's types gives a result equal to the SDK's. Run it only against a disposable server: it removes and recreates the table `route_plan` in namespace `repro`, database `decode`.

<details>
<summary>sdk_decode.py</summary>

```python
# /// script
# requires-python = ">=3.12"
# dependencies = ["surrealdb==3.0.0", "cbor2==6.3.0"]
# ///
import argparse
import asyncio
import cProfile
import pstats
import random
import re
import statistics
import string
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import cbor2
from surrealdb import AsyncSurreal, RecordID
from surrealdb.data.cbor import decode
from surrealdb.data.types.datetime import PreciseDatetime

REFERENCE = datetime(2026, 12, 1, tzinfo=UTC)


def rows(count: int, seed: int) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    codes = ["".join(rng.choices(string.ascii_uppercase, k=3)) for _ in range(80)]
    found = []
    for n in range(count):
        depart = REFERENCE + timedelta(minutes=5 * rng.randrange(60 * 24 * 60))
        arrive = depart + timedelta(minutes=rng.randrange(45, 900))
        found.append(
            {
                "origin": rng.choice(codes),
                "destination": rng.choice(codes),
                "depart_utc": depart,
                "arrive_utc": arrive,
                "depart_local": depart + timedelta(hours=rng.randrange(-5, 6)),
                "arrive_local": arrive + timedelta(hours=rng.randrange(-5, 6)),
                "written_at": REFERENCE - timedelta(seconds=rng.randrange(86_400)),
                "operator": "".join(rng.choices(string.ascii_uppercase, k=2)),
                "number": rng.randrange(1, 9999),
                "price": round(rng.uniform(15, 900), 2),
                "base_price": round(rng.uniform(15, 900), 2),
                "duration_m": rng.randrange(45, 900),
                "distance_km": round(rng.uniform(100, 5000), 1),
                "departing": rng.random() < 0.5,
                "arriving": rng.random() < 0.5,
                "currency": rng.choice(["EUR", "GBP", "PLN", "USD"]),
                "provider": "synthetic",
                "via": rng.choice([None, rng.choice(codes)]),
                "link": "https://example.invalid/"
                + "".join(rng.choices(string.ascii_letters, k=rng.randrange(150, 450))),
                "n": n,
            }
        )
    return found


def tag_hook(tag: cbor2.CBORTag, _immutable: bool) -> object:
    if tag.tag == 6:
        return None
    if tag.tag == 8:
        table, key = tag.value
        return RecordID(table, key)
    if tag.tag == 12:
        seconds, nanos = (list(tag.value) + [0, 0])[:2]
        return PreciseDatetime.from_seconds_and_nanos(seconds, nanos)
    raise ValueError(f"unhandled tag {tag.tag}")


async def open_connection(url: str, *, streaming: bool) -> Any:
    connection = AsyncSurreal(url, streaming=streaming)
    await connection.connect()
    await connection.signin({"username": "root", "password": "root"})
    await connection.query(
        "DEFINE NAMESPACE IF NOT EXISTS repro; USE NS repro; DEFINE DATABASE IF NOT EXISTS decode;"
    )
    await connection.use("repro", "decode")
    route = connection._route_frame  # ruff: ignore[private-member-access]
    connection.captured = []

    def capture(frame: Any) -> None:
        connection.captured.append(frame)
        route(frame)

    connection._route_frame = capture  # ruff: ignore[private-member-access]
    return connection


UNITS = {"ns": 1e-9, "\u00b5s": 1e-6, "us": 1e-6, "ms": 1e-3, "s": 1.0, "m": 60.0, "h": 3600.0}
PART = re.compile(r"(\d+(?:\.\d+)?)(ns|\u00b5s|us|ms|s|m|h)")


def seconds_of(duration: str) -> float:
    if not re.fullmatch(f"(?:{PART.pattern})+", duration):
        raise ValueError(duration)
    return sum(float(amount) * UNITS[unit] for amount, unit in PART.findall(duration))


def spread(values: list[float]) -> str:
    return (
        f"median {statistics.median(values):.3f} s (min {min(values):.3f}, max {max(values):.3f})"
    )


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url", help="for example ws://127.0.0.1:8000/rpc")
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--repeats", type=int, default=5)
    arguments = parser.parse_args()
    seeded = rows(arguments.rows, 1)
    connections = {
        streaming: await open_connection(arguments.url, streaming=streaming)
        for streaming in (True, False)
    }
    await connections[True].query(
        "REMOVE TABLE IF EXISTS route_plan; DEFINE TABLE route_plan SCHEMALESS;"
    )
    for start in range(0, len(seeded), 1000):
        await connections[True].query(
            "INSERT INTO route_plan $rows RETURN NONE;", {"rows": seeded[start : start + 1000]}
        )
    version = await connections[True].version()
    modes = list(connections)
    walls: dict[bool, list[float]] = {mode: [] for mode in modes}
    servers: dict[bool, list[float]] = {mode: [] for mode in modes}
    frames: dict[bool, list[bytes]] = {}
    for repeat in range(arguments.repeats):
        for streaming in modes[repeat % 2 :] + modes[: repeat % 2]:
            connection = connections[streaming]
            connection.captured.clear()
            started = time.perf_counter()
            response = await connection.query_raw("SELECT * FROM route_plan;")
            walls[streaming].append(time.perf_counter() - started)
            if len(response["result"][0]["result"]) != len(seeded):
                raise SystemExit(f"streaming={streaming}: wrong number of rows")
            servers[streaming].append(seconds_of(response["result"][0]["time"]))
            frames[streaming] = list(connection.captured)
    for streaming in modes:
        profile = cProfile.Profile()
        profile.enable()
        await connections[streaming].query_raw("SELECT * FROM route_plan;")
        profile.disable()
        stats = pstats.Stats(profile)
        total = stats.total_tt  # type: ignore[attr-defined]
        decoding = sum(
            timing[3]
            for (filename, _, name), timing in stats.stats.items()  # type: ignore[attr-defined]
            if name == "decode" and filename.endswith("data/cbor.py")
        )
        captured = frames[streaming]
        print(
            f"{version} streaming={streaming}: {len(seeded)} rows, {len(captured)} frames,"
            f" {sum(map(len, captured)) / 1e6:.1f} MB; {arguments.repeats} runs, alternating"
            f" which mode goes first; client wall {spread(walls[streaming])};"
            f" server time {spread(servers[streaming])}; profiled: decode() {decoding:.2f} s"
            f" of {total:.2f} s"
        )
        await connections[streaming].close()
    decoders = {
        "SDK decode()": lambda frame: decode(frame, v2=True),
        "cbor2 6.3.0 (compiled), Python tag hook building the SDK's types": lambda frame: (
            cbor2.loads(frame, tag_hook=tag_hook)
        ),
        "cbor2 6.3.0 (compiled), hook keeping tag payloads": lambda frame: cbor2.loads(
            frame, tag_hook=lambda tag, _immutable: tag.value
        ),
    }
    labels = list(decoders)
    for streaming in modes:
        captured = frames[streaming]
        reference = [decode(frame, v2=True) for frame in captured]
        if [cbor2.loads(frame, tag_hook=tag_hook) for frame in captured] != reference:
            raise SystemExit(f"streaming={streaming}: cbor2 with the SDK's types differs")
        seconds: dict[str, list[float]] = {label: [] for label in labels}
        for round_ in range(arguments.repeats):
            for label in labels[round_ % len(labels) :] + labels[: round_ % len(labels)]:
                started = time.perf_counter()
                decoded = [decoders[label](frame) for frame in captured]
                seconds[label].append(time.perf_counter() - started)
                del decoded
        print(
            f"decoding the {len(captured)} frame(s) captured with streaming={streaming} again,"
            f" {arguments.repeats} rounds in rotating order, every decoder keeping its decoded"
            " values; cbor2 with the SDK's types returned a result equal to the SDK's"
        )
        for label in labels:
            print(f"  {label}: {spread(seconds[label])}")


if __name__ == "__main__":
    asyncio.run(main())
```

</details>

### Expected behaviour

The SDK decodes responses considerably faster while keeping its types and its validation, so that bulk reads from Python spend less of their time in the client's decoder.

### SurrealDB version

4.1.0 for linux on x86_64 (Docker image `surrealdb/surrealdb:v4.1.0`); also 4.0.2.

### surrealdb.py version

3.0.0 (the latest release on PyPI on 2026-12-10), Python 3.15.2, on an 8-thread AMD Ryzen 3 210 under Linux 7.3.
