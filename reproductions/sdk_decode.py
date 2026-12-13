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
from operator import itemgetter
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
    expected = [
        {field: value for field, value in row.items() if value is not None} for row in seeded
    ]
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
            statement_result = response["result"][0]
            selected = sorted(
                (
                    {field: value for field, value in row.items() if field != "id"}
                    for row in statement_result["result"]
                ),
                key=itemgetter("n"),
            )
            if selected != expected:
                raise SystemExit(f"streaming={streaming}: selected rows differ from seeded rows")
            servers[streaming].append(seconds_of(statement_result["time"]))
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
