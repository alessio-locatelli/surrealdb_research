import argparse
import asyncio
import enum
import getpass
import ipaddress
import math
import os
import sys
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Final
from urllib.parse import urlsplit

import psycopg
from psycopg.conninfo import conninfo_to_dict

from surrealdb_research._types import NonNegativeInt
from surrealdb_research.dataset import Scale, Scenario, Universe
from surrealdb_research.engines.base import Engine, EngineError, IndexSet, OutcomeUnknownError
from surrealdb_research.engines.postgres import PostgresEngine
from surrealdb_research.engines.surreal import Keying, SurrealEngine
from surrealdb_research.results import (
    Recorder,
    check_markdown,
    code_revision,
    host_description,
    lockfile_digest,
    markdown,
    read_records,
    summarize,
)
from surrealdb_research.workloads import (
    Dataset,
    KeyOrder,
    Settings,
    StateError,
    make_dataset,
    prepare,
    require_roundtrip_capacity,
    require_upsert_capacity,
    run_concurrent_reads,
    run_concurrent_upserts,
    run_roundtrips,
    run_steady_state,
)

DEFAULT_ENGINES: Final = {
    "postgres-18": "postgresql://postgres@127.0.0.1:55432/postgres",
    "surrealdb-3.3": "ws://127.0.0.1:18335/rpc",
    "surrealdb-3.3-surrealkv": "ws://127.0.0.1:18337/rpc",
    "surrealdb-4.0": "ws://127.0.0.1:18402/rpc",
    "surrealdb-4.1": "ws://127.0.0.1:18410/rpc",
    "surrealdb-4.1-memory": "ws://127.0.0.1:18411/rpc",
}

LOCAL_HOSTS: Final = frozenset({"localhost"})
POSTGRES_SCHEMES: Final = frozenset({"postgresql", "postgres"})
SURREAL_SCHEMES: Final = frozenset({"ws", "wss"})


def bounded[N: (int, float)](
    convert: Callable[[str], N], *, minimum: N, maximum: N | None = None
) -> Callable[[str], N]:
    def parse(text: str) -> N:
        try:
            value = convert(text)
        except ValueError:
            msg = f"invalid number: {text!r}"
            raise argparse.ArgumentTypeError(msg) from None
        if not minimum <= value <= (math.inf if maximum is None else maximum):
            upper = "" if maximum is None else f" and at most {maximum}"
            msg = f"must be at least {minimum}{upper}: {text}"
            raise argparse.ArgumentTypeError(msg)
        return value

    return parse


POSITIVE: Final = bounded(int, minimum=1)
NON_NEGATIVE: Final = bounded(int, minimum=0)
FRACTION: Final = bounded(float, minimum=0.0, maximum=1.0)


def is_local(url: str) -> bool:
    return is_local_host(urlsplit(url).hostname or "")


def is_local_host(host: str) -> bool:
    if host in LOCAL_HOSTS:
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def is_postgres(url: str) -> bool:
    return urlsplit(url).scheme in POSTGRES_SCHEMES


def on_this_machine(url: str) -> bool:
    if not is_postgres(url):
        return is_local(url)
    host = postgres_target(url)[1]
    return host == "localhost" or host.startswith("/")


def endpoint(url: str) -> str:
    if is_postgres(url):
        _, host, port, database = postgres_target(url)
        return f"postgresql://{host}:{port}/{database}"
    parts = urlsplit(url)
    suffix = "" if parts.port is None else f":{parts.port}"
    return f"{parts.scheme}://{parts.hostname or ''}{suffix}{parts.path}"


class Workload(enum.StrEnum):
    ROUNDTRIP = "roundtrip"
    CONCURRENT_READS = "concurrent-reads"
    CONCURRENT_UPSERTS = "concurrent-upserts"
    STEADY_STATE = "steady-state"


def engine_from(
    specification: str, keying: Keying, *, allow_remote: bool = False, hub_index: bool = False
) -> Engine:
    name, _, url = specification.partition("=")
    if not url:
        try:
            url = DEFAULT_ENGINES[name]
        except KeyError:
            msg = f"unknown engine {name!r}; use NAME=URL or one of {', '.join(DEFAULT_ENGINES)}"
            raise argparse.ArgumentTypeError(msg) from None
    try:
        scheme = urlsplit(url).scheme
    except ValueError:
        msg = f"{name}: invalid connection URL"
        raise argparse.ArgumentTypeError(msg) from None
    if scheme not in POSTGRES_SCHEMES | SURREAL_SCHEMES:
        msg = f"{name}: unsupported URL scheme {scheme!r}; use postgresql:// or ws://"
        raise argparse.ArgumentTypeError(msg)
    try:
        local = on_this_machine(url)
    except argparse.ArgumentTypeError as error:
        msg = f"{name}: {error}"
        raise argparse.ArgumentTypeError(msg) from None
    if not local and not allow_remote:
        msg = (
            f"{name} is not on this machine; a run drops and recreates its table,"
            " so pass --allow-remote to use a disposable remote database"
        )
        raise argparse.ArgumentTypeError(msg)
    if is_postgres(url):
        if keying is Keying.RECORD_ID:
            msg = f"{name}: --keying record-id requires SurrealDB engines"
            raise argparse.ArgumentTypeError(msg)
        return PostgresEngine(name, url)
    return SurrealEngine(name, url, keying, hub_index=hub_index)


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="surrealdb-research")
    commands = root.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run a workload and append JSON lines to a results file")
    run.add_argument("workload", type=Workload, choices=list(Workload))
    run.add_argument(
        "--engine",
        action="append",
        required=True,
        help="NAME or NAME=URL; repeat for each engine",
    )
    run.add_argument("--scale", type=Scale, choices=list(Scale), default=Scale.SMALL)
    run.add_argument("--seed", type=int, default=20261201)
    run.add_argument("--indexes", type=IndexSet, choices=list(IndexSet), default=IndexSet.FULL)
    run.add_argument("--keying", type=Keying, choices=list(Keying), default=Keying.INDEX)
    run.add_argument(
        "--surreal-coverage-hub-index",
        action="store_true",
        help="restrict SurrealDB coverage to its origin or destination index",
    )
    run.add_argument(
        "--scenario",
        type=Scenario,
        choices=list(Scenario),
        nargs="+",
        default=[Scenario.INSERT],
    )
    run.add_argument("--key-order", type=KeyOrder, choices=list(KeyOrder), default=KeyOrder.SORTED)
    run.add_argument("--hubs", type=POSITIVE, default=3)
    run.add_argument("--response-rows", type=POSITIVE, default=1_000)
    run.add_argument("--batch-rows", type=POSITIVE, default=1_000)
    run.add_argument("--repeats", type=POSITIVE, default=10)
    run.add_argument("--warmup", type=NON_NEGATIVE, default=1)
    run.add_argument("--searches", type=POSITIVE, default=6)
    run.add_argument("--overlap", type=FRACTION, nargs="+", default=[0.0, 0.5, 1.0])
    run.add_argument("--cycles", type=POSITIVE, default=5)
    run.add_argument("--refresh", type=FRACTION, default=0.3)
    run.add_argument(
        "--allow-remote",
        action="store_true",
        help="allow engines that are not on this machine; their table is dropped and recreated",
    )
    run.add_argument("--output", type=Path, default=Path("results"))
    summary = commands.add_parser("summarize", help="print Markdown tables of JSON-lines results")
    summary.add_argument("paths", type=Path, nargs="+")
    return root


DEFAULT_PORTS: Final = {
    "postgresql": 5432,
    "ws": 80,
    "wss": 443,
}


def target(url: str) -> tuple[str, str, int | None, str]:
    if is_postgres(url):
        return postgres_target(url)
    parts = urlsplit(url)
    host = "localhost" if is_local(url) else (parts.hostname or "")
    return "surrealdb", host, parts.port or DEFAULT_PORTS[parts.scheme], ""


def libpq_setting(parameters: Mapping[str, object], *keys: tuple[str, str]) -> str:
    for key, variable in keys:
        for source, name in ((parameters, key), (os.environ, variable)):
            try:
                value = source[name]
            except KeyError:
                continue
            if value:
                return str(value)
    return ""


def postgres_target(url: str) -> tuple[str, str, int | None, str]:
    try:
        parameters = conninfo_to_dict(url)
    except psycopg.ProgrammingError, UnicodeDecodeError:
        msg = "invalid PostgreSQL connection URL"
        raise argparse.ArgumentTypeError(msg) from None
    if libpq_setting(parameters, ("service", "PGSERVICE")):
        msg = "connection services are not supported; give the host in the URL"
        raise argparse.ArgumentTypeError(msg)
    hostaddr = libpq_setting(parameters, ("hostaddr", "PGHOSTADDR"))
    host = libpq_setting(parameters, ("host", "PGHOST"))
    port = libpq_setting(parameters, ("port", "PGPORT"))
    if any("," in setting for setting in (hostaddr, host, port)):
        msg = "several hosts or ports are not supported"
        raise argparse.ArgumentTypeError(msg)
    try:
        port_number = int(port or DEFAULT_PORTS["postgresql"])
    except ValueError:
        msg = "PostgreSQL port must be an integer"
        raise argparse.ArgumentTypeError(msg) from None
    host = (hostaddr or host).lower()
    database = libpq_setting(parameters, ("dbname", "PGDATABASE"), ("user", "PGUSER"))
    return (
        "postgresql",
        host if host.startswith("/") else "localhost" if not host or is_local_host(host) else host,
        port_number,
        database or getpass.getuser(),
    )


def require_distinct_targets(engines: Sequence[Engine]) -> None:
    targets = Counter(target(engine.url) for engine in engines)
    shared = sorted(engine.name for engine in engines if targets[target(engine.url)] > 1)
    if shared:
        msg = f"{', '.join(shared)} use the same database; each engine needs its own"
        raise argparse.ArgumentTypeError(msg)


def require_feasible(arguments: argparse.Namespace, universe: Universe) -> None:
    stops = len(universe.stops)
    searches = arguments.searches if arguments.workload is Workload.CONCURRENT_READS else 1
    if arguments.hubs * searches > stops:
        msg = (
            f"--hubs {arguments.hubs} for {searches} disjoint searches needs"
            f" {arguments.hubs * searches} stops, but the dataset has {stops}"
        )
        raise argparse.ArgumentTypeError(msg)


def engines_of(arguments: argparse.Namespace) -> list[Engine]:
    engines = [
        engine_from(
            specification,
            arguments.keying,
            allow_remote=arguments.allow_remote,
            hub_index=arguments.surreal_coverage_hub_index,
        )
        for specification in arguments.engine
    ]
    if arguments.surreal_coverage_hub_index and (
        arguments.indexes is IndexSet.KEY or all(is_postgres(engine.url) for engine in engines)
    ):
        msg = "--surreal-coverage-hub-index requires a SurrealDB engine and secondary indexes"
        raise argparse.ArgumentTypeError(msg)
    names = Counter(engine.name for engine in engines)
    repeated = sorted(name for name, count in names.items() if count > 1)
    if repeated:
        msg = f"engine names must be unique: {', '.join(repeated)}"
        raise argparse.ArgumentTypeError(msg)
    require_distinct_targets(engines)
    return engines


def require_distinct_periods(arguments: argparse.Namespace) -> None:
    for option, values in (("--scenario", arguments.scenario), ("--overlap", arguments.overlap)):
        repeated = sorted({str(value) for value in values if values.count(value) > 1})
        if repeated:
            msg = (
                f"{option} lists {', '.join(repeated)} more than once; each period starts"
                " from a different table state, so their measurements must not share a row"
            )
            raise argparse.ArgumentTypeError(msg)


def require_capacity(arguments: argparse.Namespace, dataset: Dataset, settings: Settings) -> None:
    checks = {
        Workload.ROUNDTRIP: partial(
            require_roundtrip_capacity, dataset, settings, arguments.scenario
        ),
        Workload.CONCURRENT_UPSERTS: partial(
            require_upsert_capacity, dataset, settings, arguments.searches, arguments.overlap
        ),
    }
    try:
        check = checks[arguments.workload]
    except KeyError:
        return
    try:
        check()
    except ValueError as error:
        msg = f"{arguments.workload} cannot start: {error}"
        raise argparse.ArgumentTypeError(msg) from None


def checked_dataset(arguments: argparse.Namespace, settings: Settings) -> Dataset:
    require_distinct_periods(arguments)
    if (
        settings.key_order is KeyOrder.SHUFFLED
        and arguments.workload is not Workload.CONCURRENT_UPSERTS
    ):
        msg = "--key-order shuffled requires concurrent-upserts"
        raise argparse.ArgumentTypeError(msg)
    dataset = make_dataset(settings.seed, settings.scale)
    require_feasible(arguments, dataset.universe)
    require_capacity(arguments, dataset, settings)
    return dataset


def settings_of(arguments: argparse.Namespace) -> Settings:
    return Settings(
        seed=arguments.seed,
        scale=arguments.scale,
        indexes=arguments.indexes,
        keying=arguments.keying,
        hubs=arguments.hubs,
        response_rows=arguments.response_rows,
        batch_rows=arguments.batch_rows,
        repeats=arguments.repeats,
        warmup=arguments.warmup,
        key_order=arguments.key_order,
    )


async def run(
    arguments: argparse.Namespace, engines: Sequence[Engine], settings: Settings, dataset: Dataset
) -> None:
    started = datetime.now(UTC)
    run_id = f"{started:%Y%m%dT%H%M%S%fZ}-{arguments.workload}"
    arguments.output.mkdir(parents=True, exist_ok=True)
    path = arguments.output / f"{run_id}.jsonl"
    concurrent = arguments.workload in {
        Workload.CONCURRENT_READS,
        Workload.CONCURRENT_UPSERTS,
    }
    with path.open("x", encoding="utf-8") as stream:
        recorder = Recorder(stream, run_id)
        recorder.write(
            "run",
            engines={engine.name: endpoint(engine.url) for engine in engines},
            settings=settings._asdict(),
            scenarios=arguments.scenario,
            workload=arguments.workload,
            searches=arguments.searches,
            overlap=arguments.overlap,
            cycles=arguments.cycles,
            refresh=arguments.refresh,
            host=host_description(),
            revision=code_revision(),
            lockfile_sha256=lockfile_digest(),
        )
        try:
            context = await prepare(
                engines, settings, recorder, arguments.searches if concurrent else 1, dataset
            )
            workloads = {
                Workload.ROUNDTRIP: partial(run_roundtrips, context, engines, arguments.scenario),
                Workload.CONCURRENT_READS: partial(
                    run_concurrent_reads, context, engines, arguments.searches
                ),
                Workload.CONCURRENT_UPSERTS: partial(
                    run_concurrent_upserts, context, engines, arguments.searches, arguments.overlap
                ),
                Workload.STEADY_STATE: partial(
                    run_steady_state, context, engines, arguments.cycles, arguments.refresh
                ),
            }
            await workloads[arguments.workload]()
        except asyncio.CancelledError:
            recorder.write("aborted", status="interrupted")
            raise
        except OutcomeUnknownError:
            recorder.write("aborted", status="outcome unknown")
            raise
        except StateError:
            status = "correctness failure" if recorder.wrong_answers else "execution failure"
            recorder.write("aborted", status=status)
            raise
        except EngineError:
            recorder.write("aborted", status="execution failure")
            raise
        else:
            recorder.write("finished")
        finally:
            for engine in engines:
                await engine.close()
    print(path)
    require_correct(path, recorder.wrong_answers)


def require_correct(path: Path, wrong_answers: NonNegativeInt) -> None:
    if wrong_answers:
        msg = f"{path}: {wrong_answers} measurements or checks found wrong answers"
        raise SystemExit(msg)


def main(argv: Sequence[str] | None = None) -> None:
    root = parser()
    arguments = root.parse_args(argv)
    if arguments.command == "run":
        try:
            engines = engines_of(arguments)
            settings = settings_of(arguments)
            dataset = checked_dataset(arguments, settings)
        except argparse.ArgumentTypeError as error:
            root.error(str(error))
        asyncio.run(run(arguments, engines, settings, dataset))
        return
    records = list(read_records(arguments.paths))
    sys.stdout.write(markdown(summarize(records)) + "\n" + check_markdown(records))
