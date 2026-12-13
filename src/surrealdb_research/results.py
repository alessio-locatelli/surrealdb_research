import hashlib
import json
import platform
import statistics
import subprocess
from collections import defaultdict
from collections.abc import Iterable, Iterator, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import IO, Any, Final, Literal, NamedTuple

from surrealdb_research._types import NonNegativeFloat, NonNegativeInt

type Outcome = Literal["ok", "conflict", "error"]
type Check = Literal["pass", "fail", "skipped"]
GROUP_FIELDS: Final = (
    "run_id",
    "workload",
    "scale",
    "seed",
    "engine",
    "version",
    "scenario",
    "response_rows",
    "hubs",
    "batch_rows",
    "searches",
    "indexes",
    "coverage_plan",
    "keying",
    "key_order",
    "overlap",
    "refresh",
    "phase",
    "revision",
    "host",
)
ALWAYS_SHOWN: Final = frozenset({"workload", "engine", "phase"})
RUN_SETTINGS: Final = ("seed", "scale", "indexes", "keying")
CHECK_FIELDS: Final = (
    "run_id",
    "workload",
    *RUN_SETTINGS,
    "engine",
    "version",
    "key_order",
    "overlap",
    "revision",
    "host",
)
P95_MINIMUM_SAMPLES: Final = 20


def _default(value: object) -> object:
    if isinstance(value, datetime | date):
        return value.isoformat()
    return str(value)


def host_description() -> dict[str, object]:
    try:
        cpu = next(
            line.split(":", 1)[1].strip()
            for line in Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines()
            if line.startswith("model name")
        )
    except OSError, StopIteration:  # pragma: no cover - non-Linux hosts
        cpu = platform.processor()
    return {
        "cpu": cpu,
        "system": platform.platform(),
        "python": platform.python_version(),
    }


def code_revision() -> str:
    git = ("git", "-C", str(Path(__file__).parent))
    try:
        revision = subprocess.run(  # ruff: ignore[subprocess-without-shell-equals-true]
            [*git, "rev-parse", "HEAD"],
            capture_output=True,
            check=True,
            text=True,
        ).stdout.strip()
        dirty = subprocess.run(  # ruff: ignore[subprocess-without-shell-equals-true]
            [*git, "status", "--porcelain"], capture_output=True, check=True, text=True
        ).stdout
    except (
        OSError,
        subprocess.CalledProcessError,
    ):  # pragma: no cover - outside a Git checkout
        return "unknown"
    return f"{revision}-dirty" if dirty else revision


def lockfile_digest() -> str | None:
    path = Path(__file__).resolve().parents[2] / "uv.lock"
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except FileNotFoundError:  # pragma: no cover - installed without a source checkout
        return None


class Recorder:
    __slots__ = ("_stream", "run_id", "wrong_answers")

    def __init__(self, stream: IO[str], run_id: str) -> None:
        self._stream = stream
        self.run_id = run_id
        self.wrong_answers: NonNegativeInt = 0

    def write(self, kind: str, **fields: object) -> None:
        match kind, fields:
            case "check", {"wrong": int(wrong)} if wrong:
                self.wrong_answers += 1
            case "measurement", {"check": "fail"}:
                self.wrong_answers += 1
            case _:
                pass
        self._stream.write(
            json.dumps(
                {
                    "kind": kind,
                    "run_id": self.run_id,
                    "at": datetime.now(UTC),
                    **fields,
                },
                default=_default,
            )
            + "\n"
        )
        self._stream.flush()


def read_records(paths: Iterable[Path]) -> Iterator[dict[str, Any]]:
    for path in paths:
        text = path.read_text(encoding="utf-8")
        lines = text.splitlines()
        for number, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as error:
                if number == len(lines) and not text.endswith("\n"):
                    continue
                msg = f"{path}:{number}: not a JSON record: {error}"
                raise ValueError(msg) from error


def finished_runs(records: Iterable[dict[str, Any]]) -> frozenset[str]:  # empty without any
    return frozenset(record["run_id"] for record in records if record["kind"] == "finished")


def incomplete_runs(records: Sequence[dict[str, Any]]) -> list[str]:  # empty when all finished
    finished = finished_runs(records)
    return sorted(
        record["run_id"]
        for record in records
        if record["kind"] == "run" and record["run_id"] not in finished
    )


def labelled(records: Sequence[dict[str, Any]]) -> Iterator[dict[str, Any]]:
    finished = finished_runs(records)
    runs: dict[str, dict[str, Any]] = {}
    descriptions: dict[tuple[str, str], dict[str, Any]] = {}
    for record in records:
        match record["kind"]:
            case "run":
                if record["run_id"] in runs:
                    msg = f"run {record['run_id']} appears more than once"
                    raise ValueError(msg)
                runs[record["run_id"]] = record
            case "setup":
                descriptions[record["run_id"], record["engine"]] = record["description"]
            case "measurement" | "check" if record["run_id"] in finished:
                run = runs[record["run_id"]]
                host = run["host"]
                description = descriptions[record["run_id"], record["engine"]]
                yield {
                    **{field: run["settings"][field] for field in RUN_SETTINGS},
                    **record,
                    "version": description["version"],
                    "coverage_plan": description.get("coverage_plan", "default"),
                    "revision": run["revision"],
                    "host": f"{host['cpu']}, {host['system']}, Python {host['python']}",
                }
            case _:
                pass


class Summary(NamedTuple):
    group: tuple[object, ...]
    samples: NonNegativeInt
    valid: NonNegativeInt
    median_ms: NonNegativeFloat | None
    p95_ms: NonNegativeFloat | None
    minimum_ms: NonNegativeFloat | None
    maximum_ms: NonNegativeFloat | None
    server_median_ms: NonNegativeFloat | None
    failures: NonNegativeInt
    failed_median_ms: NonNegativeFloat | None
    retried: NonNegativeInt
    check_failures: NonNegativeInt
    unverified: NonNegativeInt


def _percentile(values: Sequence[float], fraction: float) -> float:
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * (position - lower)


def summarize(
    records: Sequence[dict[str, Any]],
) -> list[Summary]:  # empty without measurements of finished runs
    groups: dict[tuple[object, ...], list[dict[str, Any]]] = defaultdict(list)
    for record in labelled(records):
        if record["kind"] == "measurement" and not record["warmup"]:
            groups[tuple(record[field] for field in GROUP_FIELDS)].append(record)
    found = []
    for group, measured in sorted(groups.items(), key=lambda item: tuple(map(str, item[0]))):
        valid = [
            record for record in measured if record["outcome"] == "ok" and record["check"] == "pass"
        ]
        successful = [record["wall_ms"] for record in valid]
        server = [record["server_ms"] for record in valid if record["server_ms"] is not None]
        failed = [record["wall_ms"] for record in measured if record["outcome"] != "ok"]
        found.append(
            Summary(
                group=group,
                samples=len(measured),
                valid=len(valid),
                median_ms=statistics.median(successful) if successful else None,
                p95_ms=_percentile(successful, 0.95)
                if len(successful) >= P95_MINIMUM_SAMPLES
                else None,
                minimum_ms=min(successful) if successful else None,
                maximum_ms=max(successful) if successful else None,
                server_median_ms=statistics.median(server) if server else None,
                failures=len(failed),
                failed_median_ms=statistics.median(failed) if failed else None,
                retried=sum(record["attempts"] > 1 for record in measured),
                check_failures=sum(
                    record["outcome"] == "ok" and record["check"] == "fail" for record in measured
                ),
                unverified=sum(
                    record["outcome"] == "ok" and record["check"] == "skipped"
                    for record in measured
                ),
            )
        )
    return found


def _milliseconds(value: float | None) -> str:
    if value is None:
        return "-"
    return f"{value:,.0f}" if value >= 100 else f"{value:.1f}"


def markdown(summaries: Sequence[Summary]) -> str:
    shown = [
        position
        for position, field in enumerate(GROUP_FIELDS)
        if field in ALWAYS_SHOWN or len({summary.group[position] for summary in summaries}) > 1
    ]
    constant = [
        f"- {GROUP_FIELDS[position]}: {summaries[0].group[position]}"
        for position in range(len(GROUP_FIELDS) if summaries else 0)
        if position not in shown
    ]
    header = (
        *(GROUP_FIELDS[position] for position in shown),
        "n",
        "valid",
        "median ms",
        "p95 ms",
        "min ms",
        "max ms",
        "server median ms",
        "failed",
        "failed median ms",
        "retried",
        "wrong",
        "unverified",
    )
    lines = [*constant, *([""] if constant else []), "| " + " | ".join(header) + " |"]
    lines.append("|" + "---|" * len(header))
    for summary in summaries:
        cells = [
            "" if summary.group[position] is None else str(summary.group[position])
            for position in shown
        ]
        cells += [
            str(summary.samples),
            str(summary.valid),
            _milliseconds(summary.median_ms),
            _milliseconds(summary.p95_ms),
            _milliseconds(summary.minimum_ms),
            _milliseconds(summary.maximum_ms),
            _milliseconds(summary.server_median_ms),
            str(summary.failures),
            _milliseconds(summary.failed_median_ms),
            str(summary.retried),
            str(summary.check_failures),
            str(summary.unverified),
        ]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


def check_markdown(records: Sequence[dict[str, Any]]) -> str:
    totals: dict[tuple[object, ...], list[int]] = defaultdict(lambda: [0, 0, 0])
    for record in labelled(records):
        if record["kind"] == "check":
            counts = totals[tuple(record[field] for field in CHECK_FIELDS)]
            counts[0] += 1
            counts[1] += record["keys"]
            counts[2] += record["wrong"]
    shown = [
        position
        for position, field in enumerate(CHECK_FIELDS)
        if field in ALWAYS_SHOWN or len({group[position] for group in totals}) > 1
    ]
    constant = [
        f"- {CHECK_FIELDS[position]}: {next(iter(totals))[position]}"
        for position in range(len(CHECK_FIELDS) if totals else 0)
        if position not in shown
    ]
    header = (
        *(CHECK_FIELDS[position] for position in shown),
        "checks",
        "rows, keys or groups checked",
        "wrong",
    )
    lines = [*constant, *([""] if constant else []), "| " + " | ".join(header) + " |"]
    lines.append("|" + "---|" * len(header))
    for group, (checks, keys, wrong) in sorted(
        totals.items(), key=lambda item: tuple(map(str, item[0]))
    ):
        cells = ["" if group[position] is None else str(group[position]) for position in shown]
        lines.append("| " + " | ".join([*cells, str(checks), str(keys), str(wrong)]) + " |")
    incomplete = incomplete_runs(records)
    if incomplete:
        lines.extend(["", "Incomplete runs, excluded from comparative tables:", ""])
        for run_id in incomplete:
            run_records = [record for record in records if record["run_id"] == run_id]
            status = next(
                (record["status"] for record in run_records if record["kind"] == "aborted"),
                "termination unrecorded",
            )
            lines.append(f"- {run_id} ({status})")
            for record in run_records:
                if record["kind"] == "check" and record["wrong"]:
                    lines.append(
                        f"  - {record['engine']} {record['workload']}, round {record['repeat']}:"
                        f" {record['wrong']} wrong out of {record['keys']} checked"
                    )
                elif record["kind"] == "measurement" and record["check"] == "fail":
                    lines.append(
                        f"  - {record['engine']} {record['workload']}/{record['phase']},"
                        f" round {record['repeat']}: {record['detail'] or 'check failed'}"
                    )
    return "\n".join(lines) + "\n"
