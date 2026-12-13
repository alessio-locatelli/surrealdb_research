import asyncio
import getpass
import json
from unittest.mock import AsyncMock
from urllib.parse import quote

import pytest
from faker import Faker

from surrealdb_research import cli
from surrealdb_research.cli import (
    endpoint,
    engine_from,
    main,
    parser,
    postgres_target,
    require_correct,
    require_distinct_targets,
)
from surrealdb_research.engines.base import EngineError, OutcomeUnknownError
from surrealdb_research.engines.postgres import PostgresEngine
from surrealdb_research.engines.surreal import Keying, SurrealEngine
from surrealdb_research.workloads import StateError
from tests.conftest import ENGINE_URLS

WORKLOAD_OPTIONS = {
    "roundtrip": [
        "--scenario",
        "insert",
        "mixed",
        "--response-rows",
        "40",
        "--surreal-coverage-hub-index",
    ],
    "concurrent-reads": ["--searches", "2"],
    "concurrent-upserts": [
        *("--searches", "2", "--response-rows", "20", "--overlap", "0", "1"),
        *("--key-order", "shuffled"),
    ],
    "steady-state": ["--cycles", "2", "--refresh", "0.1"],
}


@pytest.fixture
def results_directory(tmp_path):
    return tmp_path / "results"


def records_of(results_directory):
    (path,) = results_directory.glob("*.jsonl")
    return [json.loads(line) for line in path.read_text().splitlines()]


@pytest.mark.database
@pytest.mark.parametrize("workload", list(WORKLOAD_OPTIONS))
def test_workload_runs_and_verifies(workload, results_directory, capsys):
    main(
        [
            "run",
            workload,
            "--engine",
            f"postgres={ENGINE_URLS['postgres']}",
            "--engine",
            f"surrealdb={ENGINE_URLS['surrealdb']}",
            "--scale",
            "tiny",
            "--hubs",
            "1",
            "--repeats",
            "1",
            "--output",
            str(results_directory),
            *WORKLOAD_OPTIONS[workload],
        ]
    )

    records = records_of(results_directory)
    assert capsys.readouterr().out.strip().endswith(".jsonl")
    assert records[0]["kind"] == "run"
    assert records[-1]["kind"] == "finished"
    measurements = [record for record in records if record["kind"] == "measurement"]
    assert {record["engine"] for record in measurements} == {"postgres", "surrealdb"}
    assert all(record["outcome"] == "ok" for record in measurements)
    assert all(record["check"] != "fail" for record in measurements)
    assert all(record["wrong"] == 0 for record in records if record["kind"] == "check")

    main(["summarize", *map(str, results_directory.glob("*.jsonl"))])

    summary = capsys.readouterr().out
    assert "| workload | engine |" in summary
    assert "| postgres |" in summary


@pytest.mark.parametrize(
    ("specification", "kind"),
    [
        ("postgres-18", PostgresEngine),
        ("surrealdb-4.1", SurrealEngine),
        ("custom=postgresql://localhost/db", PostgresEngine),
        ("custom=ws://localhost:8000/rpc", SurrealEngine),
    ],
)
def test_engine_specifications(specification, kind):
    assert isinstance(engine_from(specification, Keying.INDEX), kind)


def test_unknown_engine_names_are_rejected():
    with pytest.raises(Exception, match="unknown engine"):
        engine_from("oracle", Keying.INDEX)


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ("ws://127.0.0.1:8000/rpc", "ws://localhost:8000/rpc"),
        ("postgresql://u@db.example.com/db", "postgresql://v@DB.example.com:5432/db"),
        ("ws://db.example.com/rpc", "ws://db.example.com:80/rpc"),
        ("wss://db.example.com/rpc", "wss://db.example.com:443/rpc"),
        ("postgresql://alice@db.example.com", "postgresql://bob@db.example.com/alice"),
        ("postgresql://db.example.com/x?dbname=y", "postgresql://db.example.com/y"),
    ],
)
def test_engines_sharing_a_database_are_rejected(first, second):
    engines = [
        engine_from(f"a={first}", Keying.INDEX, allow_remote=True),
        engine_from(f"b={second}", Keying.INDEX, allow_remote=True),
    ]

    with pytest.raises(Exception, match="a, b use the same database"):
        require_distinct_targets(engines)

    require_distinct_targets(engines[:1])


@pytest.mark.parametrize(
    "specification",
    [
        "custom=postgresql://db.example.com/db",
        "custom=postgresql://localhost/db?host=db.example.com",
        "custom=postgres://localhost/db?hostaddr=192.0.2.1",
        "custom=ws://203.0.113.7:8000/rpc",
    ],
)
def test_remote_engines_need_explicit_permission(specification):
    with pytest.raises(Exception, match="--allow-remote"):
        engine_from(specification, Keying.INDEX)

    assert engine_from(specification, Keying.INDEX, allow_remote=True).name == "custom"


@pytest.mark.parametrize(
    ("template", "recorded"),
    [
        ("postgresql://user:{}@host:5432/db", "postgresql://host:5432/db"),
        ("postgresql://host/db?password={}&sslmode=require", "postgresql://host:5432/db"),
        ("ws://host:8000/rpc?token={}", "ws://host:8000/rpc"),
    ],
)
def test_recorded_endpoints_drop_credentials(template, recorded):
    assert endpoint(template.format(Faker().pystr())) == recorded


@pytest.mark.parametrize(
    "option",
    [
        ["--batch-rows", "0"],
        ["--searches", "0"],
        ["--hubs", "-1"],
        ["--repeats", "-5"],
        ["--warmup", "-1"],
        ["--response-rows", "many"],
        ["--overlap", "1.5"],
        ["--refresh", "2.0"],
        ["--refresh", "-0.1"],
        ["--overlap", "nan"],
        ["--refresh", "inf"],
    ],
)
def test_out_of_range_options_are_rejected(option, capsys):
    with pytest.raises(SystemExit):
        parser().parse_args(["run", "roundtrip", "--engine", "postgres-18", *option])

    assert option[0] in capsys.readouterr().err


def test_postgres_databases_of_different_users_are_distinct():
    require_distinct_targets(
        [
            engine_from(
                f"{user}=postgresql://{user}@db.example.com", Keying.INDEX, allow_remote=True
            )
            for user in ("alice", "bob")
        ]
    )


def test_the_command_line_reports_shared_databases_as_a_usage_error(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(
            [
                *("run", "roundtrip"),
                *("--engine", "a=ws://127.0.0.1:18410/rpc"),
                *("--engine", "b=ws://localhost:18410/rpc"),
            ]
        )

    assert stopped.value.code == 2
    assert "use the same database" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("url", "environment", "expected"),
    [
        ("postgresql://u@h/db?dbname=other", {"PGDATABASE": "env"}, ("h", 5432, "other")),
        ("postgresql://u@h/db", {"PGDATABASE": "env"}, ("h", 5432, "db")),
        ("postgresql://u@h", {"PGDATABASE": "env"}, ("h", 5432, "env")),
        ("postgresql://u@h", {"PGUSER": "pguser"}, ("h", 5432, "u")),
        ("postgresql://u@h", {"PGDATABASE": ""}, ("h", 5432, "u")),
        ("postgresql://h", {"PGUSER": "pguser"}, ("h", 5432, "pguser")),
        ("postgresql://h", {}, ("h", 5432, getpass.getuser())),
        ("postgresql://a/db?host=Shared&port=6000", {}, ("shared", 6000, "db")),
        ("postgresql:///db", {"PGHOST": "other", "PGPORT": "6000"}, ("other", 6000, "db")),
        ("postgresql:///db?host=/run/postgresql", {}, ("/run/postgresql", 5432, "db")),
        ("postgresql:///db", {}, ("localhost", 5432, "db")),
        ("postgresql://127.0.0.1/db", {}, ("localhost", 5432, "db")),
        ("postgresql:///db", {"PGHOSTADDR": "::1"}, ("localhost", 5432, "db")),
        ("postgresql://name/db?hostaddr=192.0.2.1", {}, ("192.0.2.1", 5432, "db")),
    ],
)
def test_postgres_targets_follow_libpq_defaults(monkeypatch, url, environment, expected):
    for name in ("PGHOSTADDR", "PGHOST", "PGPORT", "PGDATABASE", "PGUSER"):
        monkeypatch.delenv(name, raising=False)
    for name, value in environment.items():
        monkeypatch.setenv(name, value)

    assert postgres_target(url) == ("postgresql", *expected)


def test_local_sockets_count_as_this_machine():
    engine = engine_from("custom=postgresql:///db?host=/run/postgresql", Keying.INDEX)

    assert isinstance(engine, PostgresEngine)


@pytest.mark.parametrize(
    ("url", "message"),
    [
        ("postgresql://localhost/db?service=research", "connection services"),
        ("postgresql:///db?host=localhost,db.example.com", "several hosts or ports"),
        ("postgresql://localhost/db?port=5432,5433", "several hosts or ports"),
    ],
)
def test_ambiguous_postgres_connections_are_rejected(url, message):
    with pytest.raises(Exception, match=f"custom: {message}"):
        engine_from(f"custom={url}", Keying.INDEX, allow_remote=True)


@pytest.mark.parametrize(
    ("template", "message"),
    [
        ("postgresql://user:{}@localhost/db?service=research", "connection services"),
        ("postgresql://localhost/db?password={}&service=research", "connection services"),
        ("postgresql://user:{}@localhost/db?host=a,b", "several hosts or ports"),
        ("postgresql://localhost/db?password={}&port=5432,5433", "several hosts or ports"),
        (
            "postgresql://localhost/db?password={}&port=invalid",
            "PostgreSQL port must be an integer",
        ),
        ("postgresql://user:{}@localhost/db?nonsense=1", "invalid PostgreSQL connection URL"),
        ("postgresql://localhost/db?password={}%E0x", "invalid PostgreSQL connection URL"),
        ("postgresql://user:{}\N{FULLWIDTH SOLIDUS}@localhost/db", "invalid connection URL"),
    ],
    ids=[
        "service-userinfo",
        "service-query",
        "multi-host",
        "multi-port",
        "invalid-port",
        "unknown-option",
        "invalid-utf8",
        "invalid-authority",
    ],
)
def test_rejected_engine_urls_do_not_print_passwords(template, message, capsys):
    credential = "fake%E0x&=@"
    encoded = quote(credential, safe="")

    with pytest.raises(SystemExit) as stopped:
        main(["run", "roundtrip", "--engine", f"custom={template.format(encoded)}"])

    error = capsys.readouterr().err
    assert stopped.value.code == 2
    assert f"custom: {message}" in error
    assert credential not in error
    assert encoded not in error


@pytest.mark.parametrize("url", ["http://127.0.0.1:18410", "memory://", "127.0.0.1:18410"])
def test_unsupported_url_schemes_are_rejected(url):
    with pytest.raises(Exception, match="custom: unsupported URL scheme"):
        engine_from(f"custom={url}", Keying.INDEX)


def test_the_command_line_rejects_repeated_engine_names(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(
            [
                *("run", "roundtrip"),
                *("--engine", "db=ws://127.0.0.1:18402/rpc"),
                *("--engine", "db=ws://127.0.0.1:18410/rpc"),
            ]
        )

    assert stopped.value.code == 2
    assert "engine names must be unique: db" in capsys.readouterr().err


def test_more_hubs_than_the_dataset_has_are_a_usage_error(capsys):
    with pytest.raises(SystemExit) as stopped:
        main(
            [
                *("run", "concurrent-reads", "--engine", "surrealdb-4.1"),
                *("--hubs", "61", "--searches", "2"),
            ]
        )

    assert stopped.value.code == 2
    assert "needs 122 stops, but the dataset has 120" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("workload", "options", "message"),
    [
        ("concurrent-upserts", [], "6000 distinct route plans are needed"),
        ("roundtrip", ["--scenario", "update", "--response-rows", "5000"], "5000 existing"),
        ("concurrent-upserts", ["--overlap", "1", "0", "--response-rows", "200"], "1200 distinct"),
        (
            "concurrent-upserts",
            [*("--searches", "2", "--overlap", "1", "--response-rows", "863", "--warmup", "0")],
            "863 distinct route plans are needed, but only 862",
        ),
        (
            "roundtrip",
            ["--scenario", "update", "--response-rows", "863", "--warmup", "0"],
            "863 existing route plans are needed, but only 862",
        ),
        ("roundtrip", ["--scenario", "insert", "update", "insert"], "--scenario lists insert"),
        ("roundtrip", ["--keying", "record-id"], "--keying record-id requires SurrealDB"),
        (
            "roundtrip",
            ["--key-order", "shuffled"],
            "--key-order shuffled requires concurrent-upserts",
        ),
        (
            "roundtrip",
            ["--surreal-coverage-hub-index"],
            "requires a SurrealDB engine and secondary indexes",
        ),
        ("concurrent-upserts", ["--overlap", "0.5", "1", "0.5"], "--overlap lists 0.5"),
    ],
)
def test_impossible_or_pooled_workloads_stop_before_touching_a_database(
    workload, options, message, monkeypatch, capsys
):
    opened = AsyncMock()
    monkeypatch.setattr(PostgresEngine, "open", opened)

    with pytest.raises(SystemExit) as stopped:
        main(["run", workload, "--engine", "postgres-18", "--scale", "tiny", *options])

    assert stopped.value.code == 2
    opened.assert_not_awaited()
    assert message in capsys.readouterr().err


@pytest.mark.parametrize(
    ("failure", "wrong", "status"),
    [
        (asyncio.CancelledError(), 0, "interrupted"),
        (OutcomeUnknownError("connection lost"), 0, "outcome unknown"),
        (StateError("wrong row"), 1, "correctness failure"),
        (EngineError("server rejected request"), 0, "execution failure"),
        (ConnectionError("connection refused before setup"), 0, "execution failure"),
    ],
)
async def test_aborted_run_records_termination(
    results_directory, monkeypatch, failure, wrong, status
):
    def fail(_engines, _settings, recorder, _connections, _dataset):
        if wrong:
            recorder.write("check", wrong=wrong)
        raise failure

    monkeypatch.setattr(cli, "prepare", AsyncMock(side_effect=fail))
    arguments = parser().parse_args(
        ["run", "roundtrip", "--engine", "postgres-18", "--output", str(results_directory)]
    )
    engine = AsyncMock(spec=PostgresEngine)
    engine.name, engine.url = "postgres", cli.DEFAULT_ENGINES["postgres-18"]

    with pytest.raises(type(failure)):
        await cli.run(arguments, [engine], cli.settings_of(arguments), None)

    engine.close.assert_awaited_once()
    terminal = records_of(results_directory)[-1]
    assert (terminal["kind"], terminal["status"]) == ("aborted", status)


def test_wrong_answers_end_the_command_with_an_error(tmp_path):
    with pytest.raises(SystemExit, match="2 measurements or checks found wrong answers"):
        require_correct(tmp_path / "run.jsonl", 2)

    require_correct(tmp_path / "run.jsonl", 0)
