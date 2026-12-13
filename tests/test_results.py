import io
import json
from pathlib import Path

import pytest
from faker import Faker

from surrealdb_research.results import (
    P95_MINIMUM_SAMPLES,
    Recorder,
    check_markdown,
    incomplete_runs,
    markdown,
    read_records,
    summarize,
)

RUN_ID = "run"


def run_records(*, run_id=RUN_ID, version="PostgreSQL 18.7"):
    return [
        {
            "kind": "run",
            "run_id": run_id,
            "revision": "abc1234",
            "host": {"cpu": "test cpu", "system": "Linux", "python": "3.14.0"},
            "settings": {"seed": 1, "scale": "tiny", "indexes": "full", "keying": "index"},
        },
        {
            "kind": "setup",
            "run_id": run_id,
            "engine": "postgres",
            "description": {"version": version},
        },
    ]


def finished(run_id=RUN_ID):
    return {"kind": "finished", "run_id": run_id}


def measurement(
    wall_ms,
    *,
    outcome="ok",
    check="pass",
    attempts=1,
    warmup=False,
    server_ms=None,
    run_id=RUN_ID,
    searches=None,
):
    return {
        "kind": "measurement",
        "run_id": run_id,
        "workload": "roundtrip",
        "scale": "small",
        "seed": 1,
        "engine": "postgres",
        "response_rows": 1000,
        "hubs": 3,
        "batch_rows": 1000,
        "searches": searches,
        "refresh": None,
        "scenario": "insert",
        "indexes": "full",
        "keying": "index",
        "key_order": "sorted",
        "overlap": None,
        "phase": "upsert",
        "wall_ms": wall_ms,
        "server_ms": server_ms,
        "attempts": attempts,
        "outcome": outcome,
        "check": check,
        "warmup": warmup,
    }


def test_summary_separates_failures_wrong_answers_and_unverified_ones():
    records = [
        *run_records(),
        measurement(1000.0, warmup=True),
        measurement(10.0, server_ms=4.0),
        measurement(30.0, attempts=2, server_ms=6.0),
        measurement(40.0, check="skipped", server_ms=8.0),
        measurement(1.0, check="fail", server_ms=0.5),
        measurement(500.0, outcome="conflict", attempts=4, check="skipped"),
        finished(),
    ]

    (summary,) = summarize(records)

    assert (summary.samples, summary.valid) == (5, 2)
    assert summary.median_ms == pytest.approx(20.0)
    assert summary.p95_ms is None
    assert (summary.minimum_ms, summary.maximum_ms) == (10.0, 30.0)
    assert summary.server_median_ms == pytest.approx(5.0)
    assert (summary.failures, summary.retried) == (1, 2)
    assert summary.failed_median_ms == pytest.approx(500.0)
    assert (summary.check_failures, summary.unverified) == (1, 1)


def test_summary_keeps_configurations_and_versions_apart():
    records = [
        *run_records(),
        *run_records(run_id="other", version="PostgreSQL 18.8"),
        measurement(10.0),
        measurement(20.0, searches=2),
        measurement(30.0, run_id="other"),
        finished(),
        finished("other"),
    ]

    summaries = summarize(records)
    table = markdown(summaries)

    assert [summary.samples for summary in summaries] == [1, 1, 1]
    assert "- revision: abc1234" in table
    assert "| run_id | workload | engine | version | searches | phase |" in table


def test_runs_with_equal_settings_are_not_pooled():
    records = [
        *run_records(),
        *run_records(run_id="later"),
        measurement(10.0),
        measurement(100.0, run_id="later"),
        finished(),
        finished("later"),
    ]

    assert sorted(summary.median_ms for summary in summarize(records)) == [10.0, 100.0]


def test_a_run_given_twice_is_refused():
    records = [*run_records(), measurement(10.0), finished()]

    with pytest.raises(ValueError, match="run run appears more than once"):
        summarize(records + records)


def test_p95_needs_enough_samples():
    records = [
        *run_records(),
        *(measurement(float(value)) for value in range(1, P95_MINIMUM_SAMPLES + 2)),
        finished(),
    ]

    (summary,) = summarize(records)

    assert summary.p95_ms == pytest.approx(20.0)


def test_markdown_shows_missing_values_as_dashes():
    (summary,) = summarize([*run_records(), measurement(5.0, outcome="error"), finished()])

    table = markdown([summary])

    assert "- version: PostgreSQL 18.7" in table
    assert "- overlap: None" in table
    assert "| roundtrip | postgres | upsert | 1 | 0 | - | - |" in table


def test_check_markdown_totals_checks():
    check = {
        "kind": "check",
        "run_id": RUN_ID,
        "workload": "steady_state",
        "engine": "postgres",
        "key_order": "sorted",
        "overlap": None,
    }
    records = [
        *run_records(),
        {**check, "keys": 10, "wrong": 0},
        {**check, "keys": 5, "wrong": 1},
        finished(),
    ]

    table = check_markdown(records)

    assert "| workload | engine | checks | rows, keys or groups checked | wrong |" in table
    assert "| steady_state | postgres | 2 | 15 | 1 |" in table
    assert "- seed: 1" in table
    assert "Incomplete runs" not in table


def test_incomplete_runs_are_left_out_and_named():
    records = [
        *run_records(),
        *run_records(run_id="interrupted"),
        measurement(10.0),
        measurement(1.0, run_id="interrupted"),
        {
            "kind": "check",
            "run_id": "interrupted",
            "workload": "load",
            "engine": "postgres",
            "repeat": 0,
            "wrong": 1,
            "keys": 100,
        },
        measurement(2.0, check="fail", run_id="interrupted")
        | {"repeat": 1, "detail": "wrong answer"},
        {"kind": "aborted", "run_id": "interrupted", "status": "correctness failure"},
        finished(),
    ]

    (summary,) = summarize(records)

    assert summary.samples == 1
    assert incomplete_runs(records) == ["interrupted"]
    diagnostics = check_markdown(records)
    assert "interrupted (correctness failure)" in diagnostics
    assert "postgres load, round 0: 1 wrong out of 100 checked" in diagnostics
    assert "postgres roundtrip/upsert, round 1: wrong answer" in diagnostics


def test_recorder_round_trips_through_json_lines(tmp_path):
    fake = Faker()
    stream = io.StringIO()
    when = fake.date_time()
    location = Path(fake.file_path())
    Recorder(stream, "run").write("dataset", when=when, hubs=("A", "B"), location=location)
    path = tmp_path / "run.jsonl"
    path.write_text(stream.getvalue() + "\n")

    (record,) = read_records([path])

    assert record["when"] == when.isoformat()
    assert record["hubs"] == ["A", "B"]
    assert record["location"] == str(location)
    assert json.loads(stream.getvalue())["run_id"] == "run"


def test_a_torn_last_line_is_dropped_and_its_run_stays_incomplete(tmp_path):
    path = tmp_path / "run.jsonl"
    path.write_text('{"kind": "run", "run_id": "torn"}\n{"kind": "measu', encoding="utf-8")

    assert list(read_records([path])) == [{"kind": "run", "run_id": "torn"}]


@pytest.mark.parametrize(
    ("content", "line"),
    [('{"kind": "run"\n{"kind": "finished"}\n', 1), ('{"kind": "run"}\n{"kind": "fin\n', 2)],
)
def test_a_broken_complete_line_is_an_error(tmp_path, content, line):
    path = tmp_path / "run.jsonl"
    path.write_text(content, encoding="utf-8")

    with pytest.raises(ValueError, match=rf"run\.jsonl:{line}: not a JSON record"):
        list(read_records([path]))


def test_the_recorder_counts_wrong_answers():
    recorder = Recorder(io.StringIO(), "test")

    recorder.write("check", wrong=0)
    recorder.write("check", wrong=2)
    recorder.write("measurement", check="fail")
    recorder.write("measurement", check="pass")

    assert recorder.wrong_answers == 2
