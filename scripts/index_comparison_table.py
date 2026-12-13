import argparse
import json
import tarfile
from pathlib import Path
from typing import Final

from surrealdb_research.results import GROUP_FIELDS, summarize

RUNS: Final = (
    "2026-12-11/20261211T214734820951Z-roundtrip.jsonl",
    "2026-12-11/20261211T215403512502Z-roundtrip.jsonl",
)
COLUMNS: Final = (
    ("insert", "coverage", "Insert coverage"),
    ("insert", "upsert", "Insert upsert"),
    ("update", "coverage", "Update coverage"),
    ("update", "upsert", "Update upsert"),
    ("update", "total", "Update total phase time"),
)
ENGINE_NAMES: Final = {
    "postgres-18": "PostgreSQL 18.7",
    "surrealdb-4.0": "SurrealDB 4.0.2",
    "surrealdb-4.1": "SurrealDB 4.1.0",
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", type=Path)
    arguments = parser.parse_args()
    records = []
    with tarfile.open(arguments.archive, "r:xz") as archive:
        for name in RUNS:
            member = archive.extractfile(name)
            if member is None:
                msg = f"{name} is not a file in {arguments.archive}"
                raise SystemExit(msg)
            with member:
                records.extend(json.loads(line) for line in member)

    grouped = {}
    for summary in summarize(records):
        settings = dict(zip(GROUP_FIELDS, summary.group, strict=True))
        grouped[
            settings["indexes"], settings["engine"], settings["scenario"], settings["phase"]
        ] = summary

    print("| Indexes | Engine | " + " | ".join(label for _, _, label in COLUMNS) + " |")
    print("| --- | --- |" + " ---: |" * len(COLUMNS))
    for indexes in ("key", "stable"):
        for engine, label in ENGINE_NAMES.items():
            cells = [f"`{indexes}`" if engine == "postgres-18" else "", label]
            for scenario, phase, _ in COLUMNS:
                summary = grouped[indexes, engine, scenario, phase]
                cell = f"{summary.median_ms:,.0f}"
                if phase != "total":
                    cell += f" ({summary.server_median_ms:,.0f})"
                cells.append(cell)
            print("| " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
