import argparse

from psycopg.adapt import PyFormat, Transformer
from surrealdb.data.cbor import encode

from surrealdb_research.cli import POSITIVE
from surrealdb_research.dataset import make_universe, snapshot
from surrealdb_research.engines.postgres import _columns
from surrealdb_research.engines.surreal import Keying, document


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("rows", type=POSITIVE, nargs="*", default=[512, 1000, 5000])
    arguments = parser.parse_args()
    dataset = list(snapshot(make_universe(20261201), max(arguments.rows)).values())
    print("| Rows | PostgreSQL binary arrays (bytes) | SurrealDB CBOR rows (bytes) |")
    print("| ---: | ---: | ---: |")
    for count in arguments.rows:
        batch = dataset[:count]
        arrays = _columns(batch)
        binary = Transformer().dump_sequence(arrays, [PyFormat.BINARY] * len(arrays))
        postgres = sum(len(value) for value in binary if value is not None)
        surreal = len(encode([document(row, Keying.INDEX) for row in batch], v2=True))
        print(f"| {count:,} | {postgres:,} | {surreal:,} |")


if __name__ == "__main__":
    main()
