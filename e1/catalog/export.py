"""Export local silver and gold tables to Parquet, one directory per table.

    python -m e1.catalog.export --dsn "$E1BANK_DSN" --out data/export

Writes <out>/<schema>/<table>/part-00000.parquet with column types taken from the catalog,
so Databricks loads them with the intended Delta schema (see spark/e1_p6/src/load_delta.py).
Needs pyarrow (`pip install pyarrow`).
"""

from __future__ import annotations

import argparse
import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from e1.catalog.columns import TABLES
from e1.catalog.model import Column, Table

BATCH_ROWS = 50_000
_DECIMAL = re.compile(r"numeric\((\d+),\s*(\d+)\)")


@dataclass(frozen=True)
class ExportResult:
    table: str
    rows: int
    path: Path


def _require_pyarrow() -> Any:
    try:
        import pyarrow as pa
    except ImportError as exc:  # pragma: no cover - exercised only without pyarrow
        raise RuntimeError(
            "Parquet export needs pyarrow: pip install pyarrow (it is not a core dependency)"
        ) from exc
    return pa


def arrow_type(col: Column) -> Any:
    """pyarrow type for a catalog column."""
    pa = _require_pyarrow()
    t = col.type.strip().lower()
    if m := _DECIMAL.fullmatch(t):
        return pa.decimal128(int(m.group(1)), int(m.group(2)))
    if t.startswith("char(") or t == "text":
        return pa.string()
    mapping = {
        "bigint": pa.int64(),
        "integer": pa.int32(),
        "smallint": pa.int16(),
        "date": pa.date32(),
        "boolean": pa.bool_(),
        "timestamptz": pa.timestamp("us", tz="UTC"),
    }
    return mapping[t]


def arrow_schema(t: Table) -> Any:
    pa = _require_pyarrow()
    return pa.schema([pa.field(c.name, arrow_type(c), nullable=c.nullable) for c in t.columns])


def export_table(conn: psycopg.Connection[Any], t: Table, out_dir: Path) -> ExportResult:
    """Stream one table into Parquet in batches; returns the row count."""
    pa = _require_pyarrow()
    import pyarrow.parquet as pq

    schema = arrow_schema(t)
    target = out_dir / t.schema / t.name
    target.mkdir(parents=True, exist_ok=True)
    path = target / "part-00000.parquet"
    query = sql.SQL("SELECT {cols} FROM {tbl} ORDER BY {pk}").format(
        cols=sql.SQL(", ").join(sql.Identifier(c.name) for c in t.columns),
        tbl=sql.Identifier(t.schema, t.name),
        pk=sql.SQL(", ").join(sql.Identifier(k) for k in t.primary_key),
    )
    rows = 0
    with (
        pq.ParquetWriter(path, schema, compression="zstd") as writer,
        conn.cursor(name=f"export_{t.schema}_{t.name}") as cur,
    ):
        cur.execute(query)
        while batch := cur.fetchmany(BATCH_ROWS):
            columns = list(zip(*batch, strict=True))
            arrays = [
                pa.array(list(vals), type=f.type) for vals, f in zip(columns, schema, strict=True)
            ]
            writer.write_table(pa.Table.from_arrays(arrays, schema=schema))
            rows += len(batch)
        if rows == 0:
            writer.write_table(schema.empty_table())
    return ExportResult(t.fqn, rows, path)


def export_tables(dsn: str, out_dir: Path, tables: Iterable[Table] = TABLES) -> list[ExportResult]:
    """Export every given table inside one repeatable-read snapshot."""
    with psycopg.connect(dsn) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        with conn.transaction():
            return [export_table(conn, t, out_dir) for t in tables]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dsn", required=True)
    parser.add_argument("--out", type=Path, default=Path("data/export"))
    parser.add_argument("--table", action="append", help="schema.name; repeat; default all")
    args = parser.parse_args(argv)
    chosen = [t for t in TABLES if not args.table or t.fqn in args.table]
    for r in export_tables(args.dsn, args.out, chosen):
        print(f"{r.table}: {r.rows} rows -> {r.path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
