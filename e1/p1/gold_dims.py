"""P1 gold dimensions: dim_date, dim_district, dim_client, dim_account (SCD Type 1).

One run builds all four inside a single transaction, so readers never see half a rebuild.
Each dimension keeps an unknown member (key -1); dim_client and dim_account also hold
inferred members for facts that arrive first (see ``gold.ensure_inferred_*``), which the real
row later completes in place with the same surrogate key.

The SQL lives in ``sql/e1/p1/gold/``: ``ddl/`` is idempotent and runs every time,
``refresh/`` holds one statement per file, run in name order.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from de_core.config import LoadedConfig, apply
from de_core.errors import ReturnCode
from e1.p1 import fx

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parents[2] / "sql" / "e1" / "p1"
GOLD_DDL_DIR = SQL_DIR / "gold" / "ddl"
GOLD_REFRESH_DIR = SQL_DIR / "gold" / "refresh"
DATE_START = date(2021, 1, 1)
DATE_END = date(2027, 12, 31)

#: refresh file stem -> (dimension it touches, how its rows count)
_STEPS: dict[str, tuple[str, str]] = {
    "010_dim_date": ("gold.dim_date", "upsert"),
    "020_dim_district": ("gold.dim_district", "upsert"),
    "030_dim_client": ("gold.dim_client", "upsert"),
    "040_inferred_owners": ("gold.dim_client", "inferred"),
    "050_dim_account": ("gold.dim_account", "upsert"),
}
#: Every gold dimension the refresh writes, in refresh order.
DIM_TABLES: tuple[str, ...] = tuple(dict.fromkeys(table for table, _ in _STEPS.values()))


@dataclass
class StepResult:
    step: str
    table: str
    inserted: int = 0
    updated: int = 0
    inferred: int = 0

    @property
    def rows(self) -> int:
        return self.inserted + self.updated + self.inferred


@dataclass
class DimsResult:
    run_id: int
    as_of: date
    return_code: ReturnCode = ReturnCode.SUCCESS
    steps: list[StepResult] = field(default_factory=list)
    fx: fx.FxLoadResult | None = None

    def step(self, name: str) -> StepResult:
        return next(s for s in self.steps if s.step == name)

    @property
    def changed(self) -> int:
        return sum(s.rows for s in self.steps)


def ensure_gold_dimensions(conn: psycopg.Connection[Any]) -> None:
    """Create silver.fx_rate_daily and the gold dimensions with their functions and unknowns."""
    fx.ensure_fx_tables(conn)
    for path in sorted(GOLD_DDL_DIR.glob("*.sql")):
        conn.execute(path.read_text(encoding="utf-8"))


def stamp_dimension_runs(conn: psycopg.Connection[Any], run_id: int) -> int:
    """Give every dimension row without a ``_run_id`` the current run; returns rows stamped.

    The DDL seeds the unknown members (-1) without a run, and ``gold.ensure_inferred_*`` called
    by hand leaves ``_run_id`` empty. The run that first refreshes them is the one that wrote
    them, so ``_run_id`` is never null (the catalog, contracts and Parquet export rely on it).
    """
    stamped = 0
    for table in DIM_TABLES:
        schema, name = table.split(".")
        cur = conn.execute(
            sql.SQL("UPDATE {} SET _run_id = %s, _updated_at = now() WHERE _run_id IS NULL").format(
                sql.Identifier(schema, name)
            ),
            (run_id,),
        )
        stamped += cur.rowcount
    return stamped


def replay_clock(conn: psycopg.Connection[Any]) -> date | None:
    """The replay date if ``src.replay_clock`` is in this database, else None."""
    exists = conn.execute("SELECT to_regclass('src.replay_clock') IS NOT NULL").fetchone()
    if not exists or not exists[0]:
        return None
    row = conn.execute("SELECT replay_date FROM src.replay_clock WHERE id = 1").fetchone()
    return None if row is None else row[0]


def _open_run(conn: psycopg.Connection[Any], loaded: LoadedConfig, params: dict[str, Any]) -> int:
    row = conn.execute(
        "INSERT INTO ctl.run (pipeline_id, config_hash, params) VALUES (%s, %s, %s)"
        " RETURNING run_id",
        (loaded.config.pipeline.id, loaded.config_hash, json.dumps(params, default=str)),
    ).fetchone()
    assert row is not None
    return int(row[0])


def _close_run(conn: psycopg.Connection[Any], run_id: int, code: ReturnCode, rows: int) -> None:
    status = "succeeded" if code in (ReturnCode.SUCCESS, ReturnCode.NO_NEW_DATA) else "failed"
    conn.execute(
        "UPDATE ctl.run SET ended_at = now(), status = %s, return_code = %s, rows_written = %s"
        " WHERE run_id = %s",
        (status, int(code), rows, run_id),
    )


def _log_step(
    conn: psycopg.Connection[Any],
    run_id: int,
    step_no: int,
    step: str,
    entity: str | None,
    rows: int,
    message: str,
    code: ReturnCode = ReturnCode.SUCCESS,
) -> None:
    status = "succeeded" if code in (ReturnCode.SUCCESS, ReturnCode.NO_NEW_DATA) else "failed"
    conn.execute(
        "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status, return_code, rows,"
        " message, ended_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now())",
        (run_id, step_no, step, entity, status, int(code), rows, message),
    )


def _run_refresh(conn: psycopg.Connection[Any], path: Path, params: dict[str, Any]) -> StepResult:
    table, kind = _STEPS[path.stem]
    res = StepResult(step=path.stem, table=table)
    rows = conn.execute(sql.SQL(path.read_text(encoding="utf-8")), params).fetchall()
    if kind == "inferred":
        res.inferred = len(rows)
    else:
        res.inserted = sum(1 for (inserted,) in rows if inserted)
        res.updated = len(rows) - res.inserted
    return res


def _run_steps(
    conn: psycopg.Connection[Any], run_id: int, params: dict[str, Any], start_no: int
) -> list[StepResult]:
    out: list[StepResult] = []
    for n, path in enumerate(sorted(GOLD_REFRESH_DIR.glob("*.sql")), start=start_no):
        res = _run_refresh(conn, path, params)
        out.append(res)
        _log_step(
            conn,
            run_id,
            n,
            f"gold:{res.step}",
            res.table,
            res.rows,
            f"inserted {res.inserted}, updated {res.updated}, inferred {res.inferred}",
        )
        log.info(
            "gold step %s: inserted=%s updated=%s inferred=%s",
            res.step,
            res.inserted,
            res.updated,
            res.inferred,
        )
    return out


def refresh_dims(
    conn: psycopg.Connection[Any],
    run_id: int,
    *,
    as_of: date,
    start_no: int = 1,
    date_start: date = DATE_START,
    date_end: date = DATE_END,
) -> list[StepResult]:
    """Create and refresh the four dimensions inside the caller's transaction.

    No ``ctl.run`` is opened or closed here: ``build_dims`` wraps this in its own run, and the
    engine (``engine run``) calls it under the engine's run with ``start_no`` after its steps.
    """
    ensure_gold_dimensions(conn)
    stamp_dimension_runs(conn, run_id)
    params = {"run_id": run_id, "as_of": as_of, "start": date_start, "end": date_end}
    return _run_steps(conn, run_id, params, start_no=start_no)


def build_dims(
    loaded: LoadedConfig,
    *,
    dsn: str,
    as_of: date | None = None,
    date_start: date = DATE_START,
    date_end: date = DATE_END,
) -> DimsResult:
    """Build or refresh the four P1 gold dimensions in one transaction and one ``ctl.run``."""
    with psycopg.connect(dsn) as conn:
        apply(conn, loaded)
        with conn.transaction():
            clock = as_of or replay_clock(conn) or date.today()
            run_id = _open_run(
                conn,
                loaded,
                {"step": "gold_dims", "as_of": clock, "dates": [date_start, date_end]},
            )
        result = DimsResult(run_id=run_id, as_of=clock)
        try:
            with conn.transaction():
                result.steps = refresh_dims(
                    conn, run_id, as_of=clock, date_start=date_start, date_end=date_end
                )
                _close_run(conn, run_id, ReturnCode.SUCCESS, result.changed)
        except Exception:
            with conn.transaction():
                _close_run(conn, run_id, ReturnCode.FAILURE, 0)
            raise
    return result


def load_fx(
    loaded: LoadedConfig,
    *,
    dsn: str,
    start: date = fx.DEFAULT_START,
    end: date = fx.DEFAULT_END,
    csv_path: Path | None = None,
) -> DimsResult:
    """Run the ECB bootstrap as its own audited ``ctl.run`` (ADR-007)."""
    with psycopg.connect(dsn) as conn:
        apply(conn, loaded)
        with conn.transaction():
            run_id = _open_run(
                conn,
                loaded,
                {"step": "fx_bootstrap", "start": start, "end": end, "csv": str(csv_path or "")},
            )
        result = DimsResult(run_id=run_id, as_of=end)
        try:
            with conn.transaction():
                res = fx.bootstrap(conn, start=start, end=end, csv_path=csv_path, run_id=run_id)
                _log_step(
                    conn,
                    run_id,
                    1,
                    "fx:bootstrap",
                    "silver.fx_rate_daily",
                    res.inserted + res.updated,
                    f"observations {res.observations}, rows {res.rows}, inserted {res.inserted},"
                    f" updated {res.updated}, carried-forward days {res.carried_forward}",
                )
                _close_run(conn, run_id, ReturnCode.SUCCESS, res.inserted + res.updated)
                result.fx = res
        except Exception:
            with conn.transaction():
                _close_run(conn, run_id, ReturnCode.FAILURE, 0)
            raise
    return result
