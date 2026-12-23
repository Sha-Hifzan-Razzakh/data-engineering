"""Run a recipe: fetch its inputs, reuse or compute, store the rows (SPEC section 5.2).

All I/O of a recipe happens here. Inputs are read through a :class:`QueryRunner` (the read-only
query executor); the run record and the mart rows are written through ``write_dsn`` (the
``ASSIST_DSN`` role, which may write only ``assist.*`` and ``analytics.*``).

The fingerprint decides reuse: sha256 over the recipe name and version, the canonical params,
and for each input its ``data_as_of``, ``sql_sha256`` and a hash of its rows. When a succeeded
run with the same fingerprint exists, its stored rows are returned and nothing is written, so
re-running on unchanged data costs one read of the inputs; the reused run records the check
(``last_checked_at``, ``reuse_count``) so the schedule counts it.

``data_as_of`` of a run is the oldest ``data_as_of`` among its inputs (the result is only as
fresh as its stalest input). Inputs whose ``data_as_of`` is unknown (an empty or missing source)
are left out of that minimum, since they hold no data to be stale; ``None`` when none is known.
``business_as_of`` follows the same rule.
"""

from __future__ import annotations

import logging
import typing
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

import psycopg
from psycopg.types.json import Jsonb

from de_assist.analytics import marts
from de_assist.analytics.recipe import (
    Recipe,
    RecipeError,
    RecipeParams,
    canonical_json,
    get,
    params_hash,
    params_json,
    registry,
    sha256_json,
    specs,
)
from de_assist.analytics.recipes._calc import floor_hour
from de_assist.types import (
    AsOf,
    MartResult,
    QueryResult,
    QueryRunner,
    RecipeSpec,
    TriggeredBy,
)

log = logging.getLogger(__name__)

#: ``run_ids`` kept on a recipe run (the newest ones when inputs cite more).
RUN_IDS_CAP = 500
ERROR_CAP = 4000
#: A scheduled recipe is due when it has no succeeded run (default params) this recent. Less
#: than the period, so a DAG that starts a little earlier than yesterday still runs it.
DUE_AFTER: Mapping[str, timedelta] = {
    "daily": timedelta(hours=20),
    "weekly": timedelta(days=6, hours=12),
}
TRIGGERS: tuple[str, ...] = typing.get_args(TriggeredBy)


class RecipeInputError(RecipeError):
    """An input query failed or came back truncated (recipe inputs must be complete)."""


def _min(values: Sequence[datetime | None]) -> datetime | None:
    known = [v for v in values if v is not None]
    return min(known) if known else None


def _input_record(qname: str, result: QueryResult) -> dict[str, Any]:
    a = result.as_of
    return {
        "name": qname,
        "params": dict(result.params),
        "row_count": result.row_count,
        "truncated": result.truncated,
        "analysed_at": a.analysed_at.isoformat(),
        "data_as_of": None if a.data_as_of is None else a.data_as_of.isoformat(),
        "business_as_of": None if a.business_as_of is None else a.business_as_of.isoformat(),
        "sql_sha256": result.sql_sha256,
        "rows_sha256": sha256_json([list(r) for r in result.rows]),
        "missing_sources": list(result.missing_sources),
    }


def fingerprint(recipe: Recipe, params: RecipeParams, inputs: Mapping[str, QueryResult]) -> str:
    """What decides reuse: same recipe version, params and input data -> same fingerprint.

    Time-sensitive recipes also hash the hour each input was read in (their output measures
    against it), so their results are reused only within that hour.
    """
    parts: list[dict[str, Any]] = []
    for name in sorted(inputs):
        q = inputs[name]
        part = {
            "input": name,
            "data_as_of": None if q.as_of.data_as_of is None else q.as_of.data_as_of.isoformat(),
            "sql_sha256": q.sql_sha256,
            "rows_sha256": sha256_json([list(r) for r in q.rows]),
        }
        if recipe.time_sensitive:
            part["read_hour"] = floor_hour(q.as_of.analysed_at).isoformat()
        parts.append(part)
    return sha256_json(
        {
            "recipe": recipe.name,
            "version": recipe.spec.version,
            "params": canonical_json(params_json(params)),
            "inputs": parts,
        }
    )


def _connect(dsn: str) -> psycopg.Connection[Any]:
    conn = psycopg.connect(dsn, application_name="de_assist.analytics")
    conn.execute("SET TIME ZONE 'UTC'")
    conn.commit()
    return conn


def run_recipe(
    name: str,
    params: Mapping[str, Any] | RecipeParams | None = None,
    *,
    query_runner: QueryRunner,
    write_dsn: str,
    triggered_by: TriggeredBy,
    analysis_id: str | None = None,
    reuse: bool = True,
    row_cap: int = 500,
    now: datetime | None = None,
) -> MartResult:
    """Run (or reuse) one recipe and return its processed rows with their ``AsOf``.

    ``rows`` holds at most ``row_cap`` rows (``truncated`` set when the run has more);
    ``row_count`` is the number of rows of the run. ``now`` fixes the run's timestamps (tests).
    ``analysis_id`` is stored only when that analysis already exists (the workflow saves the
    analysis after its recipes run; it links them through ``analysis_source.recipe_run_id``).
    Every failure after the run record is written marks it ``failed`` with the error, then raises
    :class:`RecipeError`.
    """
    if triggered_by not in TRIGGERS:
        raise RecipeError(f"triggered_by must be one of {TRIGGERS}: {triggered_by!r}")
    clock: Callable[[], datetime] = (
        (lambda: now) if now is not None else (lambda: datetime.now(UTC))
    )
    r = get(name)
    p = r.parse_params(params)
    started = clock()

    fetched: dict[str, QueryResult] = {}
    for input_name, (qname, qparams) in r.input_params(p, started).items():
        try:
            fetched[input_name] = query_runner.run(qname, qparams)
        except Exception as e:
            raise RecipeInputError(f"{name}: input {input_name!r} ({qname}) failed: {e}") from e

    fp = fingerprint(r, p, fetched)
    p_json, p_hash = params_json(p), params_hash(p)
    inputs_json = {n: _input_record(r.inputs[n][0], q) for n, q in fetched.items()}
    data_as_of = _min([q.as_of.data_as_of for q in fetched.values()])
    business_as_of = _min([q.as_of.business_as_of for q in fetched.values()])
    run_ids = sorted({rid for q in fetched.values() for rid in q.as_of.run_ids})[-RUN_IDS_CAP:]

    with _connect(write_dsn) as conn:
        if reuse:
            prev = marts.succeeded_with_fingerprint(conn, name, fp)
            if prev is not None:
                out_reused = _reused(conn, r.spec, prev, row_cap)
                _record_check(conn, int(prev["recipe_run_id"]), started)
                return out_reused

        row = conn.execute(
            "INSERT INTO assist.recipe_run (recipe, version, params, params_hash, fingerprint,"
            " status, triggered_by, analysis_id, started_at, analysed_at, data_as_of,"
            " business_as_of, run_ids, inputs)"
            " VALUES (%s, %s, %s, %s, %s, 'running', %s,"
            " (SELECT analysis_id FROM assist.analysis WHERE analysis_id = %s::uuid),"
            " %s, %s, %s, %s, %s, %s) RETURNING recipe_run_id",
            (
                name,
                r.spec.version,
                Jsonb(p_json),
                p_hash,
                fp,
                triggered_by,
                analysis_id,
                started,
                started,
                data_as_of,
                business_as_of,
                run_ids,
                Jsonb(inputs_json),
            ),
        ).fetchone()
        assert row is not None
        recipe_run_id = int(row[0])
        conn.commit()

        try:
            truncated = [n for n, q in fetched.items() if q.truncated]
            if truncated:
                raise RecipeInputError(
                    f"{name}: inputs {truncated} were truncated at their row limit;"
                    " narrow the params (fewer days, one pipeline)"
                )
            out = r.compute(fetched, p)
            with conn.transaction():
                written = marts.insert_rows(
                    conn,
                    r.spec,
                    out,
                    recipe_run_id=recipe_run_id,
                    analysed_at=started,
                    data_as_of=data_as_of,
                    business_as_of=business_as_of,
                    params_hash=p_hash,
                )
                conn.execute(
                    "UPDATE assist.recipe_run SET status = 'succeeded', ended_at = %s,"
                    " rows_written = %s WHERE recipe_run_id = %s",
                    (max(clock(), started), written, recipe_run_id),
                )
        except Exception as e:
            conn.rollback()
            _mark_failed(conn, recipe_run_id, e, max(clock(), started))
            if isinstance(e, RecipeError):
                raise
            raise RecipeError(f"{name}: {type(e).__name__}: {e}") from e

    rows = tuple(tuple(d[c] for c in r.spec.columns) for d in out)
    return MartResult(
        recipe=name,
        version=r.spec.version,
        params=p_json,
        recipe_run_id=recipe_run_id,
        reused=False,
        columns=r.spec.columns,
        rows=rows[:row_cap],
        row_count=len(rows),
        truncated=len(rows) > row_cap,
        as_of=AsOf(
            analysed_at=started,
            data_as_of=data_as_of,
            business_as_of=business_as_of,
            run_ids=tuple(run_ids),
        ),
        mart=r.spec.mart,
    )


def _mark_failed(
    conn: psycopg.Connection[Any], recipe_run_id: int, error: BaseException, ended_at: datetime
) -> None:
    text = f"{type(error).__name__}: {error}"[:ERROR_CAP]
    try:
        conn.execute(
            "UPDATE assist.recipe_run SET status = 'failed', ended_at = %s, error = %s"
            " WHERE recipe_run_id = %s",
            (ended_at, text, recipe_run_id),
        )
        conn.commit()
    except psycopg.Error:  # the original error matters more; the run stays 'running'
        log.exception("could not mark recipe run %s failed", recipe_run_id)


def _record_check(conn: psycopg.Connection[Any], recipe_run_id: int, checked_at: datetime) -> None:
    """Stamp the reused run with this check (its own short transaction).

    Best effort: the reused rows are already read and correct, so a failed update (a lock
    timeout, a role without UPDATE) is logged and the reuse still returns. The cost is only
    that the schedule sees the recipe as due again, as it did before migration 0007.
    """
    try:
        conn.commit()  # end the read; the stamp is a transaction of its own
        with conn.transaction():
            marts.mark_reused(conn, recipe_run_id, checked_at)
    except psycopg.Error:
        log.warning("could not record the reuse of recipe run %s", recipe_run_id, exc_info=True)


def _reused(
    conn: psycopg.Connection[Any], spec: RecipeSpec, run: Mapping[str, Any], row_cap: int
) -> MartResult:
    page = marts.mart_rows(conn, spec.name, int(run["recipe_run_id"]), limit=row_cap)
    return MartResult(
        recipe=spec.name,
        version=str(run["version"]),
        params=dict(run["params"]),
        recipe_run_id=int(run["recipe_run_id"]),
        reused=True,
        columns=spec.columns,
        rows=page.rows,
        row_count=page.total,
        truncated=page.total > row_cap,
        as_of=AsOf(
            analysed_at=run["analysed_at"],
            data_as_of=run["data_as_of"],
            business_as_of=run["business_as_of"],
            run_ids=tuple(int(x) for x in run["run_ids"] or ()),
        ),
        mart=spec.mart,
    )


class CatalogRecipeRunner:
    """The :class:`~de_assist.types.RecipeRunner` the workflow and the API use."""

    def __init__(self, query_runner: QueryRunner, write_dsn: str, *, row_cap: int = 500) -> None:
        self.query_runner = query_runner
        self.write_dsn = write_dsn
        self.row_cap = row_cap

    def catalog(self) -> list[RecipeSpec]:
        return specs()

    def run(
        self,
        name: str,
        params: Mapping[str, Any],
        *,
        triggered_by: TriggeredBy,
        analysis_id: str | None = None,
        reuse: bool = True,
    ) -> MartResult:
        return run_recipe(
            name,
            params,
            query_runner=self.query_runner,
            write_dsn=self.write_dsn,
            triggered_by=triggered_by,
            analysis_id=analysis_id,
            reuse=reuse,
            row_cap=self.row_cap,
        )


@dataclass(frozen=True)
class ScheduledOutcome:
    recipe: str
    status: Literal["ran", "reused", "not_due", "failed"]
    recipe_run_id: int | None = None
    """The run computed or reused; for ``not_due`` the last succeeded run."""
    error: str | None = None


def due(
    schedule: str,
    last_started_at: datetime | None,
    now: datetime,
    last_checked_at: datetime | None = None,
) -> bool:
    """A scheduled recipe is due when its last succeeded run is older than the schedule allows.

    "Older" counts from the later of the run's start and its last check: a call that found the
    inputs unchanged and reused the run (``last_checked_at``) is as good as a fresh run, so the
    recipe is not due again until its period has passed since then.
    """
    known = [t for t in (last_started_at, last_checked_at) if t is not None]
    return not known or max(known) <= now - DUE_AFTER[schedule]


def run_scheduled(
    *,
    query_runner: QueryRunner,
    write_dsn: str,
    triggered_by: Literal["airflow", "cli"] = "airflow",
    now: datetime | None = None,
    names: Sequence[str] | None = None,
) -> list[ScheduledOutcome]:
    """Run every scheduled recipe that is due, with its default params.

    A failing recipe does not stop the others; its outcome carries the error and the caller (the
    CLI, the DAG) decides the exit status. A reused result writes no new run; the reused run's
    ``last_checked_at`` is stamped instead, so on unchanged data the recipe is not due again for
    its period (before migration 0007 it stayed due and every call read its inputs again).
    """
    at = now if now is not None else datetime.now(UTC)
    out: list[ScheduledOutcome] = []
    for r in registry().values():
        schedule = r.spec.schedule
        if schedule is None or (names is not None and r.name not in names):
            continue
        p = r.parse_params({})
        with _connect(write_dsn) as conn:
            last = marts.latest_run(conn, r.name, params_hash(p))
        if last is not None and not due(
            schedule, last["started_at"], at, last.get("last_checked_at")
        ):
            out.append(ScheduledOutcome(r.name, "not_due", int(last["recipe_run_id"])))
            continue
        try:
            res = run_recipe(
                r.name,
                p,
                query_runner=query_runner,
                write_dsn=write_dsn,
                triggered_by=triggered_by,
                now=now,
            )
        except RecipeError as e:
            log.warning("scheduled recipe %s failed: %s", r.name, e)
            out.append(ScheduledOutcome(r.name, "failed", error=str(e)))
            continue
        out.append(ScheduledOutcome(r.name, "reused" if res.reused else "ran", res.recipe_run_id))
    return out
