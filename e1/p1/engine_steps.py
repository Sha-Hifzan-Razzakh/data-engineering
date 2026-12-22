"""P1's gold step for ``engine run``: dimensions then facts, inside the engine's transaction.

Importing this module registers the step for ``e1_p1_core_banking``. The engine calls it after
the silver MERGE and before the watermark, in the same transaction, so a gold failure rolls back
silver and the watermark too; a failed gold check (missing FX rate, gold not reconciling with
silver) rolls back only gold, is recorded with return code 3, and keeps the watermark where it is.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import psycopg
from psycopg import sql

from de_core.engine.steps import GoldOutcome, register_gold_step
from de_core.errors import ReturnCode
from e1.p1.gold_dims import _log_step, refresh_dims, replay_clock
from e1.p1.gold_facts import (
    FACT_TABLES,
    STATE_TARGET,
    FactsCheckError,
    _write_reconciliation,
    analyze_facts,
    ensure_gold_facts,
    refresh_facts,
)

PIPELINE_ID = "e1_p1_core_banking"


def _reset_facts(conn: psycopg.Connection[Any]) -> None:
    """Empty the facts and their high water so they are rebuilt from all of silver."""
    ensure_gold_facts(conn)
    conn.execute(
        sql.SQL("TRUNCATE {}").format(
            sql.SQL(", ").join(
                sql.SQL(".").join(sql.Identifier(p) for p in t.split(".")) for t in FACT_TABLES
            )
        )
    )
    conn.execute("DELETE FROM gold.facts_state WHERE target = %s", (STATE_TARGET,))


def p1_gold(
    conn: psycopg.Connection[Any], *, run_id: int, start_no: int, rebuild: bool
) -> GoldOutcome:
    if rebuild:
        _reset_facts(conn)
    clock = replay_clock(conn) or date.today()
    dims = refresh_dims(conn, run_id, as_of=clock, start_no=start_no)
    facts_no = start_no + len(dims)
    try:
        with conn.transaction():
            facts = refresh_facts(
                conn, run_id, as_of=clock, start_no=facts_no, entity_suffix=":gold"
            )
    except FactsCheckError as exc:
        result = exc.result
        if result.reconciliation:
            _write_reconciliation(conn, run_id, result.reconciliation)
        _log_step(
            conn,
            run_id,
            facts_no,
            "gold:check",
            None,
            0,
            str(exc)[:2000],
            ReturnCode.QUALITY_THRESHOLD_BREACHED,
        )
        return GoldOutcome(
            ReturnCode.QUALITY_THRESHOLD_BREACHED,
            rows=sum(d.rows for d in dims),
            steps=len(dims) + 1,
            message=str(exc),
        )
    rows = sum(d.rows for d in dims) + facts.changed
    code = facts.return_code
    if code is ReturnCode.NO_NEW_DATA and any(d.rows for d in dims):
        code = ReturnCode.SUCCESS
    return GoldOutcome(
        code,
        rows=rows,
        steps=len(dims) + len(facts.steps),
        message=f"facts through {facts.clock.isoformat()}, silver run {facts.silver_run_id}",
        after_commit=analyze_facts,
    )


register_gold_step(PIPELINE_ID, p1_gold)
