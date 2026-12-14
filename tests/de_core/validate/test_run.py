"""Run step 4 end to end on the replayed fixture bank: registry, validation, reprocessing."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from typer.testing import CliRunner

from de_core.cli import app
from de_core.config import load_config
from de_core.errors import ReturnCode
from de_core.load import run_extract
from de_core.state import migrate
from de_core.validate import load_rules, register, reprocess, run_validation
from e1.replay import engine
from tests.de_core.validate.helpers import count

REPO = Path(__file__).resolve().parents[3]
P1_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P1-core-banking-batch" / "pipeline.yaml"
FIXTURES = REPO / "tests" / "e1" / "replay" / "fixtures"
PID = "e1_p1_core_banking"

pytestmark = pytest.mark.db


@pytest.fixture
def extracted(pg_dsn: str) -> Iterator[tuple[str, int]]:
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, FIXTURES)
    engine.advance(pg_dsn, 120)
    loaded = load_config(P1_PIPELINE, env={"E1BANK_DSN": pg_dsn})
    result = run_extract(loaded, target_dsn=pg_dsn)
    yield pg_dsn, result.run_id


def _loaded(dsn: str):  # type: ignore[no-untyped-def]
    return load_config(P1_PIPELINE, env={"E1BANK_DSN": dsn})


def test_registry_keeps_inline_rules_and_adds_profile_rules(extracted: tuple[str, int]) -> None:
    dsn, _ = extracted
    with psycopg.connect(dsn, autocommit=True) as conn:
        regs = register(conn, _loaded(dsn))
        assert len({r.rule_id for r in regs}) == len(regs)
        inline = count(
            conn, "SELECT count(*) FROM ctl.quality_rule WHERE left(expression,1) <> '{'"
        )
        profile = count(
            conn, "SELECT count(*) FROM ctl.quality_rule WHERE left(expression,1) = '{'"
        )
        assert inline > 0 and profile == len(regs)
        register(conn, _loaded(dsn))  # idempotent
        assert (
            count(conn, "SELECT count(*) FROM ctl.quality_rule WHERE left(expression,1) = '{'")
            == profile
        )
        r01 = count(
            conn, "SELECT count(*) FROM ctl.quality_rule WHERE rule_id LIKE %s", (f"{PID}.R01@%",)
        )
        assert r01 == 8  # one per entity
        source = load_rules(conn, PID, "transaction", layer="source")
        target = load_rules(conn, PID, "transaction", layer="target")
        assert {r.rule.id for r in source} >= {"T01", "T02", "T05", "T07", "R01"}
        assert target and all(r.rule.layer == "target" for r in target)


def test_validation_of_a_run_logs_every_rule(extracted: tuple[str, int]) -> None:
    dsn, run_id = extracted
    result = run_validation(_loaded(dsn), dsn=dsn, run_id=run_id)
    assert result.return_code is ReturnCode.SUCCESS
    district = result.entity("district")
    by = district.by_rule()
    assert by[f"{PID}.D01a"].rows == 1 and by[f"{PID}.D01b"].rows == 1  # district 69
    for e in result.entities:
        assert e.rows_out == e.rows_in > 0, e.entity
    with psycopg.connect(dsn) as conn:
        summaries = count(
            conn,
            "SELECT count(*) FROM ctl.step_log WHERE run_id = %s AND step = 'validate'",
            (run_id,),
        )
        rule_rows = count(
            conn,
            "SELECT count(*) FROM ctl.step_log WHERE run_id = %s AND step LIKE 'rule:%%'",
            (run_id,),
        )
        stage = count(conn, "SELECT count(*) FROM stage.transaction__src")
        bronze = count(
            conn, "SELECT count(*) FROM bronze.berka__trans WHERE _run_id = %s", (run_id,)
        )
    assert summaries == 8 and rule_rows >= 15
    assert stage == bronze


def test_future_dates_quarantine_then_reprocess_resolves(extracted: tuple[str, int]) -> None:
    dsn, run_id = extracted
    with psycopg.connect(dsn, autocommit=True) as conn:
        last = conn.execute("SELECT max(trans_date) FROM src.transaction").fetchone()
        assert last is not None
        conn.execute("UPDATE src.replay_clock SET replay_date = %s - 1", (last[0],))
        late = count(conn, "SELECT count(*) FROM src.transaction WHERE trans_date = %s", (last[0],))
    result = run_validation(_loaded(dsn), dsn=dsn, run_id=run_id, entities=["transaction"])
    tx = result.entity("transaction")
    assert tx.rows_quarantined == late > 0
    assert tx.return_code is ReturnCode.QUALITY_THRESHOLD_BREACHED  # fixture batch is tiny
    with psycopg.connect(dsn, autocommit=True) as conn:
        assert (
            count(conn, "SELECT count(*) FROM quarantine.transaction WHERE reason = 'FUTURE_DATE'")
            == late
        )
        conn.execute("UPDATE src.replay_clock SET replay_date = %s", (last[0],))
        before = count(conn, "SELECT count(*) FROM stage.transaction__src")
    rep = reprocess(_loaded(dsn), dsn=dsn, entity="transaction", rule="T05")
    assert (rep.checked, rep.resolved, rep.still_open) == (late, late, 0)
    with psycopg.connect(dsn) as conn:
        statuses = conn.execute(
            "SELECT status, count(*) FROM quarantine.transaction GROUP BY status"
        ).fetchall()
        after = count(conn, "SELECT count(*) FROM stage.transaction__src")
        resolved_by = count(
            conn,
            "SELECT count(*) FROM quarantine.transaction WHERE resolved_run_id = %s",
            (rep.run_id,),
        )
    assert statuses == [("resolved", late)]
    assert after == before + late and resolved_by == late


def test_reprocess_discards_rows_that_still_fail(extracted: tuple[str, int]) -> None:
    dsn, run_id = extracted
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("UPDATE src.replay_clock SET replay_date = '2000-01-01'")
    run_validation(_loaded(dsn), dsn=dsn, run_id=run_id, entities=["transaction"])
    rep = reprocess(_loaded(dsn), dsn=dsn, entity="transaction", discard=True)
    assert rep.checked > 0 and rep.resolved == 0 and rep.discarded == rep.checked
    with psycopg.connect(dsn) as conn:
        assert count(conn, "SELECT count(*) FROM quarantine.transaction WHERE status = 'open'") == 0


def _clock_before_last_day(dsn: str) -> int:
    """Move the replay clock back a day: the last day's transactions become FUTURE_DATE."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        last = conn.execute("SELECT max(trans_date) FROM src.transaction").fetchone()
        assert last is not None
        conn.execute("UPDATE src.replay_clock SET replay_date = %s - 1", (last[0],))
        return count(conn, "SELECT count(*) FROM src.transaction WHERE trans_date = %s", (last[0],))


def _quarantine_state(dsn: str, run_id: int) -> tuple[dict[str, int], int]:
    with psycopg.connect(dsn) as conn:
        statuses = dict(
            conn.execute(
                "SELECT status, count(*) FROM quarantine.transaction WHERE run_id = %s"
                " GROUP BY status",
                (run_id,),
            ).fetchall()
        )
        counted = count(conn, "SELECT rows_quarantined FROM ctl.run WHERE run_id = %s", (run_id,))
    return statuses, counted


def test_revalidating_a_run_does_not_duplicate_quarantine(extracted: tuple[str, int]) -> None:
    """D3/D4: a repeat validate replaces the run's open rows, never brings discarded rows back,
    and ctl.run.rows_quarantined is the real count, not a running sum."""
    dsn, run_id = extracted
    late = _clock_before_last_day(dsn)
    assert late > 0
    for _ in range(2):
        result = run_validation(_loaded(dsn), dsn=dsn, run_id=run_id, entities=["transaction"])
        assert result.entity("transaction").rows_quarantined == late
    assert _quarantine_state(dsn, run_id) == ({"open": late}, late)

    rep = reprocess(_loaded(dsn), dsn=dsn, entity="transaction", discard=True)
    assert rep.discarded == late
    result = run_validation(_loaded(dsn), dsn=dsn, run_id=run_id, entities=["transaction"])
    tx = result.entity("transaction")
    assert tx.rows_quarantined == late  # still bad rows: they leave the stage ...
    assert tx.rows_out == tx.rows_in - late
    assert _quarantine_state(dsn, run_id) == ({"discarded": late}, late)  # ... but stay discarded


def test_cli_validate_and_reprocess(extracted: tuple[str, int]) -> None:
    dsn, run_id = extracted
    runner = CliRunner()
    env = {"E1BANK_DSN": dsn}
    out = runner.invoke(app, ["validate", "-p", str(P1_PIPELINE), "--run-id", str(run_id)], env=env)
    assert out.exit_code == 0, out.output
    assert "district" in out.output and "return code 0" in out.output
    out = runner.invoke(
        app, ["reprocess", "-p", str(P1_PIPELINE), "-e", "transaction", "-r", "T05"], env=env
    )
    assert out.exit_code == 2, out.output  # E4: nothing open to re-check is return code 2
    assert "checked 0" in out.output
    with psycopg.connect(dsn) as conn:
        status = conn.execute(
            "SELECT status, return_code FROM ctl.run ORDER BY run_id DESC LIMIT 1"
        ).fetchone()
    assert status == ("skipped", 2)  # D6


def test_cli_validate_exits_with_the_return_code(extracted: tuple[str, int]) -> None:
    """E4: code 1 (or 3) is the exit status, not 0; a config error exits 4, a usage error 64."""
    dsn, run_id = extracted
    _clock_before_last_day(dsn)
    runner = CliRunner()
    env = {"E1BANK_DSN": dsn}
    args = ["validate", "-p", str(P1_PIPELINE), "--run-id", str(run_id), "-e", "transaction"]
    out = runner.invoke(app, args, env=env)
    assert out.exit_code == 3, out.output  # the fixture batch is tiny: the share breaches
    assert "return code 3" in out.output
    out = runner.invoke(app, [*args[:-1], "no_such_entity"], env=env)
    assert out.exit_code == 4, out.output
    assert "unknown or disabled entities: no_such_entity" in out.output
    out = runner.invoke(app, args, env={"E1BANK_DSN": ""})
    assert out.exit_code == 64, out.output


@pytest.mark.slow
def test_full_berka_profile(pg_dsn: str) -> None:
    data = os.environ.get("BERKA_DATA_DIR")
    if not data:
        pytest.skip("set BERKA_DATA_DIR to the Berka .asc files")
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, Path(data))
    engine.advance(pg_dsn, 3000)
    loaded = _loaded(pg_dsn)
    run_id = run_extract(loaded, target_dsn=pg_dsn).run_id
    result = run_validation(loaded, dsn=pg_dsn, run_id=run_id)
    for e in result.entities:
        print(
            e.entity,
            e.rows_in,
            "fixed",
            e.rows_fixed,
            "quarantined",
            e.rows_quarantined,
            {k.split(".")[-1]: v.rows for k, v in e.by_rule().items() if v.rows},
        )
    tx = result.entity("transaction")
    assert tx.rows_in == 1_056_320
    district = result.entity("district").by_rule()
    assert district[f"{PID}.D01a"].rows + district[f"{PID}.D01b"].rows == 2
    assert result.return_code in (ReturnCode.SUCCESS, ReturnCode.SUCCESS_WITH_QUARANTINE)
