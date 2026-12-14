"""``engine run`` on the P1 fixture bank: the P1 acceptance and production-feature tests.

Each test starts from a replayed fixture bank (nothing extracted yet) with synthetic ECB rates,
and drives the whole lifecycle: lock, drift, extract, silver, gold, watermark, observations.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from typer.testing import CliRunner

import e1.p1.engine_steps  # noqa: F401  (registers the P1 gold step)
from de_core.cli import app
from de_core.config import LoadedConfig
from de_core.engine import InjectedFailure, pipeline_lock, run_pipeline
from de_core.engine import steps as engine_steps
from de_core.errors import ReturnCode
from de_core.silver import reconcile_keys
from de_core.state import migrate
from e1.p1.ecb_synth import write_synthetic_ecb
from e1.p1.gold_dims import load_fx
from e1.p1.gold_facts import FACT_TABLES
from e1.replay import engine
from tests.de_core.silver.conftest import FIXTURES, P1_PIPELINE, p1

pytestmark = pytest.mark.db

PID = "e1_p1_core_banking"
TRANS = 105  # 300 CZK remittance from account 1 on 2021-01-10


@dataclass
class Bank:
    dsn: str
    loaded: LoadedConfig


def one(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0] if len(row) == 1 else row


def rows(dsn: str, query: str, params: Any = None) -> list[tuple[Any, ...]]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(query, params).fetchall()


def src(dsn: str, statement: str, params: Any = None) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(statement, params)


def watermarks(dsn: str) -> dict[str, tuple[str, int]]:
    return {
        e: (v, r)
        for e, v, r in rows(
            dsn,
            "SELECT entity, last_value, last_run_id FROM ctl.watermark WHERE pipeline_id = %s",
            (PID,),
        )
    }


def gold(dsn: str, *, lineage: bool = True) -> dict[str, list[tuple[Any, ...]]]:
    """Every fact row; ``lineage=False`` drops ``_run_id`` / ``_updated_at`` (a rebuild
    writes the same content under its own run)."""
    out = {}
    for t in FACT_TABLES:
        schema, table = t.split(".")
        cols = [
            c
            for (c,) in rows(
                dsn,
                "SELECT column_name FROM information_schema.columns"
                " WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
                (schema, table),
            )
            if lineage or c not in ("_run_id", "_updated_at")
        ]
        out[t] = rows(dsn, f"SELECT {', '.join(cols)} FROM {t} ORDER BY 1, 2")
    return out


def silver_amount(dsn: str) -> Any:
    return one(dsn, "SELECT amount_czk FROM silver.transaction WHERE trans_id = %s", (TRANS,))


def silver_tx(dsn: str) -> list[tuple[Any, ...]]:
    return rows(
        dsn,
        "SELECT trans_id, amount_czk, balance_czk, is_deleted FROM silver.transaction"
        " ORDER BY trans_id",
    )


def steps(dsn: str, run_id: int) -> list[tuple[str, str]]:
    return [
        (s, st)
        for s, st in rows(
            dsn,
            "SELECT step, status FROM ctl.step_log WHERE run_id = %s ORDER BY step_no",
            (run_id,),
        )
    ]


@pytest.fixture
def bank(pg_dsn: str, tmp_path: Path) -> Iterator[Bank]:
    """The replayed fixture bank, nothing extracted yet, synthetic ECB rates loaded."""
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, FIXTURES)
    engine.advance(pg_dsn, 120)
    loaded = p1(pg_dsn)
    ecb = write_synthetic_ecb(tmp_path / "ecb.csv", date(2020, 12, 1), date(2022, 12, 31))
    load_fx(loaded, dsn=pg_dsn, start=date(2021, 1, 1), end=date(2022, 12, 31), csv_path=ecb)
    yield Bank(pg_dsn, loaded)


@pytest.fixture
def ran(bank: Bank) -> tuple[Bank, int]:
    """The fixture bank after one successful ``engine run``."""
    result = run_pipeline(bank.loaded, dsn=bank.dsn)
    assert result.return_code == ReturnCode.SUCCESS
    assert result.run_id is not None
    return bank, result.run_id


def test_first_run_lands_bronze_silver_gold_and_moves_the_watermark(bank: Bank) -> None:
    dsn = bank.dsn
    result = run_pipeline(bank.loaded, dsn=dsn)
    assert result.return_code == ReturnCode.SUCCESS
    run_id = result.run_id
    assert run_id is not None
    assert one(dsn, "SELECT count(*) FROM gold.fact_transaction") == 11
    status, code, chash = one(
        dsn, "SELECT status, return_code, config_hash FROM ctl.run WHERE run_id = %s", (run_id,)
    )
    assert (status, code) == ("succeeded", 0)
    assert chash == bank.loaded.config_hash  # config_hash stored on the run
    names = [s for s, _ in steps(dsn, run_id)]
    assert names[:2] == ["lock", "schema_drift"]
    order = [names.index(n) for n in ("schema_drift", "watermark", "observe")]
    assert order == sorted(order)
    assert any(n.startswith("gold:") for n in names)
    marks = watermarks(dsn)
    assert marks and {r for _, r in marks.values()} == {run_id}
    assert result.watermark_moved


def test_rerun_changes_zero_rows(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    before_silver, before_gold = silver_tx(bank.dsn), gold(bank.dsn)
    before_runs = one(bank.dsn, "SELECT max(_run_id) FROM silver.transaction")
    result = run_pipeline(bank.loaded, dsn=bank.dsn)
    assert result.return_code in (ReturnCode.SUCCESS, ReturnCode.NO_NEW_DATA)
    assert silver_tx(bank.dsn) == before_silver
    assert gold(bank.dsn) == before_gold
    # no silver row was touched by the second run
    assert one(bank.dsn, "SELECT max(_run_id) FROM silver.transaction") == before_runs
    assert result.gold is not None and result.gold.rows == 0


def test_run_while_another_holds_the_lock_exits_2(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    marks = watermarks(bank.dsn)
    with pipeline_lock(bank.dsn, PID):
        result = run_pipeline(bank.loaded, dsn=bank.dsn)
        cli = CliRunner().invoke(app, ["run", str(P1_PIPELINE), "--target-dsn", bank.dsn])
    assert result.return_code == ReturnCode.NO_NEW_DATA and result.mode == "skipped"
    assert cli.exit_code == 2, cli.output
    assert one(
        bank.dsn, "SELECT status, return_code FROM ctl.run WHERE run_id = %s", (result.run_id,)
    ) == ("skipped", 2)
    assert steps(bank.dsn, result.run_id) == [("lock", "skipped")]  # type: ignore[arg-type]
    assert watermarks(bank.dsn) == marks


def test_two_runs_started_together_second_exits_2_and_watermark_moves_once(
    bank: Bank, monkeypatch: pytest.MonkeyPatch
) -> None:
    inside, release = threading.Event(), threading.Event()
    real = engine_steps.gold_step_for(PID)
    assert real is not None

    def held(conn: psycopg.Connection[Any], **kw: Any) -> Any:
        inside.set()
        assert release.wait(60)
        return real(conn, **kw)

    monkeypatch.setitem(engine_steps._GOLD, PID, held)
    results: dict[str, Any] = {}
    first = threading.Thread(
        target=lambda: results.setdefault("a", run_pipeline(bank.loaded, dsn=bank.dsn))
    )
    first.start()
    assert inside.wait(120)
    second = run_pipeline(bank.loaded, dsn=bank.dsn)
    release.set()
    first.join(120)
    a = results["a"]
    assert a.return_code == ReturnCode.SUCCESS
    assert second.return_code == ReturnCode.NO_NEW_DATA and second.mode == "skipped"
    marks = watermarks(bank.dsn)
    assert {r for _, r in marks.values()} == {a.run_id}
    moved = one(bank.dsn, "SELECT count(*) FROM ctl.step_log WHERE step = 'watermark'")
    assert moved == 1


def test_failure_in_gold_leaves_the_watermark_and_the_next_run_reprocesses(
    ran: tuple[Bank, int],
) -> None:
    bank, _ = ran
    dsn = bank.dsn
    marks, before_silver, before_gold = watermarks(dsn), silver_tx(dsn), gold(dsn)
    src(
        dsn,
        "UPDATE src.transaction SET amount = 301, updated_at = now() WHERE trans_id = %s",
        (TRANS,),
    )
    with pytest.raises(InjectedFailure):
        run_pipeline(bank.loaded, dsn=dsn, fail_at="gold")
    failed = one(dsn, "SELECT max(run_id) FROM ctl.run WHERE params->>'engine' = 'true'")
    status, code, params = one(
        dsn, "SELECT status, return_code, params FROM ctl.run WHERE run_id = %s", (failed,)
    )
    assert (status, code) == ("failed", 4)
    assert params["failed_step"] == "transform" and params["extracted"] is True
    assert ("failed:transform", "failed") in steps(dsn, failed)
    # silver, gold and the watermark rolled back together
    assert watermarks(dsn) == marks
    assert silver_tx(dsn) == before_silver
    assert gold(dsn) == before_gold

    again = run_pipeline(bank.loaded, dsn=dsn)  # resumes the failed run from silver
    assert again.resumed and again.run_id == failed and again.attempt == 2
    assert again.return_code == ReturnCode.SUCCESS
    assert silver_amount(dsn) == 301
    assert (
        one(dsn, "SELECT amount_czk FROM gold.fact_transaction WHERE trans_id = %s", (TRANS,))
        == 301
    )
    assert {r for _, r in watermarks(dsn).values()} == {failed}
    assert one(dsn, "SELECT status FROM ctl.run WHERE run_id = %s", (failed,)) == "succeeded"


def test_failure_at_the_watermark_rolls_back_silver_and_gold(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    marks, before_silver = watermarks(bank.dsn), silver_tx(bank.dsn)
    src(
        bank.dsn,
        "UPDATE src.transaction SET amount = 302, updated_at = now() WHERE trans_id = %s",
        (TRANS,),
    )
    with pytest.raises(InjectedFailure):
        run_pipeline(bank.loaded, dsn=bank.dsn, fail_at="watermark")
    assert watermarks(bank.dsn) == marks
    assert silver_tx(bank.dsn) == before_silver


def test_failure_before_bronze_lands_starts_a_new_run(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    with pytest.raises(InjectedFailure):
        run_pipeline(bank.loaded, dsn=bank.dsn, fail_at="extract")
    failed = one(bank.dsn, "SELECT max(run_id) FROM ctl.run WHERE params->>'engine' = 'true'")
    nxt = run_pipeline(bank.loaded, dsn=bank.dsn)
    assert not nxt.resumed and nxt.run_id is not None and nxt.run_id > failed


def test_missing_fx_rate_returns_3_keeps_silver_and_the_watermark(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    dsn = bank.dsn
    marks, before_gold = watermarks(dsn), gold(dsn)
    src(
        dsn,
        "UPDATE src.transaction SET amount = 303, updated_at = now() WHERE trans_id = %s",
        (TRANS,),
    )
    src(dsn, "DELETE FROM silver.fx_rate_daily WHERE currency = 'CZK' AND rate_date = '2021-01-10'")
    result = run_pipeline(bank.loaded, dsn=dsn)
    assert result.return_code == ReturnCode.QUALITY_THRESHOLD_BREACHED
    assert silver_amount(dsn) == 303
    assert gold(dsn) == before_gold
    assert watermarks(dsn) == marks
    assert ("gold:check", "failed") in steps(dsn, result.run_id)  # type: ignore[arg-type]
    params = one(dsn, "SELECT params FROM ctl.run WHERE run_id = %s", (result.run_id,))
    assert params["breach"] == "gold"
    # D2: a code 3 that is not a validation breach still resumes into the same run
    again = run_pipeline(bank.loaded, dsn=dsn)
    assert again.resumed and again.run_id == result.run_id and again.attempt == 2
    assert again.notice == ""


def test_validation_breach_is_not_resumed(ran: tuple[Bank, int]) -> None:
    """D2/D4: a run that ended 3 because a source row broke a quarantine rule is closed as it
    is; the next run extracts afresh (so a fixed source row gets through) instead of resuming
    into the same bronze batch, and rows_quarantined stays the true count."""
    bank, _ = ran
    dsn = bank.dsn
    src(  # T02 NEGATIVE_AMOUNT: quarantined, and 1 of 1 rows breaches the threshold
        dsn,
        "UPDATE src.transaction SET amount = -5, updated_at = now() WHERE trans_id = %s",
        (TRANS,),
    )
    bad = run_pipeline(bank.loaded, dsn=dsn)
    assert bad.return_code == ReturnCode.QUALITY_THRESHOLD_BREACHED
    status, code, quarantined, params = one(
        dsn,
        "SELECT status, return_code, rows_quarantined, params FROM ctl.run WHERE run_id = %s",
        (bad.run_id,),
    )
    assert (status, code, quarantined, params["breach"]) == ("failed", 3, 1, "validation")

    src(  # the source is fixed
        dsn,
        "UPDATE src.transaction SET amount = 304, updated_at = now() WHERE trans_id = %s",
        (TRANS,),
    )
    cli = CliRunner().invoke(app, ["run", str(P1_PIPELINE), "--target-dsn", dsn])
    assert cli.exit_code == 0, cli.output
    assert f"run {bad.run_id} ended with return code 3 because validation breached" in cli.output
    assert "resumed" not in cli.output.split("not resumed")[-1]
    latest = one(dsn, "SELECT max(run_id) FROM ctl.run WHERE params->>'engine' = 'true'")
    assert latest > bad.run_id  # type: ignore[operator]
    assert silver_amount(dsn) == 304
    assert one(
        dsn,
        "SELECT status, return_code, rows_quarantined, params->>'attempts' FROM ctl.run"
        " WHERE run_id = %s",
        (bad.run_id,),
    ) == ("failed", 3, 1, "1")  # left as it was, never re-attempted
    assert (
        one(dsn, "SELECT count(*) FROM quarantine.transaction WHERE run_id = %s", (bad.run_id,))
        == 1
    )


def test_config_error_inside_the_run_is_recorded_and_exits_4(
    bank: Bank, monkeypatch: pytest.MonkeyPatch
) -> None:
    """E2: a ConfigError after the run opened closes it with 4 and the CLI exits 4 (not 2)."""
    from de_core.engine import run as engine_run
    from de_core.errors import ConfigError

    def broken(*_: Any, **__: Any) -> None:
        raise ConfigError("entity transaction: bad contract")

    monkeypatch.setattr(engine_run, "_drift", broken)
    cli = CliRunner().invoke(app, ["run", str(P1_PIPELINE), "--target-dsn", bank.dsn])
    assert cli.exit_code == 4, cli.output
    assert "engine run failed: entity transaction: bad contract" in cli.output
    assert "Traceback" not in cli.output
    assert one(
        bank.dsn, "SELECT status, return_code FROM ctl.run ORDER BY run_id DESC LIMIT 1"
    ) == ("failed", 4)


def test_one_amount_change_changes_one_silver_row_and_one_gold_row(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    dsn = bank.dsn
    before_silver = silver_tx(dsn)
    before = rows(dsn, "SELECT * FROM gold.fact_transaction ORDER BY trans_id")
    src(
        dsn,
        "UPDATE src.transaction SET amount = 450, updated_at = now() WHERE trans_id = %s",
        (TRANS,),
    )
    result = run_pipeline(bank.loaded, dsn=dsn)
    assert result.return_code == ReturnCode.SUCCESS
    run_id = result.run_id
    changed_silver = [r for r in silver_tx(dsn) if r not in before_silver]
    assert [r[0] for r in changed_silver] == [TRANS]
    assert one(dsn, "SELECT count(*) FROM silver.transaction WHERE _run_id = %s", (run_id,)) == 1
    after = rows(dsn, "SELECT * FROM gold.fact_transaction ORDER BY trans_id")
    assert len(after) == len(before)
    diff = [a for a, b in zip(after, before, strict=True) if a != b]
    assert len(diff) == 1 and TRANS in diff[0]


def test_deleted_source_row_is_flagged_by_reconcile_and_leaves_gold(
    ran: tuple[Bank, int],
) -> None:
    bank, _ = ran
    dsn = bank.dsn
    src(dsn, "DELETE FROM src.transaction WHERE trans_id = %s", (TRANS,))
    _, results = reconcile_keys(bank.loaded, dsn=dsn, entities=["transaction"])
    assert sum(r.deleted for r in results) == 1
    assert one(dsn, "SELECT is_deleted FROM silver.transaction WHERE trans_id = %s", (TRANS,))
    result = run_pipeline(bank.loaded, dsn=dsn)
    assert result.return_code in (ReturnCode.SUCCESS, ReturnCode.NO_NEW_DATA)
    assert one(dsn, "SELECT count(*) FROM gold.fact_transaction WHERE trans_id = %s", (TRANS,)) == 0
    assert one(dsn, "SELECT count(*) FROM gold.fact_transaction") == 10


def test_run_counts_match_the_tables(bank: Bank) -> None:
    dsn = bank.dsn
    result = run_pipeline(bank.loaded, dsn=dsn)
    run_id = result.run_id
    rows_read, rows_written = one(
        dsn, "SELECT rows_read, rows_written FROM ctl.run WHERE run_id = %s", (run_id,)
    )
    bronze = 0
    for ent in bank.loaded.config.resolved_entities():
        if ent.entity.enabled:
            bronze += one(
                dsn, f"SELECT count(*) FROM {ent.entity.bronze} WHERE _run_id = %s", (run_id,)
            )
    assert rows_written == bronze > 0
    assert rows_read == bronze
    recon = dict(
        rows(
            dsn,
            "SELECT entity || '/' || layer, row_count FROM ctl.reconciliation WHERE run_id = %s",
            (run_id,),
        )
    )
    assert recon["transaction:gold/gold"] == one(dsn, "SELECT count(*) FROM gold.fact_transaction")
    assert recon["transaction/bronze"] == one(
        dsn, "SELECT count(*) FROM bronze.berka__trans WHERE _run_id = %s", (run_id,)
    )


def test_observations_are_written_with_bands(ran: tuple[Bank, int]) -> None:
    bank, run_id = ran
    obs = {
        (e, m): (v, lo, hi, b)
        for e, m, v, lo, hi, b in rows(
            bank.dsn,
            "SELECT entity, metric, value, expected_low, expected_high, breached"
            " FROM ctl.observation WHERE run_id = %s",
            (run_id,),
        )
    }
    assert ("transaction", "volume") in obs
    assert ("transaction", "freshness_s") in obs
    v, lo, hi, breached = obs[("transaction", "freshness_s")]
    assert lo == 0 and hi == 15 * 60
    v, lo, hi, breached = obs[("transaction", "null_rate:trans_id")]
    assert (v, lo, hi, breached) == (0, 0, 0, False)
    assert ("transaction", "p50:amount_czk") in obs
    # a second run has history, so volume gets a band around the median
    again = run_pipeline(bank.loaded, dsn=bank.dsn)
    lo, hi = one(
        bank.dsn,
        "SELECT expected_low, expected_high FROM ctl.observation"
        " WHERE run_id = %s AND entity = 'transaction' AND metric = 'volume'",
        (again.run_id,),
    )
    assert lo is not None and hi is not None and lo < hi
    assert ("observe", "succeeded") in steps(bank.dsn, again.run_id)  # type: ignore[arg-type]


def test_backfill_reads_the_window_and_leaves_the_watermark(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    dsn = bank.dsn
    marks = watermarks(dsn)
    src(
        dsn,
        "UPDATE src.transaction SET amount = 460, updated_at = now() WHERE trans_id = %s",
        (TRANS,),
    )
    start = datetime.now(UTC) - timedelta(days=3650)
    result = run_pipeline(bank.loaded, dsn=dsn, backfill_from=start)
    assert result.mode == "backfill" and result.return_code == ReturnCode.SUCCESS
    assert result.extract is not None
    assert sum(e.rows_read for e in result.extract.entities) > 1  # whole window, not the delta
    assert silver_amount(dsn) == 460
    assert watermarks(dsn) == marks
    assert not result.watermark_moved


def test_rebuild_gold_from_silver_reproduces_gold(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    before = gold(bank.dsn, lineage=False)
    result = run_pipeline(bank.loaded, dsn=bank.dsn, rebuild_layer="gold")
    assert result.mode == "rebuild" and result.return_code == ReturnCode.SUCCESS
    assert result.extract is None and not result.watermark_moved
    assert gold(bank.dsn, lineage=False) == before


def test_rebuild_silver_from_bronze_reproduces_silver_and_gold(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    dsn = bank.dsn
    src(
        dsn,
        "UPDATE src.transaction SET amount = 470, updated_at = now() WHERE trans_id = %s",
        (TRANS,),
    )
    assert run_pipeline(bank.loaded, dsn=dsn).return_code == ReturnCode.SUCCESS
    marks, before_silver = watermarks(dsn), silver_tx(dsn)
    before_gold = gold(dsn, lineage=False)
    result = run_pipeline(bank.loaded, dsn=dsn, rebuild_layer="silver")
    assert result.return_code == ReturnCode.SUCCESS
    assert len(result.silver) == 2  # both bronze runs replayed, oldest first
    assert silver_tx(dsn) == before_silver  # newer change (470) still wins
    assert gold(dsn, lineage=False) == before_gold
    assert watermarks(dsn) == marks


def test_cli_engine_run(bank: Bank) -> None:
    res = CliRunner().invoke(app, ["run", str(P1_PIPELINE), "--target-dsn", bank.dsn])
    assert res.exit_code == 0, res.output
    assert "return code 0" in res.output
    bad = CliRunner().invoke(
        app, ["run", str(P1_PIPELINE), "--target-dsn", bank.dsn, "--rebuild-layer", "bronze"]
    )
    assert bad.exit_code == 64, bad.output  # E1: a usage error, not "no new data"


def test_gold_cli_takes_the_pipeline_lock(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    with pipeline_lock(bank.dsn, PID):
        res = CliRunner().invoke(
            app, ["gold", "facts", "--pipeline", str(P1_PIPELINE), "--target-dsn", bank.dsn]
        )
    assert res.exit_code == 2, res.output


def test_rebuild_silver_keeps_soft_deletes_from_reconcile(ran: tuple[Bank, int]) -> None:
    bank, _ = ran
    dsn = bank.dsn
    src(dsn, "DELETE FROM src.transaction WHERE trans_id = %s", (TRANS,))
    reconcile_keys(bank.loaded, dsn=dsn, entities=["transaction"])
    assert run_pipeline(bank.loaded, dsn=dsn).return_code in (
        ReturnCode.SUCCESS,
        ReturnCode.NO_NEW_DATA,
    )
    before_silver, before_gold = silver_tx(dsn), gold(dsn, lineage=False)
    result = run_pipeline(bank.loaded, dsn=dsn, rebuild_layer="silver")
    assert result.return_code == ReturnCode.SUCCESS
    assert silver_tx(dsn) == before_silver  # the bronze copy of 105 does not revive it
    assert gold(dsn, lineage=False) == before_gold
    assert one(dsn, "SELECT count(*) FROM gold.fact_transaction") == 10
