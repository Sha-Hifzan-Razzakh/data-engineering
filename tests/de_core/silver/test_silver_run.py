"""Silver load on the fixture bank: translations, idempotency, ordering, soft deletes, drift."""

from __future__ import annotations

from typing import Any

import psycopg
import pytest
from typer.testing import CliRunner

from de_core.cli import app
from de_core.errors import ReturnCode, SchemaDriftError, SourceError
from de_core.load import run_extract
from de_core.silver import reconcile_keys, run_silver
from tests.de_core.silver.conftest import P1_PIPELINE, Bank

pytestmark = pytest.mark.db
TRANS = 100  # a fixture transaction


def one(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0] if len(row) == 1 else row


def src_execute(dsn: str, *statements: str) -> None:
    """Change the source bypassing its updated_at trigger (to control ordering)."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("SET session_replication_role = replica")
        for stmt in statements:
            conn.execute(stmt)


def test_full_fixture_load_reconciles_and_translates(bank: Bank) -> None:
    result = run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    assert result.return_code == ReturnCode.SUCCESS
    by = {e.entity: e for e in result.entities}
    assert set(by) == {
        "district",
        "account",
        "client",
        "transaction",
        "disposition",
        "loan",
        "standing_order",
        "card",
    }
    for ent in result.entities:
        assert ent.reconciled, ent
        assert ent.inserted == ent.staged and ent.updated == 0
    assert by["transaction"].inserted == 11
    assert one(
        bank.dsn,
        "SELECT bool_and(matches_source) FROM ctl.reconciliation"
        " WHERE run_id = %s AND layer IN ('silver', 'quarantine')",
        (bank.run_id,),
    )
    # translations
    assert (
        one(bank.dsn, "SELECT gender, birth_date FROM silver.client WHERE client_id = 1")[0] == "F"
    )
    rows = dict(
        psycopg.connect(bank.dsn)
        .execute("SELECT direction, count(*) FROM silver.transaction GROUP BY 1")
        .fetchall()
    )
    assert set(rows) <= {"credit", "debit"}
    assert (
        one(
            bank.dsn,
            "SELECT count(*) FROM silver.transaction"
            " WHERE (direction = 'debit') <> (signed_amount_czk < 0)",
        )
        == 0
    )
    assert (
        one(
            bank.dsn,
            "SELECT count(*) FROM silver.transaction WHERE operation_en IS NULL"
            " OR category_en IS NULL",
        )
        == 0
    )
    assert one(
        bank.dsn, "SELECT crimes_95_missing, crimes_95 FROM silver.district WHERE district_id = 69"
    ) == (True, None)
    assert (
        one(bank.dsn, "SELECT purpose_en FROM silver.standing_order WHERE order_id = 29402")
        == "unspecified"
    )
    steps = one(
        bank.dsn,
        "SELECT count(*) FROM ctl.step_log WHERE run_id = %s"
        " AND step = 'silver_merge' AND status = 'succeeded'",
        (bank.run_id,),
    )
    assert steps == 8


def test_rerun_changes_nothing(bank: Bank) -> None:
    run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    before = one(bank.dsn, "SELECT count(*) FROM quarantine.transaction")
    hashes = one(
        bank.dsn, "SELECT string_agg(_row_hash, ',' ORDER BY trans_id) FROM silver.transaction"
    )
    again = run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    for ent in again.entities:
        assert (ent.inserted, ent.updated) == (0, 0), ent
        assert ent.unchanged == ent.staged
    assert one(bank.dsn, "SELECT count(*) FROM quarantine.transaction") == before
    assert (
        one(bank.dsn, "SELECT string_agg(_row_hash, ',' ORDER BY trans_id) FROM silver.transaction")
        == hashes
    )
    # the stage can be reused as is (after a reprocess)
    staged = run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id, from_stage=True)
    assert all(e.updated == 0 and e.inserted == 0 for e in staged.entities)


def test_older_update_never_overwrites_a_newer_one(bank: Bank) -> None:
    run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    original = one(bank.dsn, "SELECT updated_at FROM src.transaction WHERE trans_id = %s", (TRANS,))
    src_execute(
        bank.dsn,
        f"UPDATE src.transaction SET balance = 999, updated_at = now() WHERE trans_id = {TRANS}",
    )
    newer = run_extract(bank.loaded, target_dsn=bank.dsn, entities=["transaction"])
    res = run_silver(bank.loaded, dsn=bank.dsn, run_id=newer.run_id, entities=["transaction"])
    assert (res.entities[0].updated, res.entities[0].inserted) == (1, 0)
    assert (
        float(
            one(
                bank.dsn, "SELECT balance_czk FROM silver.transaction WHERE trans_id = %s", (TRANS,)
            )
        )
        == 999.0
    )

    # a late, older version of the same row arrives in a later batch
    src_execute(
        bank.dsn,
        f"UPDATE src.transaction SET balance = 555,"
        f" updated_at = '{original.isoformat()}' WHERE trans_id = {TRANS}",
    )
    late = run_extract(bank.loaded, target_dsn=bank.dsn, entities=["transaction"])
    res = run_silver(bank.loaded, dsn=bank.dsn, run_id=late.run_id, entities=["transaction"])
    assert res.entities[0].updated == 0
    assert (
        float(
            one(
                bank.dsn, "SELECT balance_czk FROM silver.transaction WHERE trans_id = %s", (TRANS,)
            )
        )
        == 999.0
    )


def test_deleted_source_key_is_soft_deleted_and_revived(bank: Bank) -> None:
    run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    with psycopg.connect(bank.dsn, autocommit=True) as conn:
        conn.execute(
            "CREATE TABLE public.saved AS SELECT * FROM src.transaction WHERE trans_id = %s",
            (TRANS,),
        )
        conn.execute("DELETE FROM src.transaction WHERE trans_id = %s", (TRANS,))
    run_id, results = reconcile_keys(bank.loaded, dsn=bank.dsn, entities=["transaction"])
    assert (results[0].missing, results[0].deleted, results[0].revived) == (1, 1, 0)
    assert (
        one(bank.dsn, "SELECT is_deleted FROM silver.transaction WHERE trans_id = %s", (TRANS,))
        is True
    )
    assert one(bank.dsn, "SELECT count(*) FROM silver.transaction WHERE is_deleted") == 1
    assert (
        one(
            bank.dsn,
            "SELECT status FROM ctl.step_log WHERE run_id = %s AND step = 'reconcile_keys'",
            (run_id,),
        )
        == "succeeded"
    )
    # rerunning is a no-op
    _, again = reconcile_keys(bank.loaded, dsn=bank.dsn, entities=["transaction"])
    assert (again[0].deleted, again[0].revived) == (0, 0)

    with psycopg.connect(bank.dsn, autocommit=True) as conn:
        conn.execute("INSERT INTO src.transaction SELECT * FROM public.saved")
    _, back = reconcile_keys(bank.loaded, dsn=bank.dsn, entities=["transaction"])
    assert back[0].revived == 1
    assert one(bank.dsn, "SELECT count(*) FROM silver.transaction WHERE is_deleted") == 0


def test_empty_source_refuses_to_delete_everything(bank: Bank) -> None:
    run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    src_execute(bank.dsn, "DELETE FROM src.card")
    with pytest.raises(SourceError):
        reconcile_keys(bank.loaded, dsn=bank.dsn, entities=["card"])
    assert one(bank.dsn, "SELECT count(*) FROM silver.card WHERE is_deleted") == 0


def test_dropped_source_column_fails_before_any_load(bank: Bank) -> None:
    src_execute(bank.dsn, "ALTER TABLE src.loan DROP COLUMN payments")
    with pytest.raises(SchemaDriftError, match="payments"):
        run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    assert (
        one(
            bank.dsn,
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'silver'"
            " AND tablename <> 'code_map'",
        )
        == 0
    )
    assert (
        one(
            bank.dsn,
            "SELECT return_code FROM ctl.step_log WHERE run_id = %s"
            " AND step = 'schema_drift' AND status = 'failed'",
            (bank.run_id,),
        )
        == 4
    )
    runner = CliRunner()
    out = runner.invoke(
        app,
        env={"E1BANK_DSN": bank.dsn},
        args=["silver", "-p", str(P1_PIPELINE), "--target-dsn", bank.dsn],
    )
    assert out.exit_code == 4, out.output


def test_retyped_source_column_fails(bank: Bank) -> None:
    src_execute(bank.dsn, "ALTER TABLE src.card ALTER COLUMN type TYPE varchar(20)")
    with pytest.raises(SchemaDriftError, match="retyped"):
        run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id, entities=["card"])


def test_new_nullable_column_is_added_to_bronze_with_a_warning(
    bank: Bank, caplog: pytest.LogCaptureFixture
) -> None:
    src_execute(bank.dsn, "ALTER TABLE src.loan ADD COLUMN purpose text")
    result = run_silver(bank.loaded, dsn=bank.dsn, run_id=bank.run_id)
    assert result.return_code == ReturnCode.SUCCESS
    loan = next(d for d in result.drift if d.entity == "loan")
    assert loan.new == ["purpose"] and loan.added_to_bronze == ["purpose"]
    assert "new source columns" in caplog.text
    assert (
        one(
            bank.dsn,
            "SELECT count(*) FROM information_schema.columns WHERE"
            " table_schema = 'bronze' AND table_name = 'berka__loan'"
            " AND column_name = 'purpose'",
        )
        == 1
    )


def test_unknown_code_is_quarantined_not_defaulted(bank: Bank) -> None:
    src_execute(
        bank.dsn,
        f"UPDATE src.transaction SET operation = 'NEZNAMY',"
        f" updated_at = now() WHERE trans_id = {TRANS}",
    )
    run_extract_id = run_extract(bank.loaded, target_dsn=bank.dsn).run_id
    result = run_silver(bank.loaded, dsn=bank.dsn, run_id=run_extract_id)
    trans = next(e for e in result.entities if e.entity == "transaction")
    assert trans.quarantined_target == 1
    assert trans.reconciled
    reason, rules = one(
        bank.dsn,
        "SELECT reason, failed_rules FROM quarantine.transaction"
        " WHERE trans_id = %s AND run_id = %s",
        (TRANS, run_extract_id),
    )
    assert reason == "MISSING_REQUIRED_VALUE" and any("operation_en" in r for r in rules)
    assert (
        one(bank.dsn, "SELECT count(*) FROM silver.transaction WHERE trans_id = %s", (TRANS,)) == 0
    )


def test_cli_silver_and_reconcile_keys(bank: Bank) -> None:
    runner = CliRunner()
    out = runner.invoke(
        app,
        env={"E1BANK_DSN": bank.dsn},
        args=["silver", "-p", str(P1_PIPELINE), "--target-dsn", bank.dsn],
    )
    assert out.exit_code == 0, out.output
    assert "transaction" in out.output
    out = runner.invoke(
        app,
        env={"E1BANK_DSN": bank.dsn},
        args=[
            "reconcile-keys",
            "-p",
            str(P1_PIPELINE),
            "--target-dsn",
            bank.dsn,
            "-e",
            "transaction",
        ],
    )
    assert out.exit_code == 2, out.output  # nothing flagged or revived: return code 2
    out = runner.invoke(
        app,
        env={"E1BANK_DSN": bank.dsn},
        args=["drift-check", "-p", str(P1_PIPELINE)],
    )
    assert out.exit_code == 0, out.output
