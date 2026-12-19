"""P1 gold facts on the fixture bank: content, partitions, snapshots, loans, reruns, failures."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg
import pytest
from typer.testing import CliRunner

from de_core.cli import app
from de_core.errors import ReturnCode
from de_core.load import run_extract
from de_core.silver import run_silver
from e1.p1.ecb_synth import write_synthetic_ecb
from e1.p1.fx import aed_per_czk
from e1.p1.gold_dims import build_dims, load_fx, replay_clock
from e1.p1.gold_facts import FACT_TABLES, build_facts
from e1.replay import engine
from tests.e1.p1.conftest import P1_PIPELINE, Bank

pytestmark = pytest.mark.db


@dataclass
class Gold:
    bank: Bank
    clock: date
    ecb: Path

    @property
    def dsn(self) -> str:
        return self.bank.dsn


def one(dsn: str, query: str, params: Any = None) -> Any:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(query, params).fetchone()
    assert row is not None
    return row[0] if len(row) == 1 else row


def rows(dsn: str, query: str, params: Any = None) -> list[tuple[Any, ...]]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(query, params).fetchall()


def snapshot(dsn: str) -> dict[str, list[tuple[Any, ...]]]:
    return {t: rows(dsn, f"SELECT * FROM {t} ORDER BY 1, 2") for t in FACT_TABLES}


@pytest.fixture
def gold(silver_bank: Bank, tmp_path: Path) -> Iterator[Gold]:
    """Fixture bank through silver, synthetic ECB rates for 2021-2022, dims built."""
    ecb = write_synthetic_ecb(tmp_path / "ecb.csv", date(2020, 12, 1), date(2022, 12, 31))
    load_fx(
        silver_bank.loaded,
        dsn=silver_bank.dsn,
        start=date(2021, 1, 1),
        end=date(2022, 12, 31),
        csv_path=ecb,
    )
    build_dims(silver_bank.loaded, dsn=silver_bank.dsn)
    with psycopg.connect(silver_bank.dsn) as conn:
        clock = replay_clock(conn)
    assert clock is not None
    yield Gold(silver_bank, clock, ecb)


def test_facts_built_from_silver(gold: Gold) -> None:
    dsn = gold.dsn
    result = build_facts(gold.bank.loaded, dsn=dsn)
    assert result.return_code == ReturnCode.SUCCESS
    assert result.clock == gold.clock

    # every fixture transaction (ids 100-110) lands once
    assert one(dsn, "SELECT count(*) FROM gold.fact_transaction") == 11
    # transaction 105: 300 CZK remittance from account 1 on 2021-01-10 (Sunday, carried rate)
    rate = one(
        dsn,
        "SELECT aed_per_unit, rate_carried_forward FROM silver.fx_rate_daily"
        " WHERE currency = 'CZK' AND rate_date = '2021-01-10'",
    )
    fact = one(
        dsn,
        "SELECT f.trans_date, f.date_sk, f.direction, f.category, f.amount_czk,"
        " f.signed_amount_czk, f.amount_aed, f.signed_amount_aed, f.balance_aed,"
        " f.rate_carried_forward, a.account_id, c.client_id, f.client_age_at_transaction"
        " FROM gold.fact_transaction f"
        " JOIN gold.dim_account a ON a.account_sk = f.account_sk"
        " JOIN gold.dim_client c ON c.client_sk = f.owner_client_sk"
        " WHERE f.trans_id = 105",
    )
    assert fact[:6] == (
        date(2021, 1, 10),
        20210110,
        "debit",
        "household payment",
        Decimal("300.00"),
        Decimal("-300.00"),
    )
    assert fact[6] == (Decimal("300") * rate[0]).quantize(Decimal("0.01"))
    assert fact[7] == -fact[6]
    assert fact[8] == (Decimal("450") * rate[0]).quantize(Decimal("0.01"))
    assert fact[9] is rate[1] is True
    # client 1 (born 1998-12-13 after the shift) is 22 on 2021-01-10
    assert fact[10:] == (1, 1, 22)

    # the AED rate is the ECB cross rate through the dollar peg
    usd, czk = one(
        dsn,
        "SELECT (SELECT per_eur FROM silver.fx_rate_daily WHERE currency = 'USD'"
        "        AND rate_date = '2021-01-08'),"
        "       (SELECT per_eur FROM silver.fx_rate_daily WHERE currency = 'CZK'"
        "        AND rate_date = '2021-01-08')",
    )
    assert rate[0] == aed_per_czk(usd, czk)

    # reconciliation rows written and matching
    recon = rows(
        dsn,
        "SELECT entity, layer, row_count, amount_total, matches_source FROM ctl.reconciliation"
        " WHERE run_id = %s ORDER BY entity, layer",
        (result.run_id,),
    )
    assert [(e, layer, ok) for e, layer, _, _, ok in recon] == [
        ("account_balance", "gold", True),
        ("account_balance", "silver", None),
        ("transaction", "gold", True),
        ("transaction", "silver", None),
    ]
    assert all(r.matches for r in result.reconciliation)
    assert one(dsn, "SELECT return_code FROM ctl.run WHERE run_id = %s", (result.run_id,)) == 0


def test_month_predicate_reads_one_partition(gold: Gold) -> None:
    build_facts(gold.bank.loaded, dsn=gold.dsn)
    plan = "\n".join(
        r[0]
        for r in rows(
            gold.dsn,
            "EXPLAIN SELECT sum(amount_czk) FROM gold.fact_transaction"
            " WHERE trans_date >= DATE '2021-03-01' AND trans_date < DATE '2021-04-01'",
        )
    )
    assert "fact_transaction_2021_03" in plan
    scanned = {w for w in plan.replace("(", " ").split() if w.startswith("fact_transaction_")}
    assert scanned == {"fact_transaction_2021_03"}, plan
    # 84 monthly partitions plus the default one, which stays empty
    assert (
        one(
            gold.dsn,
            "SELECT count(*) FROM pg_inherits WHERE inhparent = 'gold.fact_transaction'::regclass",
        )
        == 85
    )
    assert one(gold.dsn, "SELECT count(*) FROM gold.fact_transaction_default") == 0


def test_rerun_changes_nothing(gold: Gold) -> None:
    build_facts(gold.bank.loaded, dsn=gold.dsn)
    before = snapshot(gold.dsn)
    again = build_facts(gold.bank.loaded, dsn=gold.dsn)
    assert again.return_code == ReturnCode.NO_NEW_DATA
    assert again.changed == 0
    assert snapshot(gold.dsn) == before
    assert again.since == again.silver_run_id


def test_balance_snapshot_carries_days_without_transactions(gold: Gold) -> None:
    dsn = gold.dsn
    build_facts(gold.bank.loaded, dsn=dsn)
    snap = rows(
        dsn,
        "SELECT s.balance_date, s.closing_balance_czk, s.credits_czk, s.debits_czk,"
        " s.transaction_count, s.is_carried FROM gold.fact_account_balance_daily s"
        " JOIN gold.dim_account a ON a.account_sk = s.account_sk WHERE a.account_id = 1"
        " AND s.balance_date <= '2021-01-04' ORDER BY 1",
    )
    assert snap == [
        (date(2021, 1, 1), Decimal("1000.00"), Decimal("1000.00"), Decimal("0"), 1, False),
        (date(2021, 1, 2), Decimal("1000.00"), Decimal("0"), Decimal("0"), 0, True),
        # two withdrawals on the 3rd: the day closes on the later one (trans 103)
        (date(2021, 1, 3), Decimal("750.00"), Decimal("0"), Decimal("250.00"), 2, False),
        (date(2021, 1, 4), Decimal("750.00"), Decimal("0"), Decimal("0"), 0, True),
    ]
    # one row per day from opening to the replay clock, for every account
    per_account = rows(
        dsn,
        "SELECT a.account_id, min(s.balance_date), max(s.balance_date), count(*)"
        " FROM gold.fact_account_balance_daily s"
        " JOIN gold.dim_account a ON a.account_sk = s.account_sk GROUP BY 1 ORDER BY 1",
    )
    opened = {1: date(2021, 1, 1), 2: date(2021, 1, 2), 3: date(2021, 1, 5)}
    assert per_account == [
        (acct, opened[acct], gold.clock, (gold.clock - opened[acct]).days + 1) for acct in (1, 2, 3)
    ]
    # the monthly aggregate agrees with the snapshot
    jan = one(
        dsn,
        "SELECT m.closing_balance_aed, m.transaction_count, m.credits_aed > 0"
        " FROM gold.agg_account_month m JOIN gold.dim_account a ON a.account_sk = m.account_sk"
        " WHERE a.account_id = 1 AND m.month_start = '2021-01-01'",
    )
    last_jan = one(
        dsn,
        "SELECT s.closing_balance_aed FROM gold.fact_account_balance_daily s"
        " JOIN gold.dim_account a ON a.account_sk = s.account_sk"
        " WHERE a.account_id = 1 AND s.balance_date = '2021-01-31'",
    )
    assert jan == (last_jan, 5, True)  # transactions 100, 102, 103, 105, 108


def _advance(gold: Gold, days: int) -> date:
    """Replay more days, then extract and silver, like the daily DAG does."""
    engine.advance(gold.dsn, days)
    run_id = run_extract(gold.bank.loaded, target_dsn=gold.dsn).run_id
    run_silver(gold.bank.loaded, dsn=gold.dsn, run_id=run_id)
    with psycopg.connect(gold.dsn) as conn:
        clock = replay_clock(conn)
    assert clock is not None
    return clock


def test_loan_milestones_fill_as_the_replay_advances(gold: Gold) -> None:
    dsn = gold.dsn
    build_facts(gold.bank.loaded, dsn=dsn)
    query = (
        "SELECT first_payment_date_sk, last_payment_date_sk, finished_date_sk, payments_made,"
        " paid_to_date_czk, status_code, maturity_date_sk FROM gold.fact_loan WHERE loan_id = 5314"
    )
    # loan 5314: 12 months from 2021-01-10, paid by UVER debits 109 and 110; still running
    first = one(dsn, query)
    assert first[:5] == (20210205, 20210305, None, 2, Decimal("3400.00"))
    assert first[6] == 20220110
    assert first[5] != "A"

    clock = _advance(gold, 300)  # the fixture's last staged day is the 2022-01-10 maturity
    assert clock >= date(2022, 1, 10)
    later = build_facts(gold.bank.loaded, dsn=dsn)
    assert later.return_code == ReturnCode.SUCCESS
    assert one(dsn, query)[2:6] == (20220110, 2, Decimal("3400.00"), "A")
    # loan 5316 (24 months from 2021-01-15) points at a 2023 maturity date in dim_date
    assert one(dsn, "SELECT maturity_date_sk FROM gold.fact_loan WHERE loan_id = 5316") == 20230115
    # the snapshot was extended to the new clock, not rebuilt from scratch
    assert one(dsn, "SELECT max(balance_date) FROM gold.fact_account_balance_daily") == clock
    assert all(r.matches for r in later.reconciliation)


def test_transaction_for_an_unknown_account_gets_an_inferred_member(gold: Gold) -> None:
    dsn = gold.dsn
    build_facts(gold.bank.loaded, dsn=dsn)
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "CREATE TEMP TABLE x AS SELECT * FROM silver.transaction WHERE trans_id = 100;"
            "UPDATE x SET trans_id = 9100, account_id = 999, _run_id = _run_id + 1000;"
            "INSERT INTO silver.transaction SELECT * FROM x;"
        )
    result = build_facts(gold.bank.loaded, dsn=dsn)
    assert result.step("020_inferred_accounts").rows == 1
    assert one(
        dsn,
        "SELECT a.is_inferred, a.district_sk, f.amount_czk FROM gold.fact_transaction f"
        " JOIN gold.dim_account a ON a.account_sk = f.account_sk WHERE f.trans_id = 9100",
    ) == (True, -1, Decimal("1000.00"))
    assert all(r.matches for r in result.reconciliation)


def test_soft_deleted_transaction_leaves_gold(gold: Gold) -> None:
    dsn = gold.dsn
    build_facts(gold.bank.loaded, dsn=dsn)
    with psycopg.connect(dsn) as conn:
        # the source drops the second loan payment, and the account balance with it
        conn.execute(
            "UPDATE silver.transaction SET is_deleted = true, _run_id = _run_id + 1000"
            " WHERE trans_id = 110"
        )
        conn.execute(
            "UPDATE silver.account SET current_balance_czk = 18300, _run_id = _run_id + 1000"
            " WHERE account_id = 3"
        )
    result = build_facts(gold.bank.loaded, dsn=dsn)
    assert result.return_code == ReturnCode.SUCCESS
    assert one(dsn, "SELECT count(*) FROM gold.fact_transaction WHERE trans_id = 110") == 0
    assert one(
        dsn, "SELECT payments_made, paid_to_date_czk FROM gold.fact_loan WHERE loan_id = 5314"
    ) == (1, Decimal("1700.00"))
    assert one(
        dsn,
        "SELECT s.closing_balance_czk FROM gold.fact_account_balance_daily s"
        " JOIN gold.dim_account a ON a.account_sk = s.account_sk"
        " WHERE a.account_id = 3 AND s.balance_date = %s",
        (gold.clock,),
    ) == Decimal("18300.00")


def test_missing_rate_stops_the_run_and_writes_nothing(gold: Gold) -> None:
    dsn = gold.dsn
    with psycopg.connect(dsn) as conn:
        conn.execute("DELETE FROM silver.fx_rate_daily WHERE rate_date = '2021-01-10'")
    result = build_facts(gold.bank.loaded, dsn=dsn)
    assert result.return_code == ReturnCode.QUALITY_THRESHOLD_BREACHED
    assert one(dsn, "SELECT count(*) FROM gold.fact_transaction") == 0
    assert one(dsn, "SELECT count(*) FROM gold.fact_account_balance_daily") == 0
    assert one(
        dsn, "SELECT status, return_code FROM ctl.run WHERE run_id = %s", (result.run_id,)
    ) == ("failed", 3)
    assert "2021-01-10" in one(
        dsn,
        "SELECT message FROM ctl.step_log WHERE run_id = %s AND step = 'gold:check'",
        (result.run_id,),
    )
    # the watermark did not move, so a fixed rate table lets the next run load everything
    load_fx(
        gold.bank.loaded,
        dsn=dsn,
        start=date(2021, 1, 1),
        end=date(2022, 12, 31),
        csv_path=gold.ecb,
    )
    assert build_facts(gold.bank.loaded, dsn=dsn).return_code == ReturnCode.SUCCESS
    assert one(dsn, "SELECT count(*) FROM gold.fact_transaction") == 11


def test_reconciliation_mismatch_returns_3(gold: Gold) -> None:
    dsn = gold.dsn
    with psycopg.connect(dsn) as conn:
        # silver says the account holds more than its transactions add up to
        conn.execute(
            "UPDATE silver.account SET current_balance_czk = current_balance_czk + 1"
            " WHERE account_id = 1"
        )
    result = build_facts(gold.bank.loaded, dsn=dsn)
    assert result.return_code == ReturnCode.QUALITY_THRESHOLD_BREACHED
    assert one(dsn, "SELECT count(*) FROM gold.fact_transaction") == 0
    assert (
        one(
            dsn,
            "SELECT matches_source FROM ctl.reconciliation"
            " WHERE run_id = %s AND entity = 'account_balance' AND layer = 'gold'",
            (result.run_id,),
        )
        is False
    )


def test_cli_gold_facts(gold: Gold) -> None:
    res = CliRunner().invoke(
        app, ["gold", "facts", "--pipeline", str(P1_PIPELINE), "--target-dsn", gold.dsn]
    )
    assert res.exit_code == 0, res.output
    assert "reconcile transaction" in res.output
    assert "matches" in res.output
    # dates in the snapshot run up to the clock exactly
    assert one(gold.dsn, "SELECT max(balance_date) FROM gold.fact_account_balance_daily") == (
        gold.clock
    )
    assert gold.clock - timedelta(days=200) < date(2021, 1, 1)
    # E4: nothing new is return code 2, and the CLI exits with it (it used to exit 0 and
    # print "silver runs N+1..N")
    again = CliRunner().invoke(
        app, ["gold", "facts", "--pipeline", str(P1_PIPELINE), "--target-dsn", gold.dsn]
    )
    assert again.exit_code == 2, again.output
    assert "return code 2" in again.output and "no silver runs after" in again.output
