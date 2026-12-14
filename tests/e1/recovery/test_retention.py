from datetime import UTC, date, datetime

import pytest

from e1.catalog.columns import TABLES
from e1.catalog.model import Table
from e1.recovery import retention
from tests.e1.recovery.fakes import FakeRunner

TODAY = date(2026, 12, 11)
NOW = datetime(2026, 12, 13, 23, 0, tzinfo=UTC)


def test_every_catalog_table_has_a_retention_decision() -> None:
    steps = retention.plan_retention("e1_bank_dev", TODAY)
    assert {s.table.fqn for s in steps} == {t.fqn for t in TABLES}
    for s in steps:
        if s.retention_class == "R3":
            assert s.delete_sql is None
        elif s.table.fqn in retention.EXEMPT:
            assert s.delete_sql is None and s.reason == retention.EXEMPT[s.table.fqn]
        else:
            assert s.delete_sql and s.vacuum_sql and s.count_sql


def test_business_date_columns_exist_in_the_catalog() -> None:
    by_name = {t.fqn: t for t in TABLES}
    for fqn, bd in retention.BUSINESS_DATE.items():
        by_name[fqn].column(bd.column)  # raises KeyError if missing
        assert by_name[fqn].retention == "R2"


@pytest.mark.parametrize(
    ("fqn", "expected"),
    [
        (
            "silver.transaction",
            "DELETE FROM e1_bank_dev.silver.transaction WHERE `trans_date` < DATE'2023-12-11'",
        ),
        (
            "gold.fact_transaction",
            "DELETE FROM e1_bank_dev.gold.fact_transaction WHERE `date_sk` < 20231211",
        ),
        (
            "gold.agg_account_month",
            "DELETE FROM e1_bank_dev.gold.agg_account_month WHERE `month_start` < DATE'2023-12-01'",
        ),
        (
            "gold.fact_loan",
            "DELETE FROM e1_bank_dev.gold.fact_loan WHERE `maturity_date_sk` < 20231211 "
            "AND (finished_date_sk IS NOT NULL)",
        ),
    ],
)
def test_generated_delete_per_table(fqn: str, expected: str) -> None:
    steps = {s.table.fqn: s for s in retention.plan_retention("e1_bank_dev", TODAY)}
    assert steps[fqn].delete_sql == expected
    assert steps[fqn].vacuum_sql == f"VACUUM e1_bank_dev.{fqn} RETAIN 168 HOURS"


def test_leap_day_cutoff() -> None:
    assert retention.cutoff_for("R2", date(2028, 2, 29)) == date(2025, 2, 28)
    assert retention.cutoff_for("R1", TODAY) == date(2026, 11, 11)
    assert retention.cutoff_for("R3", TODAY) is None


def test_dry_run_deletes_nothing() -> None:
    runner = FakeRunner(lambda _sql: [(17,)])
    results = retention.run_retention(runner, "e1_bank_dev", TODAY, dry_run=True, clock=lambda: NOW)
    assert runner.mutations == []
    purgeable = [r for r in results if r.cutoff_date is not None]
    assert purgeable and all(
        r.rows_deleted == 17 and not r.vacuumed and r.dry_run for r in purgeable
    )
    logged = [
        s for s in runner.executed if s.startswith("INSERT INTO e1_bank_dev.gov.retention_run")
    ]
    assert len(logged) == len(TABLES)


def test_execute_deletes_then_vacuums_only_where_rows_expired() -> None:
    def respond(sql: str) -> list[tuple[int]]:
        return [(5,)] if "silver.transaction" in sql else [(0,)]

    runner = FakeRunner(respond)
    results = retention.run_retention(
        runner, "e1_bank_dev", TODAY, dry_run=False, clock=lambda: NOW, log=False
    )
    assert runner.mutations == [
        "DELETE FROM e1_bank_dev.silver.transaction WHERE `trans_date` < DATE'2023-12-11'",
        "VACUUM e1_bank_dev.silver.transaction RETAIN 168 HOURS",
    ]
    done = {r.table_full_name: r for r in results}
    assert done["silver.transaction"].vacuumed and done["silver.transaction"].rows_deleted == 5


def test_r2_table_without_business_date_or_exemption_fails_loudly() -> None:
    orphan = Table("silver", "mystery", "x", "o", "d", "R2", ("id",), ())
    with pytest.raises(ValueError, match=r"silver\.mystery"):
        retention.plan_retention("e1_bank_dev", TODAY, [orphan])
