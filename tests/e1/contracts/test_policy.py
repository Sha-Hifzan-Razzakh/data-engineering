"""Policy-as-code checks."""

from __future__ import annotations

import copy
import dataclasses

from e1.catalog.columns import TABLES, table
from e1.catalog.model import Table
from e1.contracts.policy import check, load_contracts, main, mask_statement
from e1.governance.policy import governance_sql

SQL = governance_sql()


def _replace(tables: tuple[Table, ...], new: Table) -> list[Table]:
    return [new if t.fqn == new.fqn else t for t in tables]


def test_repo_passes_policy() -> None:
    assert check() == []
    assert main([]) == 0


def test_removing_a_mask_fails_policy() -> None:
    client = table("gold.dim_client")
    cols = tuple(
        dataclasses.replace(c, mask=None) if c.name == "birth_date" else c for c in client.columns
    )
    tables = _replace(TABLES, dataclasses.replace(client, columns=cols))
    rules = {(v.rule, v.column) for v in check(tables, sql=SQL)}
    assert ("P01", "birth_date") in rules


def test_mask_missing_from_governance_sql_fails_policy() -> None:
    client = table("gold.dim_client")
    stmt = mask_statement(client, "birth_date", "mask_birth_date")
    assert stmt in SQL
    violations = check(TABLES, sql=SQL.replace(stmt, ""))
    assert any(v.rule == "P01" and v.column == "birth_date" for v in violations)


def test_region_keyed_table_without_row_filter_fails() -> None:
    fact = dataclasses.replace(
        table("gold.fact_transaction"), row_filter=None, row_filter_column=None
    )
    violations = check(_replace(TABLES, fact), sql=SQL)
    assert any(v.rule == "P03" and v.table == "gold.fact_transaction" for v in violations)


def test_contract_classification_drift_fails() -> None:
    contracts = copy.deepcopy(load_contracts(TABLES))
    props = contracts["dim_client"]["schema"][0]["properties"]
    next(p for p in props if p["name"] == "birth_date")["classification"] = "internal"
    violations = check(TABLES, sql=SQL, contracts=contracts)
    assert any(v.rule == "P04" and v.column == "birth_date" for v in violations)


def test_missing_contract_fails() -> None:
    contracts = dict(load_contracts(TABLES))
    contracts.pop("fact_loan")
    violations = check(TABLES, sql=SQL, contracts=contracts)
    assert any(v.rule == "P02" and v.table == "gold.fact_loan" for v in violations)


def test_mask_tag_missing_from_contract_fails() -> None:
    contracts = copy.deepcopy(load_contracts(TABLES))
    props = contracts["dim_account"]["schema"][0]["properties"]
    next(p for p in props if p["name"] == "account_id")["tags"] = []
    violations = check(TABLES, sql=SQL, contracts=contracts)
    assert any(v.rule == "P05" and v.column == "account_id" for v in violations)
