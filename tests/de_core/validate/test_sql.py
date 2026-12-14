"""Generated validation SQL is composed with psycopg.sql: identifiers quoted, values bound."""

from __future__ import annotations

from psycopg import sql

from de_core.validate import QualityRule
from de_core.validate import sql as q


def _render(stmt: sql.Composable) -> str:
    return stmt.as_string(None)


def test_failing_ids_are_composed_not_concatenated() -> None:
    rule = QualityRule(
        id="T03",
        entity="transaction",
        kind="allowed",
        column="type",
        values=["PRIJEM", "VYDAJ", "VYBER"],
    )
    stmt = q.failing_ids(rule, "stage.transaction__src")
    assert isinstance(stmt, sql.Composed)
    text = _render(stmt)
    assert '"stage"."transaction__src" s' in text
    assert "NOT COALESCE(\"s\".\"type\" IN ('PRIJEM', 'VYDAJ', 'VYBER'), false)" in text


def test_values_are_escaped_literals() -> None:
    rule = QualityRule(
        id="X1", entity="t", kind="allowed", column="code", values=["a'); DROP TABLE x; --"]
    )
    text = _render(q.pass_predicate(rule))
    assert "'a''); DROP TABLE x; --'" in text


def test_range_null_regex_and_allow_null() -> None:
    rng = QualityRule(id="X1", entity="t", kind="range", column="amount", min=0, max=10)
    assert _render(q.pass_predicate(rng)) == '"s"."amount" >= 0 AND "s"."amount" <= 10'
    blank = QualityRule(id="X2", entity="t", kind="null", column="k", blank_is_null=True)
    assert _render(q.pass_predicate(blank)) == 'NULLIF(btrim("s"."k"::text), \'\') IS NOT NULL'
    rx = QualityRule(
        id="X3", entity="t", kind="regex", column="b", pattern="^[0-9]+$", allow_null=True
    )
    assert _render(q.pass_predicate(rx)) == '("s"."b" IS NULL OR "s"."b"::text ~ \'^[0-9]+$\')'


def test_reference_can_also_look_in_a_same_run_stage() -> None:
    rule = QualityRule(
        id="T04",
        entity="transaction",
        kind="reference",
        column="account_id",
        references="silver.account.account_id",
        also_stage_of="account",
    )
    text = _render(q.pass_predicate(rule, stage_of={"account": "stage.account__src"}))
    assert 'FROM "silver"."account" r WHERE r."account_id" = "s"."account_id"' in text
    assert 'FROM "stage"."account__src" r' in text


def test_derived_window_columns_feed_the_predicate() -> None:
    rule = QualityRule(
        id="T06",
        entity="t",
        kind="cross_column",
        derive={"prev": "lag(balance) OVER (ORDER BY id)"},
        check="prev IS NULL",
    )
    text = _render(q.failing_ids(rule, "stage.t"))
    assert (
        'FROM (SELECT s.*, (lag(balance) OVER (ORDER BY id)) AS "prev" FROM "stage"."t" s) s'
        in text
    )


def test_duplicates_keep_the_first_by_order() -> None:
    rule = QualityRule(
        id="T01",
        entity="t",
        kind="unique",
        columns=["trans_id"],
        keep_order=["_src_updated_at desc"],
        action="fix",
    )
    text = _render(q.duplicate_ids(rule, "stage.t"))
    assert 'PARTITION BY "trans_id" ORDER BY "_src_updated_at" DESC NULLS LAST, "_dq_row"' in text
