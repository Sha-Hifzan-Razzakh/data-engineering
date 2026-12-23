"""The accuracy check (SPEC 16.8): comparing result sets, and the golden set over the demo
database with its canned SQL (validator + executor + comparison, offline)."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from de_assist.config import SqlConfig
from de_assist.data.executor import CatalogQueryRunner
from de_assist.sql.executor import FreeSqlRunner
from de_assist.sql.generate import ScriptedSqlLLM, SqlWriter
from de_assist.sql.golden import compare_rows, load_golden, normalise, run_eval
from de_core.inspect.demo import DemoSummary

GOLDEN = Path(__file__).with_name("golden.yaml")


def test_the_golden_file_loads() -> None:
    g = load_golden(GOLDEN)
    assert 20 <= len(g.items) <= 30
    assert len({i.id for i in g.items}) == len(g.items)
    for item in g.items:
        assert item.question.strip() and item.sql.upper().startswith(("SELECT", "WITH"))
        assert item.columns and all(len(r) == len(item.columns) for r in item.rows)
    # only ctl and gold: the demo fills them the same way on every build
    tables = " ".join(i.sql for i in g.items)
    assert "analytics." not in tables and "assist." not in tables


def test_load_refuses_bad_files(tmp_path: Path) -> None:
    bad = tmp_path / "g.yaml"
    bad.write_text("items: [{id: a, question: q}]\n")
    with pytest.raises(ValueError, match="lacks"):
        load_golden(bad)
    bad.write_text("nope: 1\n")
    with pytest.raises(ValueError, match="items"):
        load_golden(bad)


# --- comparing ---------------------------------------------------------------------------------


def test_rows_compare_as_a_multiset() -> None:
    exp = [("a", 1), ("b", 2)]
    assert compare_rows(exp, [("b", 2), ("a", 1)]).ok
    assert not compare_rows(exp, [("b", 2), ("a", 1)], ordered=True).ok
    assert not compare_rows(exp, [("a", 1), ("a", 1)]).ok
    assert compare_rows(exp, [("a", 1)]).reason == "1 rows, expected 2"
    assert compare_rows([], []).ok


def test_columns_match_by_value_in_any_order_and_extra_columns_are_fine() -> None:
    exp = [("e1_p1", 11)]
    assert compare_rows(exp, [(11, "e1_p1")]).ok
    m = compare_rows(exp, [(11, "x", "e1_p1", 99)])
    assert m.ok and m.columns == (2, 0)
    assert not compare_rows(exp, [(11, "x", "e1_p1")], exact_columns=True).ok
    assert compare_rows(exp, [(11,)]).reason == "1 columns, expected 2"


def test_numbers_compare_rounded() -> None:
    assert compare_rows([(81.82,)], [(81.8181818,)]).ok
    assert compare_rows([(3,)], [(3.0,)]).ok
    assert compare_rows([(3088,)], [("3088",)]).ok  # an exact numeric kept as text
    assert not compare_rows([(81.82,)], [(81.8,)]).ok
    assert compare_rows([(0.001,)], [(-0.004,)]).ok  # both round to 0
    assert normalise("  Prague ") == "Prague" and normalise(None) is None
    assert normalise(True) is True and normalise([1.234, "x"]) == (1.23, "x")


# --- the golden set on the demo database --------------------------------------------------------


@pytest.mark.db
def test_the_canned_sql_answers_every_golden_question(demo_db: DemoSummary) -> None:
    """Every canned query passes the validator, runs through the executor and gives the
    expected rows: the offline half of `de-assist sql eval`."""
    golden = load_golden(GOLDEN)
    cfg = SqlConfig(enabled=True)
    runner = FreeSqlRunner(CatalogQueryRunner(demo_db.dsn), cfg)
    writer = SqlWriter(ScriptedSqlLLM(), config=cfg)
    report = asyncio.run(run_eval(golden, writer=writer, runner=runner, canned=True))
    failures = [(r.id, r.reason, r.rows) for r in report.results if not r.ok]
    assert not failures
    assert report.accuracy == 100.0 and report.mean_attempts == 1.0
    assert report.canned and report.model == "golden-canned"
    d = report.as_dict()
    assert d["total"] == len(golden.items) and d["failures"] == []


@pytest.mark.db
def test_a_wrong_answer_and_a_missing_one_count_as_failures(demo_db: DemoSummary) -> None:
    golden = load_golden(GOLDEN)
    first, second = golden.items[0], golden.items[1]
    cfg = SqlConfig(enabled=True)
    runner = FreeSqlRunner(CatalogQueryRunner(demo_db.dsn), cfg)
    script = {first.question: "SELECT status, count(*) AS n FROM ctl.run GROUP BY status"}
    writer = SqlWriter(ScriptedSqlLLM(script=script), config=cfg)
    report = asyncio.run(run_eval(golden, writer=writer, runner=runner, only=(first.id, second.id)))
    assert [r.id for r in report.results] == [first.id, second.id]
    wrong, missing = report.results
    assert not wrong.ok and wrong.reason and wrong.rows
    assert not missing.ok and missing.failure == "no_sql"
    assert report.accuracy == 0.0
