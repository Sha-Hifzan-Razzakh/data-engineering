"""The @recipe decorator, the registry and the output checks."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from typing import Any

import pytest

from de_assist.analytics.recipe import (
    INPUT_LIMIT,
    RecipeError,
    RecipeOutputError,
    RecipeParams,
    RecipeParamsError,
    UnknownRecipe,
    get,
    params_hash,
    recipe,
    registry,
    specs,
    unregister,
)
from de_assist.types import QueryResult
from tests.assist.analytics.fakes import NOW, QUERY_COLUMNS, result

EXPECTED = {
    "run_reliability_daily": "run_list",
    "step_duration_profile": "step_durations",
    "quarantine_trend": "quarantine_by_rule",
    "freshness_sla": "freshness",
    "reconciliation_health": "reconciliation",
    "account_balance_trend": "account_month",
    "complaint_trend": "complaint_month",
    "bank_quarter_movers": "bank_quarter",
}


@pytest.fixture
def scratch() -> Iterator[list[str]]:
    """Names registered by a test, removed afterwards."""
    names: list[str] = []
    yield names
    for n in names:
        unregister(n)


def test_registry_has_the_eight_recipes() -> None:
    assert list(registry()) == sorted(EXPECTED)
    for s in specs():
        assert s.inputs == (EXPECTED[s.name],)
        assert s.mart == f"analytics.{s.name}"
        assert s.version == "1"
        assert set(s.key) <= set(s.columns)
        assert s.schedule == ("weekly" if s.name == "bank_quarter_movers" else "daily")
        assert s.params_schema["type"] == "object"
        assert s.description


def test_inputs_ask_for_complete_results_with_known_params() -> None:
    common = {"pipeline_id", "entity", "since", "until", "days", "as_of", "status", "limit"}
    at = datetime(2026, 12, 1, tzinfo=UTC)
    for name, r in registry().items():
        p = r.parse_params({"as_of": at})
        for qname, qparams in r.input_params(p, NOW).values():
            assert qname in QUERY_COLUMNS
            assert qparams["limit"] == INPUT_LIMIT
            assert qparams["as_of"] == at.isoformat(), name
            assert set(qparams) <= common, (name, qparams)


def test_get_unknown_recipe() -> None:
    with pytest.raises(UnknownRecipe):
        get("nope")


def test_params_are_validated_and_hashed() -> None:
    r = get("run_reliability_daily")
    p = r.parse_params({"days": 7})
    assert p.model_dump()["days"] == 7
    assert r.input_params(p, NOW) == {"runs": ("run_list", {"days": 7, "limit": INPUT_LIMIT})}
    with pytest.raises(RecipeParamsError, match="days"):
        r.parse_params({"days": 0})
    with pytest.raises(RecipeParamsError, match="extra"):
        r.parse_params({"bogus": 1})
    assert params_hash(r.parse_params({})) == params_hash(r.parse_params({"days": 30}))
    assert params_hash(r.parse_params({})) != params_hash(p)
    naive = r.parse_params({"as_of": "2026-12-01T00:00:00"})
    assert naive.as_of == datetime(2026, 12, 1, tzinfo=UTC)


class _P(RecipeParams):
    n: int = 1


def _declare(scratch: list[str], name: str = "t_recipe", **overrides: Any) -> None:
    kw: dict[str, Any] = {
        "name": name,
        "version": "1",
        "mart": f"analytics.{name}",
        "inputs": {"runs": ("run_list", lambda p, at: p.query_params())},
        "key": ("k",),
        "columns": ("k", "v"),
        "description": "test",
        "params": _P,
    }
    kw.update(overrides)
    scratch.append(kw["name"])

    def fn(inputs: Mapping[str, QueryResult], params: _P) -> list[dict[str, Any]]:
        return [{"k": 1, "v": params.n}]

    recipe(**kw)(fn)


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"name": "Bad-Name"}, "lower_snake_case"),
        ({"version": ""}, "version"),
        ({"mart": "gold.t_recipe"}, "analytics"),
        ({"inputs": {}}, "at least one input"),
        ({"inputs": {"runs": "run_list"}}, "query_name, params_fn"),
        ({"key": ("x",)}, "subset"),
        ({"columns": ("k", "k")}, "unique"),
        ({"columns": ("k", "Value")}, "bad column"),
        ({"schedule": "hourly"}, "schedule"),
        ({"description": " "}, "description"),
    ],
)
def test_declaration_errors(scratch: list[str], overrides: dict[str, Any], message: str) -> None:
    with pytest.raises(RecipeError, match=message):
        _declare(scratch, **overrides)


def test_params_fields_need_defaults(scratch: list[str]) -> None:
    class Required(RecipeParams):
        n: int

    with pytest.raises(RecipeError, match="defaults"):
        _declare(scratch, params=Required)


def test_params_model_comes_from_the_annotation(scratch: list[str]) -> None:
    scratch.append("t_annotated")

    @recipe(
        name="t_annotated",
        version="1",
        mart="analytics.t_annotated",
        inputs={"runs": ("run_list", lambda p, at: p.query_params())},
        key=("k",),
        columns=("k",),
        description="test",
    )
    def t_annotated(inputs: Mapping[str, QueryResult], params: _P) -> list[dict[str, Any]]:
        return []

    assert get("t_annotated").params_model is _P


def test_duplicate_name_from_another_function_is_refused(scratch: list[str]) -> None:
    with pytest.raises(RecipeError, match="already registered"):
        _declare(scratch, name="run_reliability_daily")
    assert get("run_reliability_daily").fn.__module__.endswith("run_reliability_daily")
    scratch.clear()  # nothing of ours was registered


def test_output_rows_are_checked_against_columns_and_key(scratch: list[str]) -> None:
    _declare(scratch)
    r = get("t_recipe")
    inputs = {"runs": result("run_list")}
    assert r.compute(inputs, r.parse_params({"n": 5})) == [{"k": 1, "v": 5}]

    def check(rows: list[dict[str, Any]], message: str) -> None:
        object.__setattr__(r, "fn", lambda i, p: rows)
        with pytest.raises(RecipeOutputError, match=message):
            r.compute(inputs, r.parse_params({}))

    check([{"k": 1}], r"missing \['v'\]")
    check([{"k": 1, "v": 2, "w": 3}], r"unexpected \['w'\]")
    check([{"k": 1, "v": 2}, {"k": 1, "v": 3}], "duplicate key")
    check([{"k": None, "v": 2}], "null key")
    with pytest.raises(RecipeError, match="missing inputs"):
        r.compute({}, r.parse_params({}))
