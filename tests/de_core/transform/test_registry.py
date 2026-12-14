"""Transform parsing and compilation (no database)."""

from __future__ import annotations

import pytest

from de_core.config.models import ColumnSpec
from de_core.errors import ConfigError
from de_core.transform import (
    CompileContext,
    code_map_domains,
    compile_column,
    parse_call,
    registered,
)
from de_core.transform.code_map import load_seed
from tests.de_core.p1 import P1_PIPELINE, load_p1


def render(col: ColumnSpec, ctx: CompileContext | None = None) -> str:
    return compile_column(col, ctx).as_string(None)


def test_parse_call_forms() -> None:
    assert parse_call("trim").name == "trim"
    call = parse_call("birth_number_to_date(shift_years=28)")
    assert call.kwargs == {"shift_years": "28"} and call.args == ()
    assert parse_call("code_map(k_symbol)").args == ("k_symbol",)
    assert parse_call("in_set(A|B)").options == ("A", "B")
    with pytest.raises(ConfigError):
        parse_call("bad name(")


def test_identity_column_is_cast() -> None:
    sql = render(ColumnSpec(source="trans_id", target="trans_id", type="bigint"))
    assert sql == 'CAST("s"."trans_id" AS bigint)'


def test_code_map_default_only_for_blank_sources() -> None:
    col = ColumnSpec(
        source="k_symbol",
        target="category_en",
        type="text",
        transform="code_map(k_symbol)",
        default="unspecified",
    )
    sql = render(col)
    assert "NULLIF(btrim(\"s\".\"k_symbol\"::text), '') IS NULL THEN 'unspecified'" in sql
    assert "m.domain = 'k_symbol'" in sql
    assert "COALESCE" not in sql  # an unknown code stays NULL for the not-null rule


def test_plain_default_is_coalesced() -> None:
    col = ColumnSpec(source="x", target="y", type="text", transform="trim", default="n/a")
    assert render(col).startswith("COALESCE(CAST(btrim(")


def test_is_question_mark_reads_the_fix_flag_when_present() -> None:
    col = ColumnSpec(
        source="crimes_95", target="crimes_95_missing", type="boolean", transform="is_question_mark"
    )
    without = render(col)
    assert "crimes_95_missing" not in without
    with_flag = render(col, CompileContext(stage_columns=frozenset({"crimes_95_missing"})))
    assert 'COALESCE("s"."crimes_95_missing", false)' in with_flag


def test_unknown_transform_and_wrong_arity_fail() -> None:
    with pytest.raises(ConfigError, match="unknown transform 'nope'"):
        render(ColumnSpec(source="a", target="b", transform="nope"))
    with pytest.raises(ConfigError, match="needs 2 source"):
        render(ColumnSpec(source="a", target="b", transform="add_months"))
    with pytest.raises(ConfigError, match="several source columns"):
        render(ColumnSpec(source=["a", "b"], target="c"))
    with pytest.raises(ConfigError, match="shift_years"):
        render(ColumnSpec(source="a", target="b", transform="birth_number_to_date(shift_years=x)"))


def test_every_p1_column_compiles_and_seed_covers_its_domains() -> None:
    loaded = load_p1()
    seed = load_seed(P1_PIPELINE.parent / "code_map.yaml")
    used: set[str] = set()
    for ent in loaded.config.entities:
        for col in ent.columns:
            compile_column(col)
        used |= code_map_domains(list(ent.columns))
    assert used <= set(seed)
    assert {
        "trans_direction",
        "operation",
        "k_symbol",
        "frequency",
        "disp_type",
        "loan_status",
        "order_symbol",
    } <= used


def test_registry_names_match_the_api_pipeline_ones() -> None:
    assert {"blank_to_null", "trim", "upper", "lower"} <= set(registered())
