"""Snapshot tests: the SQL generated for every P1 entity is reviewed text under snapshots/.

Regenerate after an intended change with ``UPDATE_SNAPSHOTS=1 pytest tests/de_core/sqlgen``.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from de_core.metadata import projection
from de_core.sqlgen import (
    build_merge,
    build_projection_select,
    build_row_hash,
    build_silver_ddl,
    build_soft_delete,
    build_staging_ddl,
    render,
)
from tests.de_core.p1 import P1_ENTITIES, load_p1

SNAPSHOTS = Path(__file__).parent / "snapshots"


def _render_entity(name: str) -> str:
    entity = load_p1().config.entity(name)
    keys = f"stage.{name}_keys"
    sections = {
        "silver ddl": build_silver_ddl(entity),
        "staging ddl": build_staging_ddl(entity),
        "row hash": build_row_hash(entity.hash_columns, "s"),
        "merge": build_merge(entity),
        f"soft delete (keys in {keys})": build_soft_delete(entity, keys),
        "projection": build_projection_select(entity, "src", projection(entity.entity)),
    }
    return "".join(f"-- {title}\n{render(stmt)};\n\n" for title, stmt in sections.items())


@pytest.mark.parametrize("name", P1_ENTITIES)
def test_generated_sql_matches_snapshot(name: str) -> None:
    actual = _render_entity(name)
    path = SNAPSHOTS / f"{name}.sql"
    if os.environ.get("UPDATE_SNAPSHOTS") == "1":
        path.write_text(actual)
    assert path.exists(), f"missing snapshot {path.name}; run with UPDATE_SNAPSHOTS=1"
    assert actual == path.read_text(), f"generated SQL for {name} changed; review and regenerate"


def test_merge_matches_spec_shape_for_transaction() -> None:
    sql_text = render(build_merge(load_p1().config.entity("transaction")))
    assert sql_text.startswith(
        'MERGE INTO "silver"."transaction" AS t\nUSING "stage"."transaction" AS s'
    )
    assert 'ON t."trans_id" = s."trans_id"' in sql_text
    assert 'WHEN MATCHED AND s."_src_updated_at" > t."_src_updated_at"' in sql_text
    assert "s._row_hash <> t._row_hash" in sql_text
    assert '"trans_id" = s."trans_id"' not in sql_text.split("UPDATE SET")[1].split("WHEN NOT")[0]
