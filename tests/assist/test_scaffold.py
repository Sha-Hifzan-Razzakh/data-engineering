"""ASSIST-01: the shared contracts, settings and the analysis store schema (migration 0005)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import psycopg
import pytest

from de_assist.settings import AssistSettings
from de_assist.types import (
    AsOf,
    DocChunk,
    Evidence,
    MartResult,
    QueryResult,
    label_evidence,
)
from de_core.state.migrate import downgrade, upgrade

NOW = datetime(2026, 12, 22, 9, 0, tzinfo=UTC)


def _query(name: str) -> QueryResult:
    return QueryResult(
        name=name,
        params={},
        columns=("n",),
        rows=((1,),),
        row_count=1,
        truncated=False,
        as_of=AsOf(analysed_at=NOW, data_as_of=NOW, run_ids=(7,)),
        sql_sha256="0" * 64,
    )


def _mart() -> MartResult:
    return MartResult(
        recipe="r",
        version="1",
        params={},
        recipe_run_id=1,
        reused=False,
        columns=("n",),
        rows=((2,),),
        row_count=1,
        truncated=False,
        as_of=AsOf(analysed_at=NOW),
        mart="analytics.r",
    )


def _doc() -> DocChunk:
    return DocChunk(
        chunk_id="c1",
        doc_key="docs/guide/README.md",
        doc_version="v",
        source_kind="guide",
        section="Guide",
        text="text",
        score=0.5,
        indexed_at=NOW,
    )


def test_labels_are_d_then_m_then_s() -> None:
    ev = label_evidence([_query("a"), _query("b")], [_mart()], [_doc()])
    assert [e.label for e in ev] == ["D1", "D2", "M1", "S1"]
    assert [e.kind for e in ev] == ["query", "query", "mart", "doc"]


def test_evidence_as_of_comes_from_its_payload() -> None:
    d, m, s = label_evidence([_query("a")], [_mart()], [_doc()])
    assert d.as_of() == AsOf(analysed_at=NOW, data_as_of=NOW, run_ids=(7,))
    assert m.as_of() == AsOf(analysed_at=NOW)
    assert s.as_of() == AsOf(analysed_at=NOW)
    assert Evidence("D9", "query").as_of() is None


def test_settings_defaults() -> None:
    s = AssistSettings.from_env({"E1BANK_DSN": "postgresql://x@h/db"})
    assert s.enabled is False
    assert s.write_dsn == "postgresql://x@h/db"
    assert s.profile == "default"
    assert s.config_path.name == "assist.yaml"
    assert s.qdrant_url is None


def test_settings_from_env() -> None:
    s = AssistSettings.from_env(
        {
            "ASSIST_ENABLED": "true",
            "ASSIST_DSN": "postgresql://w@h/db",
            "E1BANK_DSN": "postgresql://x@h/db",
            "ASSIST_PROFILE": "offline",
            "ASSIST_CONFIG": "/tmp/a.yaml",
            "QDRANT_URL": "http://q:6333",
            "OPENROUTER_API_KEY": "k",
        }
    )
    assert (s.enabled, s.write_dsn, s.profile) == (True, "postgresql://w@h/db", "offline")
    assert s.config_path == Path("/tmp/a.yaml")
    assert (s.qdrant_url, s.openrouter_api_key, s.openai_api_key) == ("http://q:6333", "k", None)


def test_unknown_profile_is_refused() -> None:
    with pytest.raises(ValueError, match="ASSIST_PROFILE"):
        AssistSettings.from_env({"ASSIST_PROFILE": "cloud"})


ASSIST_TABLES = {"conversation", "message", "analysis", "analysis_source", "recipe_run"}


def _tables(dsn: str, schema: str) -> set[str]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = %s", (schema,)
        ).fetchall()
    return {r[0] for r in rows}


@pytest.mark.db
def test_migration_0005_up_and_down(pg_dsn: str) -> None:
    upgrade(pg_dsn, "0005")
    assert _tables(pg_dsn, "assist") >= ASSIST_TABLES
    with psycopg.connect(pg_dsn) as conn:
        schemas = {
            r[0] for r in conn.execute("SELECT schema_name FROM information_schema.schemata")
        }
        assert "analytics" in schemas
        # an analysis with one source and a recipe run it cites
        aid = conn.execute(
            "INSERT INTO assist.analysis (question, status) VALUES ('q', 'answered')"
            " RETURNING analysis_id"
        ).fetchone()
        assert aid is not None
        rid = conn.execute(
            "INSERT INTO assist.recipe_run (recipe, version, params_hash, fingerprint,"
            " triggered_by) VALUES ('r', '1', %s, %s, 'agent') RETURNING recipe_run_id",
            ("a" * 64, "b" * 64),
        ).fetchone()
        assert rid is not None
        conn.execute(
            "INSERT INTO assist.analysis_source (analysis_id, label, kind, name, analysed_at,"
            " run_ids, recipe_run_id) VALUES (%s, 'M1', 'mart', 'r', now(), '{7,8}', %s)",
            (aid[0], rid[0]),
        )
        found = conn.execute(
            "SELECT analysis_id FROM assist.analysis_source WHERE run_ids @> '{7}'"
        ).fetchall()
        assert [r[0] for r in found] == [aid[0]]
        with pytest.raises(psycopg.errors.CheckViolation):
            conn.execute(
                "INSERT INTO assist.analysis_source (analysis_id, label, kind, name,"
                " analysed_at) VALUES (%s, 'X1', 'doc', 'd', now())",
                (aid[0],),
            )
    downgrade(pg_dsn, "0004")
    assert _tables(pg_dsn, "assist") == set()
