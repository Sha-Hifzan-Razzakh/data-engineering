"""GLEIF end to end on Postgres, offline: LEI records, relationships and the hierarchy."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest

from de_core.errors import ReturnCode
from de_core.state.migrate import upgrade
from e1.p5 import gleif
from e1.p5.common import load_pipeline
from tests.e1.p5.gleif_fixtures import LEI, golden_zip

pytestmark = pytest.mark.db

PUBLISHED = datetime(2025, 11, 3, 8, 0, tzinfo=UTC)


@pytest.fixture
def conn(pg_dsn: str) -> Iterator[psycopg.Connection]:
    upgrade(pg_dsn)
    with psycopg.connect(pg_dsn, autocommit=True) as c:
        gleif.ensure_objects(c, load_pipeline("gleif"))
        yield c


def _publish(
    path: Path, file_type: gleif.FileType, publish_id: str = "20251103-0800"
) -> gleif.Publish:
    return gleif.Publish(file_type, str(path), publish_id, PUBLISHED, None)


def _load(
    conn: psycopg.Connection, tmp_path: Path, entity: str, csv_name: str, publish_id: str
) -> gleif.GleifRun:
    file_type = gleif.FILE_TYPES[entity]
    path = golden_zip(tmp_path, csv_name, f"{publish_id}-{csv_name}.zip")
    return gleif.load_entity(
        conn, load_pipeline("gleif"), entity, publish=_publish(path, file_type, publish_id)
    )


def _rows(conn: psycopg.Connection, query: str) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
        return cur.execute(query).fetchall()


def _load_all(conn: psycopg.Connection, tmp_path: Path) -> None:
    entities = _load(conn, tmp_path, "lei_entity", "lei_records.csv", "20251103-0800")
    assert entities.return_code == ReturnCode.SUCCESS
    rels = _load(conn, tmp_path, "lei_relationship", "rr_records.csv", "20251103-0800")
    assert rels.return_code == ReturnCode.SUCCESS


def test_lei_records_keep_only_us_and_ae(conn: psycopg.Connection, tmp_path: Path) -> None:
    run = _load(conn, tmp_path, "lei_entity", "lei_records.csv", "20251103-0800")
    assert run.return_code == ReturnCode.SUCCESS
    assert run.rows_read == 8 and run.landed == 6 and run.merged == 6
    entities = {r["lei"]: r for r in _rows(conn, "SELECT * FROM silver.lei_entity")}
    assert set(entities) == {LEI[k] for k in ("A", "B", "C", "D", "X", "Y")}
    a = entities[LEI["A"]]
    assert a["legal_name"] == "Gulf Harbour Bancorp, Inc." and a["legal_country"] == "US"
    assert a["other_names"] == ["GHB Holdings"] and a["lei_check_ok"] is True
    assert entities[LEI["C"]]["legal_country"] == "AE"
    assert entities[LEI["Y"]]["entity_status"] is None
    load = _rows(conn, "SELECT * FROM ctl.gleif_load")
    assert load[0]["rows_read"] == 8 and load[0]["rows_kept"] == 6
    assert load[0]["publish_id"] == "20251103-0800"


def test_bad_check_digits_are_quarantined(conn: psycopg.Connection, tmp_path: Path) -> None:
    run = _load(conn, tmp_path, "lei_entity", "lei_records_bad_check.csv", "20251103-0800")
    assert run.return_code == ReturnCode.QUALITY_THRESHOLD_BREACHED  # 1 of 2 rows > 1%
    leis = {r["lei"] for r in _rows(conn, "SELECT lei FROM silver.lei_entity")}
    assert leis == {LEI["A"]}
    quarantined = _rows(conn, "SELECT * FROM quarantine.lei_entity")
    assert len(quarantined) == 1 and "G01" in str(quarantined[0])


def test_rerun_changes_nothing(conn: psycopg.Connection, tmp_path: Path) -> None:
    _load_all(conn, tmp_path)
    before = _rows(conn, "SELECT lei, _row_hash, _run_id FROM silver.lei_entity ORDER BY lei")
    again = _load(conn, tmp_path, "lei_entity", "lei_records.csv", "20251104-0800")
    # Rows within the one-day overlap are re-read into bronze, but the MERGE changes nothing.
    assert again.return_code == ReturnCode.SUCCESS and again.merged == 0
    rels = _load(conn, tmp_path, "lei_relationship", "rr_records.csv", "20251104-0800")
    assert rels.merged == 0
    after = _rows(conn, "SELECT lei, _row_hash, _run_id FROM silver.lei_entity ORDER BY lei")
    assert before == after


def test_relationships_keep_consolidation_links_of_kept_leis(
    conn: psycopg.Connection, tmp_path: Path
) -> None:
    _load_all(conn, tmp_path)
    rels = {
        (r["child_lei"], r["parent_lei"], r["relationship_type"])
        for r in _rows(conn, "SELECT * FROM silver.lei_relationship")
    }
    assert (LEI["C"], LEI["B"], "direct_parent") in rels
    assert (LEI["C"], LEI["A"], "ultimate_parent") in rels
    assert all(r[0] != LEI["E"] for r in rels)  # E -> F: neither LEI kept
    assert all(r[0] != LEI["D"] for r in rels)  # branch, not consolidation
    assert len(rels) == 6


def test_three_level_chain_resolves_to_ultimate_parent(
    conn: psycopg.Connection, tmp_path: Path
) -> None:
    _load_all(conn, tmp_path)
    assert gleif.build_hierarchy(conn, run_id=1) == 6
    h = {r["lei"]: r for r in _rows(conn, "SELECT * FROM silver.lei_hierarchy")}
    c = h[LEI["C"]]
    assert c["direct_parent_lei"] == LEI["B"] and c["ultimate_parent_lei"] == LEI["A"]
    assert c["depth"] == 2 and c["chain"] == [LEI["C"], LEI["B"], LEI["A"]]
    assert c["reported_ultimate_lei"] == LEI["A"] and not c["has_cycle"]
    assert h[LEI["B"]]["ultimate_parent_lei"] == LEI["A"] and h[LEI["B"]]["depth"] == 1
    top = h[LEI["A"]]
    assert top["depth"] == 0 and top["direct_parent_lei"] is None
    assert top["ultimate_parent_lei"] is None


def test_cycle_is_detected_and_stops(conn: psycopg.Connection, tmp_path: Path) -> None:
    _load_all(conn, tmp_path)
    gleif.build_hierarchy(conn, run_id=1)
    h = {r["lei"]: r for r in _rows(conn, "SELECT * FROM silver.lei_hierarchy")}
    for key in ("X", "Y"):
        row = h[LEI[key]]
        assert row["has_cycle"] is True
        assert row["ultimate_parent_lei"] is None
        assert row["depth"] == 2  # X -> Y -> X, stopped at the repeat


def test_max_depth_is_flagged(conn: psycopg.Connection, tmp_path: Path) -> None:
    _load_all(conn, tmp_path)
    gleif.build_hierarchy(conn, run_id=1, max_depth=1)
    c = _rows(conn, f"SELECT * FROM silver.lei_hierarchy WHERE lei = '{LEI['C']}'")[0]
    assert c["hit_max_depth"] is True and c["ultimate_parent_lei"] is None


def test_hierarchy_rebuild_is_idempotent(conn: psycopg.Connection, tmp_path: Path) -> None:
    _load_all(conn, tmp_path)
    gleif.build_hierarchy(conn, run_id=1)
    first = _rows(
        conn, "SELECT lei, ultimate_parent_lei, depth FROM silver.lei_hierarchy ORDER BY 1"
    )
    gleif.build_hierarchy(conn, run_id=2)
    second = _rows(
        conn, "SELECT lei, ultimate_parent_lei, depth FROM silver.lei_hierarchy ORDER BY 1"
    )
    assert first == second


def test_dld_views_skip_until_p2_tables_exist(conn: psycopg.Connection) -> None:
    assert gleif.ensure_dld_views(conn) is False


def test_dld_views_over_p2_tables(conn: psycopg.Connection) -> None:
    from de_core.pipeline.sqlfiles import run_sql_file
    from e1.p2 import dld
    from e1.p2.common import load_pipeline as load_p2

    loaded = load_p2("dld")
    dld.prepare(conn, loaded)
    with conn.transaction():
        run_sql_file(conn, "sql/e1/p2/gold/ddl/032_dld_developer.sql")
    assert gleif.ensure_dld_views(conn) is True
    cols = {
        r["column_name"]
        for r in _rows(
            conn,
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'silver' AND table_name = 'v_p5_dld_broker'",
        )
    }
    assert {"broker_key", "name_en_upper", "office_name_upper", "licence_status"} <= cols
    assert not cols & {"phone", "email"}  # personal contact fields stay out
    assert _rows(conn, "SELECT count(*) AS n FROM silver.v_p5_dld_developer")[0]["n"] == 0
