"""Layer rows: a run's bronze and quarantine rows, an entity's bronze, silver and quarantine
rows (latest first). Always paged with ``LIMIT``; PII masked unless ``show_pii``.

``total`` for a run is an exact count on the run's rows (bronze is indexed on ``_run_id``);
for a whole table it follows :func:`de_core.inspect.counts.row_count` and ``estimated`` says
whether it is the planner estimate.
"""

from __future__ import annotations

from typing import Any, Literal

import psycopg
from psycopg import sql

from de_core.inspect.counts import row_count
from de_core.inspect.db import (
    fetch_all,
    jsonable,
    page_bounds,
    qualified,
    scalar,
    table_columns,
    table_exists,
)
from de_core.inspect.errors import BadRequest, NotFound
from de_core.inspect.pii import Layer, mask_rows, pii_columns
from de_core.inspect.pipelines import require_entity
from de_core.inspect.quarantine import layout

RUN_LAYERS = ("bronze", "quarantine")
ENTITY_LAYERS = ("bronze", "silver", "quarantine")


def _table_for(e: dict[str, Any], layer: str) -> str | None:
    if layer == "bronze":
        return str(e["bronze"])
    if layer == "silver":
        return None if e["silver"] is None else str(e["silver"])
    return None if e["quarantine_table"] is None else str(e["quarantine_table"])


def _order(layer: str, columns: set[str], pk: list[str], *, latest_first: bool) -> sql.Composable:
    keys: list[sql.Composable] = []
    if layer == "quarantine":
        at = "quarantined_at" if "quarantined_at" in columns else "_ingested_at"
        keys = [sql.SQL("{} DESC").format(sql.Identifier(at))]
        if "quarantine_id" in columns:
            keys.append(sql.SQL("quarantine_id DESC"))
    else:
        if latest_first and "_run_id" in columns:
            keys.append(sql.SQL("_run_id DESC"))
        if latest_first and "_ingested_at" in columns:
            keys.append(sql.SQL("_ingested_at DESC"))
        keys += [
            sql.SQL("{} {}").format(sql.Identifier(k), sql.SQL("DESC" if latest_first else "ASC"))
            for k in pk
            if k in columns
        ]
    if not keys:
        return sql.SQL("")
    return sql.SQL(" ORDER BY ") + sql.SQL(", ").join(keys)


def _page(
    conn: psycopg.Connection[Any],
    *,
    pipeline_id: str,
    entity: dict[str, Any],
    layer: Layer,
    where: sql.Composable,
    params: tuple[Any, ...],
    total: int | None,
    estimated: bool,
    latest_first: bool,
    page: int,
    page_size: int,
    show_pii: bool,
) -> dict[str, Any]:
    table = _table_for(entity, layer)
    pii = pii_columns(conn, pipeline_id, entity["entity"], layer)
    out: dict[str, Any] = {
        "items": [],
        "total": 0 if total is None else total,
        "page": page,
        "page_size": page_size,
        "columns": [],
        "pii_masked": not show_pii,
        "table": table,
        "estimated": estimated,
    }
    if table is None or not table_exists(conn, table):
        return out
    cols = table_columns(conn, table)
    names = {c for c, _ in cols}
    order = _order(layer, names, list(entity["primary_key"]), latest_first=latest_first)
    rows = fetch_all(
        conn,
        sql.SQL("SELECT * FROM {} WHERE {}{} LIMIT %s OFFSET %s").format(
            qualified(table), where, order
        ),
        (*params, page_size, (page - 1) * page_size),
    )
    data = [{k: jsonable(v) for k, v in r.items()} for r in rows]
    out["items"] = mask_rows(data, pii, show_pii=show_pii)
    out["columns"] = [{"name": c, "type": t, "pii": c in pii} for c, t in cols]
    if total is None:
        out["total"] = int(
            scalar(
                conn,
                sql.SQL("SELECT count(*) FROM {} WHERE {}").format(qualified(table), where),
                params,
            )
        )
    return out


def run_rows(
    conn: psycopg.Connection[Any],
    run_id: int,
    *,
    entity: str,
    layer: str = "bronze",
    page: int = 1,
    page_size: int = 50,
    show_pii: bool = False,
) -> dict[str, Any]:
    """``GET /runs/{run_id}/rows``: bronze rows this run landed, or rows it quarantined."""
    if layer not in RUN_LAYERS:
        raise BadRequest("layer must be bronze or quarantine")
    page, page_size = page_bounds(page, page_size)
    pid = scalar(conn, "SELECT pipeline_id FROM ctl.run WHERE run_id = %s", (run_id,))
    if pid is None:
        raise NotFound(f"run {run_id} not found")
    e = require_entity(conn, str(pid), entity)
    column = "_run_id"
    if layer == "quarantine" and table_exists(conn, e["quarantine_table"]):
        column = layout(conn, e["quarantine_table"]).run
    return _page(
        conn,
        pipeline_id=str(pid),
        entity=e,
        layer="bronze" if layer == "bronze" else "quarantine",
        where=sql.SQL("{} = %s").format(sql.Identifier(column)),
        params=(run_id,),
        total=None,
        estimated=False,
        latest_first=layer == "quarantine",
        page=page,
        page_size=page_size,
        show_pii=show_pii,
    )


def entity_rows(
    conn: psycopg.Connection[Any],
    pipeline_id: str,
    entity: str,
    *,
    layer: str = "silver",
    page: int = 1,
    page_size: int = 50,
    show_pii: bool = False,
) -> dict[str, Any]:
    """``GET /entities/{pipeline_id}/{entity}/rows``: one layer's rows, latest first."""
    if layer not in ENTITY_LAYERS:
        raise BadRequest("layer must be bronze, silver or quarantine")
    page, page_size = page_bounds(page, page_size)
    e = require_entity(conn, pipeline_id, entity)
    lyr: Literal["bronze", "silver", "quarantine"] = (
        "bronze" if layer == "bronze" else "silver" if layer == "silver" else "quarantine"
    )
    count = row_count(conn, _table_for(e, lyr))
    return _page(
        conn,
        pipeline_id=pipeline_id,
        entity=e,
        layer=lyr,
        where=sql.SQL("true"),
        params=(),
        total=count["rows"] if count["rows"] is not None else 0,
        estimated=count["estimated"],
        latest_first=True,
        page=page,
        page_size=page_size,
        show_pii=show_pii,
    )
