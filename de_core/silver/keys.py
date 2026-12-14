"""Hard-delete detection: compare the source's full key set with silver (weekly).

A watermark only sees rows that still exist, so a row deleted at the source would live on in
silver. ``reconcile_keys`` copies every current source key into ``stage.<entity>__keys`` and:

* ``delete_mode: soft``: marks silver rows whose key is gone ``is_deleted = true`` and clears
  the flag on rows whose key is back;
* ``delete_mode: hard``: deletes them;
* ``delete_mode: none``: only counts them.

The source filter applies, so rows the source doesn't expose yet are not counted as deleted.
An empty source key set while silver has rows is refused (it looks like an outage, not a
mass delete) unless ``allow_empty`` is set.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql

from de_core.config import LoadedConfig, ResolvedEntity
from de_core.errors import ConfigError, ReturnCode, SourceError, run_status
from de_core.sqlgen import build_soft_delete, qualified

log = logging.getLogger(__name__)


@dataclass
class KeyReconcileResult:
    entity: str
    source_keys: int = 0
    silver_rows: int = 0
    missing: int = 0  # silver keys absent from the source
    deleted: int = 0
    revived: int = 0
    mode: str = "soft"


def _pk_columns(ent: ResolvedEntity) -> list[tuple[str, str, str]]:
    """(source column, target column, target type) for every primary-key column."""
    out = []
    for key in ent.entity.primary_key:
        col = next(c for c in ent.entity.columns if c.target == key)
        if len(col.source_columns) != 1 or col.transform:
            raise ConfigError(f"{ent.name}.{key}: key columns must map one source column as is")
        out.append((col.source_columns[0], key, col.type or "text"))
    return out


def _keys_table(ent: ResolvedEntity) -> str:
    return f"stage.{ent.name}__keys"


def _copy_keys(
    src: psycopg.Connection[Any],
    tgt: psycopg.Connection[Any],
    loaded: LoadedConfig,
    ent: ResolvedEntity,
) -> int:
    cols = _pk_columns(ent)
    keys = _keys_table(ent)
    tgt.execute("CREATE SCHEMA IF NOT EXISTS stage")
    tgt.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(qualified(keys)))
    tgt.execute(
        sql.SQL("CREATE UNLOGGED TABLE {} ({}, PRIMARY KEY ({}))").format(
            qualified(keys),
            sql.SQL(", ").join(
                sql.SQL("{} {}").format(sql.Identifier(t), sql.SQL(ty)) for _, t, ty in cols
            ),
            sql.SQL(", ").join(sql.Identifier(t) for _, t, _ in cols),
        )
    )
    select = sql.SQL("SELECT {} FROM {}").format(
        sql.SQL(", ").join(sql.Identifier(s) for s, _, _ in cols),
        sql.Identifier(loaded.config.source.pg_schema, ent.entity.source_table),
    )
    if ent.entity.source_filter:
        select = sql.SQL("{} WHERE ({})").format(select, sql.SQL(ent.entity.source_filter))
    out_stmt = sql.SQL("COPY ({}) TO STDOUT").format(select)
    in_stmt = sql.SQL("COPY {} ({}) FROM STDIN").format(
        qualified(keys), sql.SQL(", ").join(sql.Identifier(t) for _, t, _ in cols)
    )
    with (
        src.cursor() as scur,
        tgt.cursor() as tcur,
        scur.copy(out_stmt) as out,
        tcur.copy(in_stmt) as inp,
    ):
        for block in out:
            inp.write(block)
    row = tgt.execute(sql.SQL("SELECT count(*) FROM {}").format(qualified(keys))).fetchone()
    assert row is not None
    return int(row[0])


def reconcile_keys(
    loaded: LoadedConfig,
    *,
    dsn: str,
    source_dsn: str | None = None,
    entities: Sequence[str] | None = None,
    allow_empty: bool = False,
) -> tuple[int, list[KeyReconcileResult]]:
    """Reconcile source keys against silver; returns (run_id, per-entity results)."""
    cfg = loaded.config
    if cfg.source.type != "postgres":
        raise ConfigError("key reconciliation reads a postgres source")
    selected = [e for e in cfg.resolved_entities() if e.entity.enabled and e.entity.silver]
    if entities:
        unknown = sorted(set(entities) - {e.name for e in selected})
        if unknown:
            raise ConfigError(f"unknown or silver-less entities: {', '.join(unknown)}")
        selected = [e for e in selected if e.name in entities]
    results: list[KeyReconcileResult] = []
    with (
        psycopg.connect(dsn, autocommit=True, application_name="de_core.keys") as tgt,
        psycopg.connect(
            source_dsn or cfg.source.pg_connection, autocommit=True, application_name="de_core.keys"
        ) as src,
    ):
        row = tgt.execute(
            "INSERT INTO ctl.run (pipeline_id, config_hash, params) VALUES (%s, %s, %s)"
            " RETURNING run_id",
            (
                cfg.pipeline.id,
                loaded.config_hash,
                json.dumps({"mode": "reconcile_keys", "entities": [e.name for e in selected]}),
            ),
        ).fetchone()
        assert row is not None
        run_id = int(row[0])
        try:
            with tgt.transaction():
                for step_no, ent in enumerate(selected, start=1):
                    res = _reconcile_entity(src, tgt, loaded, ent, run_id, allow_empty)
                    results.append(res)
                    tgt.execute(
                        "INSERT INTO ctl.step_log (run_id, step_no, step, entity, status,"
                        " return_code, rows, message, ended_at) VALUES (%s, %s, 'reconcile_keys',"
                        " %s, 'succeeded', 0, %s, %s, now())",
                        (
                            run_id,
                            step_no,
                            ent.name,
                            res.deleted + res.revived,
                            json.dumps(
                                {
                                    "mode": res.mode,
                                    "source_keys": res.source_keys,
                                    "silver_rows": res.silver_rows,
                                    "missing": res.missing,
                                    "deleted": res.deleted,
                                    "revived": res.revived,
                                }
                            ),
                        ),
                    )
        except BaseException:
            tgt.execute(
                "UPDATE ctl.run SET ended_at = now(), status = 'failed', return_code = 4"
                " WHERE run_id = %s",
                (run_id,),
            )
            raise
        changed = sum(r.deleted + r.revived for r in results)
        code = keys_return_code(results)
        tgt.execute(
            "UPDATE ctl.run SET ended_at = now(), status = %s, return_code = %s,"
            " rows_written = %s WHERE run_id = %s",
            (run_status(code), int(code), changed, run_id),
        )
    return run_id, results


def keys_return_code(results: Sequence[KeyReconcileResult]) -> ReturnCode:
    """0 when a silver row was flagged deleted or revived, else 2 (nothing changed)."""
    changed = sum(r.deleted + r.revived for r in results)
    return ReturnCode.SUCCESS if changed else ReturnCode.NO_NEW_DATA


def _reconcile_entity(
    src: psycopg.Connection[Any],
    tgt: psycopg.Connection[Any],
    loaded: LoadedConfig,
    ent: ResolvedEntity,
    run_id: int,
    allow_empty: bool,
) -> KeyReconcileResult:
    assert ent.entity.silver is not None
    res = KeyReconcileResult(ent.name, mode=ent.merge.delete_mode)
    if tgt.execute("SELECT to_regclass(%s)", (ent.entity.silver,)).fetchone() == (None,):
        return res
    silver = qualified(ent.entity.silver)
    count = tgt.execute(sql.SQL("SELECT count(*) FROM {}").format(silver)).fetchone()
    res.silver_rows = int(count[0]) if count else 0
    res.source_keys = _copy_keys(src, tgt, loaded, ent)
    if res.source_keys == 0 and res.silver_rows and not allow_empty:
        raise SourceError(
            f"{ent.name}: source returned no keys while silver has {res.silver_rows} rows;"
            " refusing to delete everything (pass allow_empty to override)"
        )
    keys = _keys_table(ent)
    on = sql.SQL(" AND ").join(
        sql.SQL("k.{0} = t.{0}").format(sql.Identifier(k)) for k in ent.entity.primary_key
    )
    if ent.merge.delete_mode == "soft":
        res.deleted = res.missing = tgt.execute(
            build_soft_delete(ent, keys), {"run_id": run_id}
        ).rowcount
        res.revived = tgt.execute(
            sql.SQL(
                "UPDATE {t} AS t SET is_deleted = false, _run_id = %s"
                " WHERE t.is_deleted AND EXISTS (SELECT 1 FROM {k} AS k WHERE {on})"
            ).format(t=silver, k=qualified(keys), on=on),
            (run_id,),
        ).rowcount
    elif ent.merge.delete_mode == "hard":
        res.deleted = res.missing = tgt.execute(
            sql.SQL(
                "DELETE FROM {t} AS t WHERE NOT EXISTS (SELECT 1 FROM {k} AS k WHERE {on})"
            ).format(t=silver, k=qualified(keys), on=on)
        ).rowcount
    else:
        gone = tgt.execute(
            sql.SQL(
                "SELECT count(*) FROM {t} AS t WHERE NOT EXISTS (SELECT 1 FROM {k} AS k WHERE {on})"
            ).format(t=silver, k=qualified(keys), on=on)
        ).fetchone()
        res.missing = 0 if gone is None else int(gone[0])
        if res.missing:
            log.warning(
                "keys missing from source (delete_mode none)",
                extra={"entity": ent.name, "missing": res.missing},
            )
    if res.deleted or res.revived:
        log.info(
            "key reconciliation",
            extra={"entity": ent.name, "deleted": res.deleted, "revived": res.revived},
        )
    return res
