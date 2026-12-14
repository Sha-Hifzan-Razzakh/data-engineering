"""Builders for the statements the engine runs against silver.

Every identifier goes through ``sql.Identifier`` and every value through a placeholder or
``sql.Literal``. Column types and source filters come from the validated config: types match a
plain-type pattern at load time, and source filters are trusted config written by engineers.
"""

from __future__ import annotations

from psycopg import sql

from de_core.config.models import ResolvedEntity
from de_core.errors import ConfigError

#: Audit columns carried by staging rows (and copied into silver by the MERGE).
AUDIT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_row_hash", "char(64)"),
    ("_src_updated_at", "timestamptz"),
    ("_run_id", "bigint"),
    ("_source_ref", "text"),
)


def qualified(name: str) -> sql.Identifier:
    """``schema.table`` as a quoted two-part identifier."""
    parts = name.split(".")
    if len(parts) != 2 or not all(parts):
        raise ConfigError(f"expected schema.table, got {name!r}")
    return sql.Identifier(*parts)


def staging_table(entity: ResolvedEntity) -> sql.Identifier:
    """The staging table an entity's batch lands in before the MERGE."""
    return sql.Identifier("stage", entity.name)


def _silver(entity: ResolvedEntity) -> str:
    if entity.entity.silver is None:
        raise ConfigError(f"entity {entity.name!r} has no silver table")
    return entity.entity.silver


def _typed_columns(entity: ResolvedEntity, *, enforce_null: bool) -> list[sql.Composable]:
    parts: list[sql.Composable] = []
    pk = set(entity.entity.primary_key)
    for col in entity.entity.columns:
        if col.type is None:
            raise ConfigError(f"{entity.name}.{col.target} needs a type to generate DDL")
        not_null = enforce_null and (col.target in pk or not col.nullable)
        parts.append(
            sql.SQL("{} {}{}").format(
                sql.Identifier(col.target),
                sql.SQL(col.type),
                sql.SQL(" NOT NULL") if not_null else sql.SQL(""),
            )
        )
    return parts


def _pk_list(entity: ResolvedEntity) -> sql.Composable:
    return sql.SQL(", ").join(sql.Identifier(k) for k in entity.entity.primary_key)


def build_silver_ddl(entity: ResolvedEntity) -> sql.Composed:
    """``CREATE TABLE IF NOT EXISTS`` for the entity's silver table, with audit columns."""
    audit = [
        sql.SQL("_run_id bigint NOT NULL"),
        sql.SQL("_ingested_at timestamptz NOT NULL DEFAULT now()"),
        sql.SQL("_source_ref text NOT NULL"),
        sql.SQL("_row_hash char(64) NOT NULL"),
        sql.SQL("_src_updated_at timestamptz NOT NULL"),
        sql.SQL("is_deleted boolean NOT NULL DEFAULT false"),
    ]
    body = sql.SQL(",\n    ").join(
        [
            *_typed_columns(entity, enforce_null=True),
            *audit,
            sql.SQL("PRIMARY KEY ({})").format(_pk_list(entity)),
        ]
    )
    return sql.SQL("CREATE TABLE IF NOT EXISTS {} (\n    {}\n)").format(
        qualified(_silver(entity)), body
    )


def build_staging_ddl(entity: ResolvedEntity) -> sql.Composed:
    """``CREATE UNLOGGED TABLE IF NOT EXISTS`` for the entity's staging table."""
    audit = [
        sql.SQL("{} {} NOT NULL").format(sql.Identifier(name), sql.SQL(type_))
        for name, type_ in AUDIT_COLUMNS
    ]
    body = sql.SQL(",\n    ").join([*_typed_columns(entity, enforce_null=False), *audit])
    return sql.SQL("CREATE UNLOGGED TABLE IF NOT EXISTS {} (\n    {}\n)").format(
        staging_table(entity), body
    )


def build_merge(entity: ResolvedEntity) -> sql.Composed:
    """MERGE staging into silver: newer change wins, unchanged rows are skipped.

    A matched row is updated only when the staged row is newer (``newer_wins_column``) and its
    ``_row_hash`` differs, so arrival order never decides the result and reruns change nothing.
    """
    target = qualified(_silver(entity))
    newer = sql.Identifier(entity.merge.newer_wins_column)
    pk = entity.entity.primary_key
    on = sql.SQL(" AND ").join(sql.SQL("t.{0} = s.{0}").format(sql.Identifier(k)) for k in pk)
    update_cols = [*entity.business_columns, "_row_hash", "_src_updated_at", "_run_id"]
    sets = sql.SQL(",\n             ").join(
        [
            *(sql.SQL("{0} = s.{0}").format(sql.Identifier(c)) for c in update_cols),
            sql.SQL("is_deleted = false"),
        ]
    )
    insert_cols = [*entity.target_columns, "_row_hash", "_src_updated_at", "_run_id", "_source_ref"]
    insert_list = sql.SQL(", ").join(
        [
            *(sql.Identifier(c) for c in insert_cols),
            sql.Identifier("_ingested_at"),
            sql.Identifier("is_deleted"),
        ]
    )
    values = sql.SQL(", ").join(
        [
            *(sql.SQL("s.{}").format(sql.Identifier(c)) for c in insert_cols),
            sql.SQL("now()"),
            sql.SQL("false"),
        ]
    )
    return sql.SQL(
        "MERGE INTO {target} AS t\n"
        "USING {staging} AS s\n"
        "   ON {on}\n"
        "WHEN MATCHED AND s.{newer} > t.{newer}\n"
        "             AND s._row_hash <> t._row_hash THEN\n"
        "  UPDATE SET {sets}\n"
        "WHEN NOT MATCHED THEN\n"
        "  INSERT ({insert_list})\n"
        "  VALUES ({values})"
    ).format(
        target=target,
        staging=staging_table(entity),
        on=on,
        newer=newer,
        sets=sets,
        insert_list=insert_list,
        values=values,
    )


def build_soft_delete(entity: ResolvedEntity, keys_table: str) -> sql.Composed:
    """Mark silver rows deleted when their key is absent from ``keys_table`` (a full key set).

    Bind ``run_id`` when executing: ``cur.execute(stmt, {"run_id": run_id})``.
    """
    on = sql.SQL(" AND ").join(
        sql.SQL("k.{0} = t.{0}").format(sql.Identifier(k)) for k in entity.entity.primary_key
    )
    return sql.SQL(
        "UPDATE {target} AS t\n"
        "   SET is_deleted = true, _run_id = {run_id}\n"
        " WHERE NOT t.is_deleted\n"
        "   AND NOT EXISTS (SELECT 1 FROM {keys} AS k WHERE {on})"
    ).format(
        target=qualified(_silver(entity)),
        run_id=sql.Placeholder("run_id"),
        keys=qualified(keys_table),
        on=on,
    )


def build_row_hash(columns: list[str], alias: str | None = None) -> sql.Composed:
    """SHA-256 hex of the given columns, null-safe and separator-safe (via a JSON array)."""
    if not columns:
        raise ConfigError("row hash needs at least one column")
    refs = [sql.Identifier(alias, c) if alias else sql.Identifier(c) for c in columns]
    return sql.SQL("encode(sha256(convert_to(jsonb_build_array({})::text, 'UTF8')), 'hex')").format(
        sql.SQL(", ").join(refs)
    )


def build_projection_select(
    entity: ResolvedEntity, schema: str, columns: list[str]
) -> sql.Composed:
    """``SELECT`` only the projected source columns, with the entity's source filter pushed down."""
    stmt = sql.SQL("SELECT {} FROM {}").format(
        sql.SQL(", ").join(sql.Identifier(c) for c in columns),
        sql.Identifier(schema, entity.entity.source_table),
    )
    if entity.entity.source_filter:
        stmt = sql.SQL("{} WHERE ({})").format(stmt, sql.SQL(entity.entity.source_filter))
    return stmt


def render(statement: sql.Composable) -> str:
    """Statement text without a connection (for snapshots and logs)."""
    return statement.as_string(None)
