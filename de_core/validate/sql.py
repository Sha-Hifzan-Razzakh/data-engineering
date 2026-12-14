"""SQL for quality rules, composed with ``psycopg.sql`` (identifiers and values never pasted).

Every check runs set-based over a staging table aliased ``s``. A rule's *pass* predicate is
true for a good row; the *fail* predicate is ``NOT COALESCE((pass), false)``, so a check that
evaluates to NULL counts as a failure. Rules with ``derive`` read from a subquery that adds the
derived (window) columns, so a predicate can compare a row with its neighbours.
"""

from __future__ import annotations

from collections.abc import Sequence

from psycopg import sql

from de_core.errors import ConfigError
from de_core.validate.models import QualityRule, order_terms

ROW_ID = "_dq_row"
RULES_COL = "_dq_rules"


def table_ident(name: str) -> sql.Identifier:
    schema, _, table = name.partition(".")
    if not table:
        raise ConfigError(f"expected schema.table, got {name!r}")
    return sql.Identifier(schema, table)


STAGE_TOKEN = "$stage"


def raw(text: str, stage: str | None) -> sql.Composable:
    """Trusted SQL from the profile, with ``$stage`` replaced by the quoted stage table."""
    if STAGE_TOKEN not in text:
        return sql.SQL(text)
    if stage is None:
        raise ConfigError(f"{STAGE_TOKEN} used where no stage table is known: {text!r}")
    parts = text.split(STAGE_TOKEN)
    pieces: list[sql.Composable] = [sql.SQL(parts[0])]
    for part in parts[1:]:
        pieces += [table_ident(stage), sql.SQL(part)]
    return sql.Composed(pieces)


def _col(rule: QualityRule) -> sql.Composable:
    if rule.column is None:
        raise ConfigError(f"rule {rule.id} needs column")
    return sql.Identifier("s", rule.column)


def pass_predicate(
    rule: QualityRule, *, stage_of: dict[str, str] | None = None, stage: str | None = None
) -> sql.Composable:
    """The condition a good row meets. ``stage_of`` maps entity name -> its stage table."""
    if rule.check is not None:
        return sql.SQL("({})").format(raw(rule.check, stage))
    kind = rule.kind
    pred: sql.Composable
    if kind == "null":
        col = _col(rule)
        if rule.blank_is_null:
            pred = sql.SQL("NULLIF(btrim({}::text), '') IS NOT NULL").format(col)
        else:
            pred = sql.SQL("{} IS NOT NULL").format(col)
        return pred
    if kind == "range":
        col = _col(rule)
        bounds: list[sql.Composable] = []
        if rule.min is not None:
            bounds.append(sql.SQL("{} >= {}").format(col, sql.Literal(rule.min)))
        if rule.max is not None:
            bounds.append(sql.SQL("{} <= {}").format(col, sql.Literal(rule.max)))
        pred = sql.SQL(" AND ").join(bounds)
    elif kind == "allowed":
        col = _col(rule)
        values = sql.SQL(", ").join(sql.Literal(v) for v in rule.values)
        pred = sql.SQL("{} IN ({})").format(col, values)
    elif kind == "regex":
        col = _col(rule)
        pred = sql.SQL("{}::text ~ {}").format(col, sql.Literal(rule.pattern))
    elif kind == "reference":
        col = _col(rule)
        assert rule.references is not None
        schema, table, ref_col = rule.references.split(".")
        exists = [
            sql.SQL("EXISTS (SELECT 1 FROM {} r WHERE r.{} = {})").format(
                sql.Identifier(schema, table), sql.Identifier(ref_col), col
            )
        ]
        if rule.also_stage_of:
            stage = (stage_of or {}).get(rule.also_stage_of)
            if stage is not None:
                exists.append(
                    sql.SQL("EXISTS (SELECT 1 FROM {} r WHERE r.{} = {})").format(
                        table_ident(stage), sql.Identifier(ref_col), col
                    )
                )
        pred = sql.SQL("({})").format(sql.SQL(" OR ").join(exists))
    else:
        raise ConfigError(f"rule {rule.id}: kind {kind} has no row predicate")
    if rule.allow_null:
        pred = sql.SQL("({} IS NULL OR {})").format(_col(rule), pred)
    return pred


def fail_predicate(
    rule: QualityRule, *, stage_of: dict[str, str] | None = None, stage: str | None = None
) -> sql.Composed:
    return sql.SQL("NOT COALESCE({}, false)").format(
        pass_predicate(rule, stage_of=stage_of, stage=stage)
    )


def source_relation(rule: QualityRule, stage: str) -> sql.Composable:
    """``FROM`` target for a rule: the stage, or a subquery adding its derived columns."""
    if not rule.derive:
        return sql.SQL("{} s").format(table_ident(stage))
    derived = sql.SQL(", ").join(
        sql.SQL("({}) AS {}").format(raw(expr, stage), sql.Identifier(name))
        for name, expr in rule.derive.items()
    )
    return sql.SQL("(SELECT s.*, {} FROM {} s) s").format(derived, table_ident(stage))


def failing_ids(
    rule: QualityRule, stage: str, *, stage_of: dict[str, str] | None = None
) -> sql.Composed:
    """``SELECT _dq_row`` of every failing row."""
    if rule.kind == "unique":
        return duplicate_ids(rule, stage)
    return sql.SQL("SELECT s.{} FROM {} WHERE {}").format(
        sql.Identifier(ROW_ID),
        source_relation(rule, stage),
        fail_predicate(rule, stage_of=stage_of, stage=stage),
    )


def duplicate_ids(rule: QualityRule, stage: str) -> sql.Composed:
    """Rows beyond the first per key, ordered by ``keep_order`` (then the stage row id)."""
    order: list[sql.Composable] = [
        sql.SQL("{} {} NULLS LAST").format(sql.Identifier(c), sql.SQL("DESC" if desc else "ASC"))
        for c, desc in order_terms(rule.keep_order)
    ]
    order.append(sql.Identifier(ROW_ID))
    return sql.SQL(
        "SELECT {row} FROM (SELECT {row}, row_number() OVER (PARTITION BY {keys} ORDER BY {order})"
        " AS rn FROM {stage}) d WHERE rn > 1"
    ).format(
        row=sql.Identifier(ROW_ID),
        keys=sql.SQL(", ").join(sql.Identifier(c) for c in rule.columns),
        order=sql.SQL(", ").join(order),
        stage=table_ident(stage),
    )


def count_failing(
    rule: QualityRule, stage: str, *, stage_of: dict[str, str] | None = None
) -> sql.Composed:
    return sql.SQL("SELECT count(*) FROM ({}) f").format(
        failing_ids(rule, stage, stage_of=stage_of)
    )


def flag_failing(rule_id: str, ids: sql.Composable, stage: str) -> sql.Composed:
    """Append ``rule_id`` to ``_dq_rules`` of every row in ``ids``."""
    return sql.SQL(
        "UPDATE {stage} t SET {rules} = array_append(t.{rules}, {rid}) FROM ({ids}) f"
        " WHERE t.{row} = f.{row}"
    ).format(
        stage=table_ident(stage),
        rules=sql.Identifier(RULES_COL),
        rid=sql.Literal(rule_id),
        ids=ids,
        row=sql.Identifier(ROW_ID),
    )


def delete_ids(ids: sql.Composable, stage: str) -> sql.Composed:
    return sql.SQL("DELETE FROM {stage} t USING ({ids}) f WHERE t.{row} = f.{row}").format(
        stage=table_ident(stage), ids=ids, row=sql.Identifier(ROW_ID)
    )


def apply_fix(
    rule: QualityRule, stage: str, *, stage_of: dict[str, str] | None = None
) -> sql.Composed:
    """``UPDATE`` failing rows with the rule's ``set`` (and raise its flag column)."""
    assigns: list[sql.Composable] = [
        sql.SQL("{} = {}").format(sql.Identifier(col), sql.SQL(expr))
        for col, expr in rule.set.items()
    ]
    if rule.flag_column:
        assigns.append(sql.SQL("{} = true").format(sql.Identifier(rule.flag_column)))
    return sql.SQL("UPDATE {stage} t SET {assigns} FROM ({ids}) f WHERE t.{row} = f.{row}").format(
        stage=table_ident(stage),
        assigns=sql.SQL(", ").join(assigns),
        ids=failing_ids(rule, stage, stage_of=stage_of),
        row=sql.Identifier(ROW_ID),
    )


def metric_value(rule: QualityRule, stage: str) -> sql.Composed:
    """Aggregate for ``null_rate``, ``row_count`` and ``mean`` over the stage."""
    t = table_ident(stage)
    if rule.metric == "row_count":
        return sql.SQL("SELECT count(*)::numeric FROM {}").format(t)
    if rule.column is None:
        raise ConfigError(f"rule {rule.id} needs column for {rule.metric}")
    c = sql.Identifier(rule.column)
    if rule.metric == "null_rate":
        return sql.SQL(
            "SELECT CASE WHEN count(*) = 0 THEN 0 ELSE count(*) FILTER (WHERE {c} IS NULL)::numeric"
            " / count(*) END FROM {t}"
        ).format(c=c, t=t)
    if rule.metric == "mean":
        return sql.SQL("SELECT avg({c})::numeric FROM {t}").format(c=c, t=t)
    raise ConfigError(f"rule {rule.id}: metric {rule.metric} is computed by the engine")


def stage_index(rule: QualityRule, stage: str) -> sql.Composed | None:
    """``CREATE INDEX IF NOT EXISTS`` on the stage for rules that look up other batch rows."""
    if not rule.stage_index:
        return None
    _, table = stage.split(".", 1)
    name = f"{table}__{'_'.join(rule.stage_index)}_idx"[:63]
    return sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} ({})").format(
        sql.Identifier(name), table_ident(stage), column_list(rule.stage_index)
    )


def column_list(columns: Sequence[str]) -> sql.Composable:
    return sql.SQL(", ").join(sql.Identifier(c) for c in columns)
