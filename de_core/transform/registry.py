"""Column transforms compiled to SQL expressions (run step 5).

Each target column of ``ctl.column_map`` / ``pipeline.yaml`` names at most one transform, as
``name`` or ``name(args)``. :func:`compile_column` turns the column into one SQL expression
over the source stage aliased ``s``, cast to the column's type, with ``default`` applied. The
silver load selects these expressions into the target stage; nothing is computed in Python.

Arguments are positional (``code_map(k_symbol)``), ``key=value`` (``shift_years=28``) or a
``|``-separated set (``in_set(A|B)``). Names follow the generic transforms of the API
pipelines (``blank_to_null``, ``trim``, ``upper``, ``lower``) so the two registries can merge.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field

from psycopg import sql

from de_core.config.models import ColumnSpec
from de_core.errors import ConfigError

_CALL = re.compile(r"^(?P<name>[a-z_][a-z0-9_]*)(?:\((?P<args>.*)\))?$")
_IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


@dataclass(frozen=True)
class TransformCall:
    """A parsed ``name(args)``."""

    name: str
    args: tuple[str, ...] = ()
    kwargs: dict[str, str] = field(default_factory=dict)

    @property
    def options(self) -> tuple[str, ...]:
        """A single ``a|b|c`` argument split into its values."""
        if len(self.args) != 1:
            raise ConfigError(f"{self.name} needs one argument like A|B")
        values = tuple(v.strip() for v in self.args[0].split("|") if v.strip())
        if not values:
            raise ConfigError(f"{self.name} needs at least one value")
        return values


def parse_call(text: str) -> TransformCall:
    """Parse ``name``, ``name(a, b)``, ``name(k=v)`` or ``name(A|B)``."""
    match = _CALL.match(text.strip())
    if match is None:
        raise ConfigError(f"transform {text!r} is not name or name(args)")
    raw = match.group("args")
    args: list[str] = []
    kwargs: dict[str, str] = {}
    if raw is not None and raw.strip():
        for part in raw.split(","):
            item = part.strip()
            if not item:
                continue
            key, eq, value = item.partition("=")
            if eq and _IDENT.match(key.strip()):
                kwargs[key.strip()] = value.strip()
            else:
                args.append(item)
    return TransformCall(match.group("name"), tuple(args), kwargs)


@dataclass(frozen=True)
class CompileContext:
    """What a transform may look at besides its own source columns."""

    alias: str = "s"
    #: columns of the source stage (fix rules may have added flag columns such as ``x_missing``)
    stage_columns: frozenset[str] = frozenset()
    code_map_table: str = "silver.code_map"

    def col(self, name: str) -> sql.Composable:
        return sql.Identifier(self.alias, name)

    def code_map(self) -> sql.Identifier:
        schema, _, table = self.code_map_table.partition(".")
        return sql.Identifier(schema, table)


Builder = Callable[[ColumnSpec, TransformCall, CompileContext], sql.Composable]
_REGISTRY: dict[str, Builder] = {}


def transform(name: str) -> Callable[[Builder], Builder]:
    """Register a transform builder under ``name``."""

    def deco(fn: Builder) -> Builder:
        _REGISTRY[name] = fn
        return fn

    return deco


def registered() -> list[str]:
    return sorted(_REGISTRY)


def _sources(col: ColumnSpec, n: int, name: str) -> list[str]:
    srcs = col.source_columns
    if len(srcs) != n:
        raise ConfigError(f"{col.target}: {name} needs {n} source column(s), got {len(srcs)}")
    return srcs


def _one(col: ColumnSpec, name: str, ctx: CompileContext) -> sql.Composable:
    return ctx.col(_sources(col, 1, name)[0])


def _text(expr: sql.Composable) -> sql.Composable:
    return sql.SQL("{}::text").format(expr)


def code_lookup(domain: str, code: sql.Composable, ctx: CompileContext) -> sql.Composable:
    """English value of ``code`` in ``domain`` from the code map (NULL when unknown)."""
    return sql.SQL(
        "(SELECT m.english FROM {cm} m WHERE m.domain = {domain} AND m.code = btrim({code}))"
    ).format(cm=ctx.code_map(), domain=sql.Literal(domain), code=_text(code))


def _domain(call: TransformCall) -> str:
    domain = call.args[0] if call.args else call.kwargs.get("domain")
    if not domain or not _IDENT.match(domain):
        raise ConfigError(f"{call.name} needs a domain such as {call.name}(k_symbol)")
    return domain


@transform("code_map")
def _code_map(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    src = _one(col, "code_map", ctx)
    lookup = code_lookup(_domain(call), src, ctx)
    if col.default is None:
        return lookup
    # the default stands in for a blank source only; an unknown non-blank code stays NULL so the
    # target not-null rule quarantines it instead of hiding it behind the default
    return sql.SQL(
        "CASE WHEN NULLIF(btrim({src}), '') IS NULL THEN {dflt} ELSE {lookup} END"
    ).format(src=_text(src), dflt=sql.Literal(col.default), lookup=lookup)


@transform("blank_to_null")
def _blank_to_null(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    return sql.SQL("NULLIF(btrim({}), '')").format(_text(_one(col, call.name, ctx)))


@transform("blank_or_zero_to_null")
def _blank_or_zero(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    src = _text(_one(col, call.name, ctx))
    return sql.SQL("CASE WHEN btrim({0}) IN ('', '0') THEN NULL ELSE btrim({0}) END").format(src)


@transform("trim")
def _trim(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    return sql.SQL("btrim({})").format(_text(_one(col, call.name, ctx)))


@transform("upper")
def _upper(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    return sql.SQL("upper({})").format(_text(_one(col, call.name, ctx)))


@transform("lower")
def _lower(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    return sql.SQL("lower({})").format(_text(_one(col, call.name, ctx)))


@transform("signed_amount")
def _signed_amount(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    """``[amount, code]``: positive when the code maps to ``credit`` in the direction domain."""
    amount, code = (ctx.col(c) for c in _sources(col, 2, call.name))
    domain = call.args[0] if call.args else call.kwargs.get("domain", "trans_direction")
    credit = call.kwargs.get("credit", "credit")
    return sql.SQL("CASE WHEN {lookup} = {credit} THEN {amt} ELSE -{amt} END").format(
        lookup=code_lookup(domain, code, ctx), credit=sql.Literal(credit), amt=amount
    )


@transform("add_months")
def _add_months(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    """``[date, months]``: the date plus that many calendar months."""
    start, months = (ctx.col(c) for c in _sources(col, 2, call.name))
    return sql.SQL("({} + make_interval(months => {}::int))::date").format(start, months)


def _bn_part(src: sql.Composable, start: int) -> sql.Composable:
    return sql.SQL("substr({}, {}, 2)::int").format(_text(src), sql.Literal(start))


@transform("birth_number_to_date")
def _birth_date(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    """Czech birth number ``YYMMDD`` (women: month + 50) to a date, shifted by ``shift_years``."""
    src = _one(col, call.name, ctx)
    try:
        shift = int(call.kwargs.get("shift_years", call.args[0] if call.args else "0"))
    except ValueError as exc:
        raise ConfigError(f"{col.target}: shift_years must be an integer") from exc
    month = _bn_part(src, 3)
    return sql.SQL(
        "(make_date(1900 + {yy}, CASE WHEN {mm} > 50 THEN {mm} - 50 ELSE {mm} END, {dd})"
        " + make_interval(years => {shift}))::date"
    ).format(yy=_bn_part(src, 1), mm=month, dd=_bn_part(src, 5), shift=sql.Literal(shift))


@transform("birth_number_to_gender")
def _birth_gender(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    return sql.SQL("CASE WHEN {} > 50 THEN 'F' ELSE 'M' END").format(
        _bn_part(_one(col, call.name, ctx), 3)
    )


@transform("in_set")
def _in_set(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    src = _text(_one(col, call.name, ctx))
    values = sql.SQL(", ").join(sql.Literal(v) for v in call.options)
    return sql.SQL("({} IN ({}))").format(src, values)


@transform("question_mark_to_null")
def _qm_null(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    return sql.SQL("NULLIF(NULLIF(btrim({}), '?'), '')").format(_text(_one(col, call.name, ctx)))


@transform("is_question_mark")
def _is_qm(col: ColumnSpec, call: TransformCall, ctx: CompileContext) -> sql.Composable:
    """True when the source held ``?``; reads the ``<source>_missing`` flag a fix rule raised."""
    name = _sources(col, 1, call.name)[0]
    raw = sql.SQL("COALESCE(btrim({}) = '?', false)").format(_text(ctx.col(name)))
    flag = f"{name}_missing"
    if flag in ctx.stage_columns:
        return sql.SQL("(COALESCE({}, false) OR {})").format(ctx.col(flag), raw)
    return raw


def compile_column(col: ColumnSpec, ctx: CompileContext | None = None) -> sql.Composable:
    """The SQL expression producing ``col.target`` from the source stage, cast and defaulted."""
    ctx = ctx or CompileContext()
    call = parse_call(col.transform) if col.transform else None
    if call is None:
        if len(col.source_columns) != 1:
            raise ConfigError(f"{col.target}: several source columns need a transform")
        expr: sql.Composable = ctx.col(col.source_columns[0])
    else:
        builder = _REGISTRY.get(call.name)
        if builder is None:
            raise ConfigError(
                f"{col.target}: unknown transform {call.name!r} (known: {', '.join(registered())})"
            )
        expr = builder(col, call, ctx)
    if col.type is not None:
        expr = sql.SQL("CAST({} AS {})").format(expr, sql.SQL(col.type))
    if col.default is not None and not (call is not None and call.name == "code_map"):
        default: sql.Composable = sql.Literal(col.default)
        if col.type is not None:
            default = sql.SQL("CAST({} AS {})").format(default, sql.SQL(col.type))
        expr = sql.SQL("COALESCE({}, {})").format(expr, default)
    return expr


def code_map_domains(columns: list[ColumnSpec]) -> set[str]:
    """Every code-map domain the columns use (to check the seed covers them)."""
    domains: set[str] = set()
    for col in columns:
        if not col.transform:
            continue
        call = parse_call(col.transform)
        if call.name == "code_map":
            domains.add(_domain(call))
        elif call.name == "signed_amount":
            domains.add(call.args[0] if call.args else call.kwargs.get("domain", "trans_direction"))
    return domains
