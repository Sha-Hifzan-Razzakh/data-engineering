"""Column transforms for JSON/CSV sources, compiled to null-safe SQL.

Bronze rows from API and file sources hold the record in ``payload`` (jsonb). Each silver
column reads one canonical field (``payload->>'name'``), optionally runs a named transform,
then is cast to its target type with the ``stage.try_*`` helpers, which return NULL instead
of failing, so one bad value quarantines a row instead of aborting the load.

Transforms (``transform:`` in pipeline.yaml):

* ``blank_to_null``, ``trim``, ``upper``, ``lower``: text clean-up
* ``parse_date``: ISO ``YYYY-MM-DD[...]`` or US ``MM/DD/YYYY``; ``parse_date(YYYYMMDD)`` for
  compact dates (only the formats in ``DATE_FORMATS``)
* ``yes_no``: ``Yes``/``No`` (any case) to boolean, anything else to NULL (``N/A``)
* ``not_blank``: true when the field holds non-blank text
* ``split_list`` / ``split_list(;)``: a JSON array, or text split on a separator, to text[]
* ``json``: the raw JSON value (for jsonb columns)
* ``scale(1000)``: the field as a number times a constant factor (FDIC reports USD thousands)
* ``matches(regex)``: true when the field matches a case-insensitive regex, else false

Multi-field transforms read every field listed in ``source``:

* ``sha256``: hex SHA-256 of the fields joined with ``|`` (nulls as empty strings), a
  deterministic key for sources without one
* ``first_present``: the first field that holds non-blank text (``COALESCE`` over fields)
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

from psycopg import sql

from de_core.config.models import ColumnSpec
from de_core.errors import ConfigError

Kind = Literal["text", "date", "boolean", "array", "json", "typed"]

#: Helper functions created by :func:`de_core.pipeline.tables.ensure_helpers`.
HELPERS_SQL = r"""
CREATE OR REPLACE FUNCTION stage.try_bigint(v text) RETURNS bigint
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN NULLIF(btrim(v), '')::bigint;
EXCEPTION WHEN others THEN RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION stage.try_numeric(v text) RETURNS numeric
LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    RETURN replace(NULLIF(btrim(v), ''), ',', '')::numeric;
EXCEPTION WHEN others THEN RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION stage.try_date(v text) RETURNS date
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE s text := btrim(v);
BEGIN
    IF s ~ '^\d{4}-\d{2}-\d{2}' THEN
        RETURN substr(s, 1, 10)::date;
    ELSIF s ~ '^\d{1,2}/\d{1,2}/\d{4}$' THEN
        RETURN to_date(s, 'MM/DD/YYYY');
    END IF;
    RETURN NULL;
EXCEPTION WHEN others THEN RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION stage.try_date_fmt(v text, fmt text, pattern text) RETURNS date
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE s text := btrim(v);
BEGIN
    IF s !~ pattern THEN
        RETURN NULL;
    END IF;
    RETURN to_date(s, fmt);
EXCEPTION WHEN others THEN RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION stage.try_timestamptz(v text) RETURNS timestamptz
LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN NULLIF(btrim(v), '')::timestamptz;
EXCEPTION WHEN others THEN RETURN NULL;
END $$;
"""

_CALL = re.compile(r"^(?P<name>[a-z_][a-z0-9_]*)(?:\((?P<args>.*)\))?$")


@dataclass(frozen=True)
class FieldRef:
    """One canonical field of the bronze payload, as text and as JSON."""

    text: sql.Composable
    json: sql.Composable

    @classmethod
    def of(cls, name: str, alias: str = "b") -> FieldRef:
        payload = sql.Identifier(alias, "payload")
        key = sql.Literal(name)
        return cls(
            text=sql.SQL("({} ->> {})").format(payload, key),
            json=sql.SQL("({} -> {})").format(payload, key),
        )


Transform = Callable[[FieldRef, list[str]], tuple[sql.Composable, Kind]]
MultiTransform = Callable[[list[FieldRef], list[str]], tuple[sql.Composable, Kind]]

#: Compact date formats ``parse_date(<fmt>)`` accepts: Postgres to_date format -> shape regex.
DATE_FORMATS: dict[str, str] = {
    "YYYYMMDD": r"^\d{8}$",
    "YYYY-MM-DD": r"^\d{4}-\d{2}-\d{2}$",
    "MM/DD/YYYY": r"^\d{1,2}/\d{1,2}/\d{4}$",
}
_NUMBER = re.compile(r"^-?\d+(\.\d+)?$")


def _blank_to_null(f: FieldRef, _: list[str]) -> tuple[sql.Composable, Kind]:
    return sql.SQL("NULLIF(btrim({}), '')").format(f.text), "text"


def _trim(f: FieldRef, _: list[str]) -> tuple[sql.Composable, Kind]:
    return sql.SQL("btrim({})").format(f.text), "text"


def _upper(f: FieldRef, _: list[str]) -> tuple[sql.Composable, Kind]:
    return sql.SQL("upper(NULLIF(btrim({}), ''))").format(f.text), "text"


def _lower(f: FieldRef, _: list[str]) -> tuple[sql.Composable, Kind]:
    return sql.SQL("lower(NULLIF(btrim({}), ''))").format(f.text), "text"


def _parse_date(f: FieldRef, args: list[str]) -> tuple[sql.Composable, Kind]:
    if not args:
        return sql.SQL("stage.try_date({})").format(f.text), "date"
    fmt = args[0]
    try:
        pattern = DATE_FORMATS[fmt]
    except KeyError:
        known = ", ".join(DATE_FORMATS)
        raise ConfigError(f"parse_date format {fmt!r} is not one of {known}") from None
    return (
        sql.SQL("stage.try_date_fmt({}, {}, {})").format(
            f.text, sql.Literal(fmt), sql.Literal(pattern)
        ),
        "date",
    )


def _yes_no(f: FieldRef, _: list[str]) -> tuple[sql.Composable, Kind]:
    return (
        sql.SQL(
            "CASE lower(btrim({0})) WHEN 'yes' THEN true WHEN 'y' THEN true "
            "WHEN 'no' THEN false WHEN 'n' THEN false END"
        ).format(f.text),
        "boolean",
    )


def _not_blank(f: FieldRef, _: list[str]) -> tuple[sql.Composable, Kind]:
    return sql.SQL("COALESCE(btrim({}) <> '', false)").format(f.text), "boolean"


def _split_list(f: FieldRef, args: list[str]) -> tuple[sql.Composable, Kind]:
    sep = args[0] if args else ","
    return (
        sql.SQL(
            "CASE WHEN jsonb_typeof({j}) = 'array' THEN "
            "ARRAY(SELECT btrim(e) FROM jsonb_array_elements_text({j}) AS e WHERE btrim(e) <> '') "
            "WHEN NULLIF(btrim({t}), '') IS NULL THEN NULL "
            "ELSE ARRAY(SELECT btrim(e) FROM unnest(string_to_array({t}, {sep})) AS e "
            "WHERE btrim(e) <> '') END"
        ).format(j=f.json, t=f.text, sep=sql.Literal(sep)),
        "array",
    )


def _json(f: FieldRef, _: list[str]) -> tuple[sql.Composable, Kind]:
    return f.json, "json"


def _scale(f: FieldRef, args: list[str]) -> tuple[sql.Composable, Kind]:
    if len(args) != 1 or not _NUMBER.match(args[0]):
        raise ConfigError(f"scale needs one numeric factor, got {args!r}")
    return (
        sql.SQL("(stage.try_numeric({}) * {})").format(f.text, sql.SQL(args[0])),
        "typed",
    )


def _matches(f: FieldRef, args: list[str]) -> tuple[sql.Composable, Kind]:
    if len(args) != 1:
        raise ConfigError(f"matches needs one regex, got {args!r}")
    try:
        re.compile(args[0])
    except re.error as exc:
        raise ConfigError(f"matches regex {args[0]!r} is invalid: {exc}") from None
    return sql.SQL("COALESCE({} ~* {}, false)").format(f.text, sql.Literal(args[0])), "boolean"


def _sha256(fields: list[FieldRef], _: list[str]) -> tuple[sql.Composable, Kind]:
    parts = sql.SQL(", ").join(sql.SQL("COALESCE(btrim({}), '')").format(f.text) for f in fields)
    return (
        sql.SQL("encode(sha256(convert_to(concat_ws('|', {}), 'UTF8')), 'hex')").format(parts),
        "text",
    )


def _first_present(fields: list[FieldRef], _: list[str]) -> tuple[sql.Composable, Kind]:
    parts = sql.SQL(", ").join(sql.SQL("NULLIF(btrim({}), '')").format(f.text) for f in fields)
    return sql.SQL("COALESCE({})").format(parts), "text"


TRANSFORMS: dict[str, Transform] = {
    "blank_to_null": _blank_to_null,
    "trim": _trim,
    "upper": _upper,
    "lower": _lower,
    "parse_date": _parse_date,
    "yes_no": _yes_no,
    "not_blank": _not_blank,
    "split_list": _split_list,
    "json": _json,
    "scale": _scale,
    "matches": _matches,
}

#: Transforms that read every field listed in ``source`` (in order).
MULTI_TRANSFORMS: dict[str, MultiTransform] = {
    "sha256": _sha256,
    "first_present": _first_present,
}


def parse_call(call: str) -> tuple[str, list[str]]:
    """``split_list(;)`` -> ``("split_list", [";"])``."""
    match = _CALL.match(call.strip())
    if match is None:
        raise ConfigError(f"transform {call!r} is not name or name(args)")
    raw = match.group("args")
    args = [a.strip().strip("'\"") for a in raw.split(",")] if raw else []
    return match.group("name"), [a for a in args if a]


_ALIASES = {
    "int": "integer",
    "int4": "integer",
    "int8": "bigint",
    "int2": "smallint",
    "bool": "boolean",
    "decimal": "numeric",
    "float8": "double precision",
    "float4": "real",
    "timestamptz": "timestamp with time zone",
}


def normalise_type(sql_type: str) -> str:
    """Canonical Postgres spelling, comparable with ``format_type()`` output."""
    t = re.sub(r"\s+", " ", sql_type.strip().lower())
    t = re.sub(r"\s*\(\s*", "(", t)
    t = re.sub(r"\s*,\s*", ",", t)
    t = re.sub(r"\s*\)", ")", t)
    array = t.endswith("[]")
    base = t[:-2] if array else t
    name, _, mods = base.partition("(")
    name = _ALIASES.get(name, name)
    if name == "char":
        name = "character"
    elif name == "varchar":
        name = "character varying"
    out = f"{name}({mods}" if mods else name
    return out + ("[]" if array else "")


def _cast(expr: sql.Composable, kind: Kind, sql_type: str, column: str) -> sql.Composable:
    t = normalise_type(sql_type)
    st = sql.SQL(sql_type)
    if t.endswith("[]"):
        if kind != "array":
            raise ConfigError(f"{column}: array type {sql_type} needs a list transform")
        return sql.SQL("({})::{}").format(expr, st)
    if kind == "array":
        raise ConfigError(f"{column}: list transform needs an array type, got {sql_type}")
    if t in {"jsonb", "json"} or kind == "json":
        return sql.SQL("({})::{}").format(expr, st)
    if kind in {"date", "boolean"}:
        return expr if t == kind else sql.SQL("({})::{}").format(expr, st)
    if kind == "typed":
        return sql.SQL("({})::{}").format(expr, st)
    if t in {"bigint", "integer", "smallint"}:
        return sql.SQL("stage.try_bigint({})::{}").format(expr, st)
    if t.startswith("numeric") or t in {"double precision", "real"}:
        return sql.SQL("stage.try_numeric({})::{}").format(expr, st)
    if t == "date":
        return sql.SQL("stage.try_date({})").format(expr)
    if t.startswith("timestamp"):
        return sql.SQL("stage.try_timestamptz({})::{}").format(expr, st)
    if t == "boolean":
        return sql.SQL(
            "CASE lower(btrim({0})) WHEN 'true' THEN true WHEN 't' THEN true WHEN '1' THEN true "
            "WHEN 'yes' THEN true WHEN 'false' THEN false WHEN 'f' THEN false WHEN '0' THEN false "
            "WHEN 'no' THEN false END"
        ).format(expr)
    return sql.SQL("NULLIF({}, '')::{}").format(expr, st)


def column_expression(column: ColumnSpec, alias: str = "b") -> sql.Composable:
    """The typed SQL expression producing ``column`` from the bronze payload."""
    if column.type is None:
        raise ConfigError(f"{column.target} needs a type")
    sources = column.source_columns
    name, args = parse_call(column.transform) if column.transform else ("", [])
    if name in MULTI_TRANSFORMS:
        fields = [FieldRef.of(s, alias) for s in sources]
        expr, kind = MULTI_TRANSFORMS[name](fields, args)
    else:
        if len(sources) != 1:
            multi = ", ".join(sorted(MULTI_TRANSFORMS))
            raise ConfigError(
                f"{column.target}: payload columns read exactly one source field "
                f"unless the transform reads several ({multi})"
            )
        field = FieldRef.of(sources[0], alias)
        if name:
            try:
                fn = TRANSFORMS[name]
            except KeyError:
                known = ", ".join(sorted({*TRANSFORMS, *MULTI_TRANSFORMS}))
                raise ConfigError(
                    f"{column.target}: unknown transform {name!r} ({known})"
                ) from None
            expr, kind = fn(field, args)
        else:
            expr, kind = field.text, "text"
    if column.default is not None and kind == "text":
        expr = sql.SQL("COALESCE(NULLIF(btrim({}), ''), {})").format(
            expr, sql.Literal(column.default)
        )
    return _cast(expr, kind, column.type, column.target)
