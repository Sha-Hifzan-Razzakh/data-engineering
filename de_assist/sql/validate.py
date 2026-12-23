"""Check model-written SQL before it runs (SPEC 16.3), with sqlglot's postgres dialect.

The rules, each with its own rejection reason:

1. exactly one statement (a trailing semicolon is fine; a second statement is not, comments
   hiding one included: comments are dropped by the parser and never run);
2. the statement is a ``SELECT`` (``WITH``, ``UNION`` / ``INTERSECT`` / ``EXCEPT`` fine);
3. no data-changing or session statement anywhere in the tree, CTEs and subqueries included
   (``INSERT``, ``UPDATE``, ``DELETE``, ``MERGE``, DDL, ``COPY``, ``SET``, transactions), no
   ``SELECT INTO``, no ``FOR UPDATE`` / ``FOR SHARE``;
4. no denied function (``sql.deny_functions``, glob patterns, plus a built-in minimum that a
   config cannot remove), and no schema-qualified function call (a user function could do
   anything its owner can);
5. every table reference is schema-qualified (an unqualified name would resolve through the
   ``search_path``, which the validator cannot see) unless it names a CTE; three-part names and
   system catalogs (``pg_catalog``, ``information_schema``, ``pg_*``) are refused; the table is
   in ``sql.allow`` and, when the caller knows the tables that exist, exists.

What runs is not the model's text but the statement rendered back from the checked tree
(``normalised``: comments gone, one statement), re-checked once more, so a parser difference
cannot smuggle anything past the rules. The executor then wraps it as
``SELECT * FROM (<sql>) AS q LIMIT <limit + 1>`` and runs it in a read-only transaction: even
a statement these rules missed cannot write.
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from typing import Any

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError

from de_assist.config import SYSTEM_SCHEMAS
from de_assist.sql.errors import SqlRejected
from de_assist.sql.schema import allowed

DIALECT = "postgres"
MAX_SQL_CHARS = 20_000
#: Denied whatever ``sql.deny_functions`` says: they sleep, read files, open connections, change
#: settings, take locks, or run a query given as text (around the allow-list).
ALWAYS_DENIED = (
    "pg_*",
    "dblink*",
    "lo_*",
    "set_config",
    "current_setting",
    "nextval",
    "setval",
    "query_to_*",
    "cursor_to_*",
    "table_to_*",
    "schema_to_*",
    "database_to_*",
    "txid_*",
)

_FORBIDDEN: tuple[tuple[str, str], ...] = (
    ("Insert", "INSERT"),
    ("Update", "UPDATE"),
    ("Delete", "DELETE"),
    ("Merge", "MERGE"),
    ("Copy", "COPY"),
    ("Create", "CREATE"),
    ("Drop", "DROP"),
    ("Alter", "ALTER"),
    ("TruncateTable", "TRUNCATE"),
    ("Grant", "GRANT"),
    ("Revoke", "REVOKE"),
    ("Comment", "COMMENT"),
    ("Set", "SET"),
    ("Transaction", "BEGIN"),
    ("Commit", "COMMIT"),
    ("Rollback", "ROLLBACK"),
    ("Command", "a command (EXPLAIN, SHOW, CALL, DO, PREPARE, ...)"),
    ("Use", "USE"),
    ("Pragma", "PRAGMA"),
    ("LoadData", "LOAD"),
    ("Kill", "KILL"),
    ("Analyze", "ANALYZE"),
    ("Cache", "CACHE"),
    ("Uncache", "UNCACHE"),
    ("Refresh", "REFRESH"),
    ("Describe", "DESCRIBE"),
    ("Show", "SHOW"),
    ("Declare", "DECLARE"),
    ("Execute", "EXECUTE"),
)
FORBIDDEN_NODES: tuple[tuple[type[exp.Expression], str], ...] = tuple(
    (getattr(exp, name), label) for name, label in _FORBIDDEN if hasattr(exp, name)
)
_ROOTS = (exp.Select, exp.SetOperation)


@dataclass(frozen=True)
class Validation:
    """What the validator found: ``ok`` with the normalised SQL and its tables, or problems."""

    ok: bool
    sql: str | None
    """The normalised statement (what runs), when it parsed as one statement."""
    tables: tuple[str, ...] = ()
    """Tables referenced (schema-qualified, sorted; CTE names resolved away)."""
    problems: tuple[str, ...] = ()
    tree: Any = field(default=None, compare=False, repr=False)
    """The checked sqlglot tree of ``sql`` (lineage for PII masking)."""

    def require(self) -> ValidatedSql:
        if not self.ok or self.sql is None:
            raise SqlRejected(self.problems)
        return ValidatedSql(sql=self.sql, tables=self.tables, tree=self.tree)

    def as_dict(self) -> dict[str, Any]:
        return {
            "valid": self.ok,
            "sql": self.sql,
            "tables": list(self.tables),
            "problems": list(self.problems),
        }


@dataclass(frozen=True)
class ValidatedSql:
    """A statement that passed every rule: the only thing the executor runs."""

    sql: str
    tables: tuple[str, ...]
    tree: Any = field(default=None, compare=False, repr=False)


def _name(node: exp.Func) -> str:
    """A function's name as written (``pg_sleep``), lower case; known functions by their
    rendered name, so ``now()`` and ``NOW()`` agree."""
    if isinstance(node, exp.Anonymous):
        return str(node.name).lower()
    rendered = node.sql(dialect=DIALECT)
    return rendered.split("(", 1)[0].strip().lower() or node.sql_name().lower()


def _ident(node: exp.Expr | None) -> str:
    """An identifier as Postgres resolves it: unquoted names fold to lower case."""
    if node is None:
        return ""
    if isinstance(node, exp.Identifier):
        return str(node.this) if node.quoted else str(node.this).lower()
    return str(node.name).lower()


def _denied(name: str, patterns: Sequence[str]) -> bool:
    return any(fnmatchcase(name, p.lower()) for p in patterns)


def _check_tree(
    root: exp.Expr,
    *,
    allow: Sequence[str],
    deny: Sequence[str],
    tables: Collection[str] | None,
) -> tuple[list[str], list[str]]:
    """(problems, referenced tables) of one parsed statement."""
    problems: list[str] = []
    inner = root.this if isinstance(root, exp.Subquery) else root
    if not isinstance(inner, _ROOTS):
        kind = type(inner).__name__.upper()
        problems.append(f"only a SELECT (or WITH ... SELECT) may run, not {kind}")
    for node in root.walk():
        for cls, label in FORBIDDEN_NODES:
            if isinstance(node, cls) and not isinstance(node, _ROOTS):
                problems.append(f"{label} is not allowed anywhere (including inside WITH)")
        if isinstance(node, exp.Into):
            problems.append("SELECT INTO is not allowed (it creates a table)")
        if isinstance(node, exp.Lock):
            problems.append("FOR UPDATE / FOR SHARE is not allowed (it takes row locks)")
        if isinstance(node, exp.Func):
            fname = _name(node)
            if isinstance(node.parent, exp.Dot):
                problems.append(f"schema-qualified function calls are not allowed ({fname})")
            elif _denied(fname, deny):
                problems.append(f"function {fname}() is not allowed")
    ctes = {_ident(c.args["alias"].this) for c in root.find_all(exp.CTE) if c.args.get("alias")}
    referenced: list[str] = []
    for table in root.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier):
            continue  # a table function (generate_series, ROWS FROM): its functions were checked
        name = _ident(table.this)
        schema = _ident(table.args.get("db"))
        if table.args.get("catalog") is not None:
            problems.append(f"three-part name {table.sql(dialect=DIALECT)} is not allowed")
            continue
        if not schema:
            if name in ctes:
                continue
            problems.append(
                f"table {name} must be schema-qualified (schema.{name}, as the schema lists it):"
                " unqualified names resolve through the search_path"
            )
            continue
        fqn = f"{schema}.{name}"
        if schema in SYSTEM_SCHEMAS or schema.startswith("pg_"):
            problems.append(f"system catalogs are not readable ({fqn})")
        elif not allowed(fqn, allow):
            problems.append(f"table {fqn} is not in the allow-list (sql.allow)")
        elif tables is not None and fqn not in tables:
            problems.append(f"table {fqn} does not exist or is not readable")
        else:
            referenced.append(fqn)
    if not referenced and not problems:
        problems.append("the query reads no allowed table")
    return list(dict.fromkeys(problems)), sorted(set(referenced))


def _parse(text: str) -> tuple[list[exp.Expr], str | None]:
    logging.getLogger("sqlglot").setLevel(logging.ERROR)  # no "falling back to Command" noise
    try:
        parsed = sqlglot.parse(text, read=DIALECT)
    except (ParseError, TokenError) as exc:
        first = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
        return [], f"does not parse as PostgreSQL: {first[:300]}"
    return [s for s in parsed if s is not None], None


def check_sql(
    text: str,
    *,
    allow: Sequence[str],
    deny_functions: Sequence[str] = (),
    tables: Collection[str] | None = None,
) -> Validation:
    """Validate ``text``; never raises for bad SQL (``Validation.problems`` says why).

    ``tables``: the tables that exist and may be read (the schema context's names); None
    skips the existence check (the allow-list still applies)."""
    text = (text or "").strip()
    if not text:
        return Validation(False, None, problems=("empty SQL",))
    if len(text) > MAX_SQL_CHARS:
        return Validation(False, None, problems=(f"longer than {MAX_SQL_CHARS} characters",))
    statements, error = _parse(text)
    if error:
        return Validation(False, None, problems=(error,))
    if len(statements) != 1:
        n = len(statements)
        return Validation(False, None, problems=(f"exactly one statement may run, got {n}",))
    deny = [*ALWAYS_DENIED, *deny_functions]
    root = statements[0]
    problems, referenced = _check_tree(root, allow=allow, deny=deny, tables=tables)
    normalised = root.sql(dialect=DIALECT, pretty=True, comments=False)
    if problems:
        return Validation(False, normalised, tuple(referenced), tuple(problems))
    # what runs is the rendered tree: check it again, so a rendering quirk cannot change it
    again, error = _parse(normalised)
    if error or len(again) != 1:
        return Validation(False, normalised, problems=("the normalised SQL does not re-parse",))
    more, tables_again = _check_tree(again[0], allow=allow, deny=deny, tables=tables)
    if more or tables_again != referenced:
        return Validation(
            False, normalised, problems=tuple(more or ["the normalised SQL reads other tables"])
        )
    return Validation(True, normalised, tuple(referenced), (), tree=again[0])


def validate_sql(
    text: str,
    *,
    allow: Sequence[str],
    deny_functions: Sequence[str] = (),
    tables: Collection[str] | None = None,
) -> ValidatedSql:
    """:func:`check_sql`, raising :class:`SqlRejected` with every reason when it fails."""
    return check_sql(text, allow=allow, deny_functions=deny_functions, tables=tables).require()


def wrap_limit(sql: str, fetch: int) -> str:
    """The statement the database runs: the checked SQL as a subquery, capped at ``fetch`` rows
    (the executor passes ``limit + 1`` to see whether there were more)."""
    return f"SELECT * FROM (\n{sql}\n) AS q\nLIMIT {int(fetch)}"


__all__ = [
    "ALWAYS_DENIED",
    "SqlRejected",
    "ValidatedSql",
    "Validation",
    "check_sql",
    "validate_sql",
    "wrap_limit",
]
