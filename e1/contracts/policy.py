"""Policy-as-code checks over the catalog, the governance SQL and the contracts.

python -m e1.contracts.policy    # exit 1 on any violation, 64 on a usage error

P01 (control G01): every pii column has a mask, and the governance SQL attaches it.
P02: every gold table has an owner, a grain, a registered version and a contract file.
P03: every gold table keyed by district_sk or account_sk has a row filter the SQL attaches.
P04: every column has a valid classification, and its contract property agrees.
P05: every masked column's contract property carries its mask tag.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, NoReturn, get_args

import yaml

from e1.catalog.columns import TABLES
from e1.catalog.model import Classification, Table
from e1.contracts.generate import contract_path, gold_tables
from e1.contracts.versions import CONTRACT_VERSIONS
from e1.governance.policy import CATALOG, GOVERNANCE_SQL, governance_sql

VALID_CLASSIFICATIONS = frozenset(get_args(Classification))
REGION_KEYS = frozenset({"district_sk", "account_sk"})


@dataclass(frozen=True)
class Violation:
    rule: str
    table: str
    column: str | None
    detail: str

    def __str__(self) -> str:
        where = f"{self.table}.{self.column}" if self.column else self.table
        return f"{self.rule} {where}: {self.detail}"


def mask_statement(t: Table, column: str, mask: str) -> str:
    return f"ALTER TABLE {CATALOG}.{t.fqn} ALTER COLUMN {column} SET MASK {CATALOG}.gov.{mask};"


def row_filter_statement(t: Table) -> str:
    return (
        f"ALTER TABLE {CATALOG}.{t.fqn} SET ROW FILTER {CATALOG}.gov.{t.row_filter} "
        f"ON ({t.row_filter_column});"
    )


def load_contracts(tables: Iterable[Table]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for t in gold_tables(tables):
        path = contract_path(t)
        if path.exists():
            out[t.name] = yaml.safe_load(path.read_text())
    return out


def _props(doc: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    schema = doc.get("schema") or [{}]
    return {p["name"]: p for p in schema[0].get("properties", [])}


def check(
    tables: Iterable[Table] = TABLES,
    sql: str | None = None,
    contracts: Mapping[str, Mapping[str, Any]] | None = None,
) -> list[Violation]:
    """All policy violations. `sql` and `contracts` default to the files in the repo."""
    tables = list(tables)
    if sql is None:
        sql = GOVERNANCE_SQL.read_text() if GOVERNANCE_SQL.exists() else governance_sql(tables)
    if contracts is None:
        contracts = load_contracts(tables)
    out: list[Violation] = []

    for t in tables:
        for c in t.columns:
            if c.classification not in VALID_CLASSIFICATIONS:
                out.append(
                    Violation("P04", t.fqn, c.name, f"bad classification {c.classification}")
                )
            if c.classification == "pii" and not c.mask:
                out.append(Violation("P01", t.fqn, c.name, "pii column without a mask"))
            if c.mask and mask_statement(t, c.name, c.mask) not in sql:
                out.append(Violation("P01", t.fqn, c.name, f"governance SQL lacks mask {c.mask}"))

        if t.schema != "gold":
            continue
        if not t.owner.strip():
            out.append(Violation("P02", t.fqn, None, "no owner"))
        if not t.grain.strip():
            out.append(Violation("P02", t.fqn, None, "no grain"))
        if t.name not in CONTRACT_VERSIONS:
            out.append(Violation("P02", t.fqn, None, "no version in e1/contracts/versions.py"))
        doc = contracts.get(t.name)
        if doc is None:
            out.append(Violation("P02", t.fqn, None, f"no contract {contract_path(t).name}"))

        if {c.name for c in t.columns} & REGION_KEYS:
            if not t.row_filter or not t.row_filter_column:
                out.append(Violation("P03", t.fqn, None, "region-keyed table without row filter"))
            elif row_filter_statement(t) not in sql:
                out.append(Violation("P03", t.fqn, None, "governance SQL lacks the row filter"))

        if doc is None:
            continue
        props = _props(doc)
        for c in t.columns:
            prop = props.get(c.name)
            if prop is None:
                out.append(Violation("P04", t.fqn, c.name, "column missing from contract"))
                continue
            if prop.get("classification") != c.classification:
                out.append(
                    Violation(
                        "P04",
                        t.fqn,
                        c.name,
                        f"contract says {prop.get('classification')}, catalog {c.classification}",
                    )
                )
            if c.mask and f"mask:{c.mask}" not in (prop.get("tags") or []):
                out.append(Violation("P05", t.fqn, c.name, f"contract lacks tag mask:{c.mask}"))
    return out


#: Exit status for a command-line usage error (EX_USAGE); argparse would use 2.
EX_USAGE = 64


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        self.print_usage(sys.stderr)
        self.exit(EX_USAGE, f"{self.prog}: error: {message}\n")


def main(argv: Sequence[str] | None = None) -> int:
    _Parser(
        prog="python -m e1.contracts.policy",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    ).parse_args(argv)  # takes no options; --help prints the checks above and exits 0
    violations = check()
    for v in violations:
        print(v, file=sys.stderr)
    if not violations:
        print(f"policy ok: {len(TABLES)} tables, {len(CONTRACT_VERSIONS)} contracts")
    return 1 if violations else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
