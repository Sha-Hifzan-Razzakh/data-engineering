"""Classify contract changes against the PR base branch and enforce version bumps.

python -m e1.contracts.compat --base origin/epic/e1

Breaking (needs a major version bump): table or column removed, column renamed (shows as a
removal), type changed or narrowed, a column made required, a new required column, a
required column made optional, primary key changed, contract removed.
Non-breaking: nullable column added, type widened, description, tags or classification
changed. A breaking change without a major bump fails; so does a version that goes down.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTRACTS_REL = "contracts/e1"

Severity = Literal["breaking", "non_breaking"]

_INT_LADDER = ("tinyint", "smallint", "int", "bigint")
_DECIMAL = re.compile(r"decimal\((\d+),\s*(\d+)\)")


@dataclass(frozen=True)
class Change:
    severity: Severity
    contract: str
    property: str | None
    detail: str

    def __str__(self) -> str:
        where = f"{self.contract}.{self.property}" if self.property else self.contract
        return f"[{self.severity}] {where}: {self.detail}"


def is_widening(old: str, new: str) -> bool:
    """True if every value of physical type `old` fits `new` without loss."""
    old, new = old.strip().lower(), new.strip().lower()
    if old == new:
        return True
    if old in _INT_LADDER and new in _INT_LADDER:
        return _INT_LADDER.index(new) >= _INT_LADDER.index(old)
    mo, mn = _DECIMAL.fullmatch(old), _DECIMAL.fullmatch(new)
    if mo and mn:
        p_old, s_old = int(mo.group(1)), int(mo.group(2))
        p_new, s_new = int(mn.group(1)), int(mn.group(2))
        return s_new >= s_old and (p_new - s_new) >= (p_old - s_old)
    if old in _INT_LADDER and mn:
        digits = {"tinyint": 3, "smallint": 5, "int": 10, "bigint": 19}[old]
        return int(mn.group(1)) - int(mn.group(2)) >= digits
    return False


def _major(version: str) -> int:
    return int(version.split(".")[0])


def _version_tuple(version: str) -> tuple[int, ...]:
    return tuple(int(p) for p in version.split(".")[:3])


def _properties(doc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    schema = doc.get("schema") or []
    if not schema:
        return {}
    return {p["name"]: p for p in schema[0].get("properties", [])}


def _pk(props: dict[str, dict[str, Any]]) -> list[str]:
    keyed = [(p.get("primaryKeyPosition", 0), n) for n, p in props.items() if p.get("primaryKey")]
    return [n for _, n in sorted(keyed)]


def diff(base: dict[str, Any] | None, head: dict[str, Any] | None, name: str) -> list[Change]:
    """Changes from `base` to `head` for one contract (None means the file is absent)."""
    if base is None and head is None:
        return []
    if base is None:
        return [Change("non_breaking", name, None, "new contract")]
    if head is None:
        return [Change("breaking", name, None, "contract removed")]

    out: list[Change] = []
    bp, hp = _properties(base), _properties(head)
    for col in bp.keys() - hp.keys():
        out.append(Change("breaking", name, col, "column removed or renamed"))
    for col in hp.keys() - bp.keys():
        if hp[col].get("required"):
            out.append(Change("breaking", name, col, "new required column"))
        else:
            out.append(Change("non_breaking", name, col, "nullable column added"))
    for col in sorted(bp.keys() & hp.keys()):
        old, new = bp[col], hp[col]
        ot, nt = str(old.get("physicalType", "")), str(new.get("physicalType", ""))
        if ot != nt:
            if is_widening(ot, nt):
                out.append(Change("non_breaking", name, col, f"type widened {ot} -> {nt}"))
            else:
                out.append(Change("breaking", name, col, f"type changed {ot} -> {nt}"))
        if old.get("logicalType") != new.get("logicalType") and ot == nt:
            out.append(Change("breaking", name, col, "logical type changed"))
        o_req, n_req = bool(old.get("required")), bool(new.get("required"))
        if not o_req and n_req:
            out.append(Change("breaking", name, col, "column made required"))
        elif o_req and not n_req:
            out.append(Change("breaking", name, col, "required column made optional"))
        for key in ("description", "classification", "tags"):
            if old.get(key) != new.get(key):
                out.append(Change("non_breaking", name, col, f"{key} changed"))
    if _pk(bp) != _pk(hp):
        out.append(Change("breaking", name, None, f"primary key {_pk(bp)} -> {_pk(hp)}"))
    return out


def version_errors(
    base: dict[str, Any] | None, head: dict[str, Any] | None, changes: list[Change], name: str
) -> list[str]:
    if base is None or head is None:
        if head is None and base is not None:
            return [f"{name}: contract removed; consumers must be migrated first"]
        return []
    bv, hv = str(base["version"]), str(head["version"])
    errors: list[str] = []
    if _version_tuple(hv) < _version_tuple(bv):
        errors.append(f"{name}: version went down {bv} -> {hv}")
    if any(c.severity == "breaking" for c in changes) and _major(hv) <= _major(bv):
        errors.append(
            f"{name}: breaking change needs a major version bump (base {bv}, head {hv}); "
            "update e1/contracts/versions.py"
        )
    return errors


def _git(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["git", *args], cwd=REPO_ROOT, capture_output=True, text=True)


def load_base(ref: str, rel_path: str) -> dict[str, Any] | None:
    shown = _git(["show", f"{ref}:{rel_path}"])
    if shown.returncode != 0:
        return None
    data: dict[str, Any] = yaml.safe_load(shown.stdout)
    return data


def base_files(ref: str) -> set[str]:
    listed = _git(["ls-tree", "--name-only", f"{ref}:{CONTRACTS_REL}"])
    if listed.returncode != 0:
        return set()
    return {n for n in listed.stdout.split() if n.endswith(".odcs.yaml")}


def compare(ref: str) -> tuple[list[Change], list[str]]:
    head_dir = REPO_ROOT / CONTRACTS_REL
    head_names = {p.name for p in head_dir.glob("*.odcs.yaml")}
    changes: list[Change] = []
    errors: list[str] = []
    for fname in sorted(head_names | base_files(ref)):
        name = fname.removesuffix(".odcs.yaml")
        base = load_base(ref, f"{CONTRACTS_REL}/{fname}")
        head_path = head_dir / fname
        head = yaml.safe_load(head_path.read_text()) if head_path.exists() else None
        found = diff(base, head, name)
        changes += found
        errors += version_errors(base, head, found, name)
    return changes, errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="git ref of the PR base, e.g. origin/epic/e1")
    args = parser.parse_args(argv)
    if _git(["rev-parse", "--verify", args.base]).returncode != 0:
        print(f"base ref {args.base} not found; fetch it first", file=sys.stderr)
        return 2
    changes, errors = compare(args.base)
    for c in changes:
        print(c)
    if not changes:
        print("no contract changes")
    for e in errors:
        print(f"ERROR {e}", file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
