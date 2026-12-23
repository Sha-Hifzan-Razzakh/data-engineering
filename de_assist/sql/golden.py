"""The accuracy check of model-written SQL (SPEC 16.8): a golden set over the demo database.

``tests/assist/sql/golden.yaml`` holds questions about the Inspector demo database (runs, steps,
quarantine, checks, gold marts), each with the rows that answer it and a canned query that
gives them. :func:`run_eval` asks the SQL model each question (``write_and_run``: the same
prompt, checks, executor and repair as an analysis), runs what it wrote and compares the rows:

* as a multiset (row order does not matter, unless the item says ``ordered: true``);
* columns by value, not by name: the model may name and order them as it likes, and may add
  columns; the expected columns must be found among the result's (an item's
  ``exact_columns: true`` forbids extra ones);
* numbers rounded to ``decimals`` (default 2) before comparing, ints and floats alike; text
  trimmed.

With ``canned`` the scripted writer answers with the canned queries instead of a model: that is
the offline test of the validator, the executor and the comparison (CI runs it); with a real
model it is the accuracy report the owner runs with keys (``de-assist sql eval``).
"""

from __future__ import annotations

import itertools
import math
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from de_assist.sql.executor import FreeSqlRunner
from de_assist.sql.generate import ScriptedSqlLLM, SqlWriter, write_and_run

MAX_PERMUTATIONS = 20_000


# --------------------------------------------------------------------------- the set
@dataclass(frozen=True)
class GoldenItem:
    id: str
    question: str
    sql: str
    """The canned query: what a correct answer looks like, and the offline test's input."""
    rows: tuple[tuple[Any, ...], ...]
    columns: tuple[str, ...] = ()
    """Names of the expected columns (for people; matching goes by value)."""
    ordered: bool = False
    exact_columns: bool = False
    decimals: int = 2


@dataclass(frozen=True)
class GoldenSet:
    items: tuple[GoldenItem, ...]
    database: str = ""
    path: str | None = None


def load_golden(path: str | Path) -> GoldenSet:
    """Read a golden YAML file (see ``tests/assist/sql/golden.yaml`` for the shape)."""
    p = Path(path)
    data = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
    if not isinstance(data, Mapping) or not isinstance(data.get("items"), list):
        raise ValueError(f"{p}: expected a mapping with an 'items' list")
    decimals = int(data.get("decimals", 2))
    items: list[GoldenItem] = []
    seen: set[str] = set()
    for i, raw in enumerate(data["items"]):
        if not isinstance(raw, Mapping):
            raise ValueError(f"{p}: item {i} is not a mapping")
        missing = [k for k in ("id", "question", "sql", "expected") if k not in raw]
        if missing:
            raise ValueError(f"{p}: item {i} lacks {missing}")
        if raw["id"] in seen:
            raise ValueError(f"{p}: duplicate id {raw['id']!r}")
        seen.add(str(raw["id"]))
        expected = raw["expected"] or {}
        items.append(
            GoldenItem(
                id=str(raw["id"]),
                question=str(raw["question"]),
                sql=str(raw["sql"]).strip(),
                rows=tuple(tuple(r) for r in expected.get("rows") or ()),
                columns=tuple(expected.get("columns") or ()),
                ordered=bool(raw.get("ordered", False)),
                exact_columns=bool(raw.get("exact_columns", False)),
                decimals=int(raw.get("decimals", decimals)),
            )
        )
    return GoldenSet(tuple(items), database=str(data.get("database", "")), path=str(p))


# --------------------------------------------------------------------------- comparing
def normalise(value: Any, decimals: int = 2) -> Any:
    """A cell as compared: numbers rounded (bools stay bools), text trimmed, None as is."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int | float):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        rounded = round(float(value), decimals)
        return 0.0 if rounded == 0 else rounded
    if isinstance(value, str):
        text = value.strip()
        try:  # numeric text (an exact numeric kept as a string) compares as a number
            return normalise(float(text), decimals) if text and _numeric(text) else text
        except ValueError:
            return text
    if isinstance(value, list | tuple):
        return tuple(normalise(v, decimals) for v in value)
    return str(value)


def _numeric(text: str) -> bool:
    body = text.lstrip("+-")
    return bool(body) and body.replace(".", "", 1).isdigit()


@dataclass(frozen=True)
class Match:
    ok: bool
    reason: str = ""
    columns: tuple[int, ...] = ()
    """Result column per expected column, when matched."""


def compare_rows(
    expected: Sequence[Sequence[Any]],
    got: Sequence[Sequence[Any]],
    *,
    decimals: int = 2,
    ordered: bool = False,
    exact_columns: bool = False,
) -> Match:
    """Whether ``got`` holds ``expected`` (see the module docstring for the rules)."""
    if len(got) != len(expected):
        return Match(False, f"{len(got)} rows, expected {len(expected)}")
    if not expected:
        return Match(True, "both empty")
    width = len(expected[0])
    have = len(got[0]) if got else 0
    if have < width or (exact_columns and have != width):
        return Match(False, f"{have} columns, expected {width}")
    exp_rows = [tuple(normalise(v, decimals) for v in r) for r in expected]
    got_rows = [tuple(normalise(v, decimals) for v in r) for r in got]
    want = exp_rows if ordered else Counter(exp_rows)
    for tried, perm in enumerate(itertools.permutations(range(have), width), 1):
        if tried > MAX_PERMUTATIONS:
            return Match(False, "too many columns to match by value")
        picked = [tuple(r[i] for i in perm) for r in got_rows]
        if (picked if ordered else Counter(picked)) == want:
            return Match(True, "", tuple(perm))
    return Match(False, "rows differ")


# --------------------------------------------------------------------------- running
@dataclass
class EvalResult:
    id: str
    question: str
    ok: bool
    reason: str
    attempts: int
    sql: str | None
    failure: str | None = None
    rows: list[list[Any]] = field(default_factory=list)
    expected: list[list[Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "question": self.question,
            "ok": self.ok,
            "reason": self.reason,
            "attempts": self.attempts,
            "failure": self.failure,
            "sql": self.sql,
            "rows": self.rows,
            "expected": self.expected,
        }


@dataclass
class EvalReport:
    results: list[EvalResult]
    model: str | None
    canned: bool
    prompt_version: str | None
    tokens_in: int = 0
    tokens_out: int = 0
    cost_usd: float = 0.0

    @property
    def correct(self) -> int:
        return sum(r.ok for r in self.results)

    @property
    def accuracy(self) -> float:
        return round(100.0 * self.correct / len(self.results), 1) if self.results else 0.0

    @property
    def mean_attempts(self) -> float:
        n = len(self.results)
        return round(sum(r.attempts for r in self.results) / n, 2) if n else 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "total": len(self.results),
            "correct": self.correct,
            "accuracy_pct": self.accuracy,
            "mean_attempts": self.mean_attempts,
            "model": self.model,
            "canned": self.canned,
            "prompt_version": self.prompt_version,
            "usage": {
                "tokens_in": self.tokens_in,
                "tokens_out": self.tokens_out,
                "cost_usd": round(self.cost_usd, 6),
            },
            "failures": [r.as_dict() for r in self.results if not r.ok],
            "results": [r.as_dict() for r in self.results],
        }


def canned_writer(golden: GoldenSet, writer: SqlWriter) -> SqlWriter:
    """A writer that answers each golden question with its canned query (offline)."""
    llm = ScriptedSqlLLM(model="golden-canned", script={i.question: i.sql for i in golden.items})
    return SqlWriter(llm, config=writer.config, clock=writer.clock, model_name="golden-canned")


async def run_eval(
    golden: GoldenSet,
    *,
    writer: SqlWriter,
    runner: FreeSqlRunner,
    canned: bool = False,
    only: Sequence[str] = (),
) -> EvalReport:
    """Ask every question (or those in ``only``), run what was written, compare the rows."""
    w = canned_writer(golden, writer) if canned else writer
    report = EvalReport([], w.model_name, canned, w.config.prompt_version)
    for item in golden.items:
        if only and item.id not in only:
            continue
        outcome = await write_and_run(item.question, writer=w, runner=runner)
        report.tokens_in += outcome.usage.tokens_in
        report.tokens_out += outcome.usage.tokens_out
        report.cost_usd += outcome.usage.cost_usd
        expected = [list(r) for r in item.rows]
        if outcome.result is None:
            report.results.append(
                EvalResult(
                    item.id,
                    item.question,
                    False,
                    outcome.reason,
                    len(outcome.attempts),
                    outcome.sql,
                    outcome.failure,
                    expected=expected,
                )
            )
            continue
        rows = [list(r) for r in outcome.result.rows]
        match = compare_rows(
            item.rows,
            outcome.result.rows,
            decimals=item.decimals,
            ordered=item.ordered,
            exact_columns=item.exact_columns,
        )
        report.results.append(
            EvalResult(
                item.id,
                item.question,
                match.ok,
                match.reason or ("truncated at the limit" if outcome.result.truncated else ""),
                len(outcome.attempts),
                outcome.sql,
                None,
                rows,
                expected,
            )
        )
    return report


__all__ = [
    "EvalReport",
    "EvalResult",
    "GoldenItem",
    "GoldenSet",
    "Match",
    "canned_writer",
    "compare_rows",
    "load_golden",
    "normalise",
    "run_eval",
]
