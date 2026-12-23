"""The ``@recipe`` decorator and the recipe registry (docs/assist/SPEC.md section 5.1).

A recipe is declared once: its name, version, mart, inputs (named queries and how its params map
onto theirs), key and columns. The function itself is pure (no I/O, no clock, no randomness), so
it is unit-tested on hand-made query results and its output only changes when its inputs or its
``version`` do. The runner (``runner.py``) does every read and write.

Recipes live in ``de_assist.analytics.recipes``; the registry imports that package on first use,
so ``registry()``, ``get()`` and ``specs()`` always see the built-in recipes.
"""

from __future__ import annotations

import hashlib
import importlib
import json
import re
import typing
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError, field_validator

from de_assist.types import QueryResult, RecipeSpec

RECIPES_PACKAGE = "de_assist.analytics.recipes"
#: Row limit every recipe passes to its queries: recipe inputs must be complete, and the
#: executor refuses more than this (a truncated input fails the run).
INPUT_LIMIT = 50_000
SCHEDULES = ("daily", "weekly")
MART_SCHEMA = "analytics"

_IDENT = re.compile(r"^[a-z][a-z0-9_]*$")


class RecipeError(Exception):
    """A recipe could not be declared, parametrised or run."""


class UnknownRecipe(RecipeError):
    pass


class RecipeParamsError(RecipeError):
    pass


class RecipeOutputError(RecipeError):
    """The recipe function returned rows that do not match its declared columns or key."""


class RecipeParams(BaseModel):
    """Base of every recipe's params: every field has a default, unknown names are refused.

    ``as_of`` asks the question about the past: it is passed to every input query, which then
    reads history up to that time, and time-based recipes measure against it instead of the time
    the inputs were read.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    as_of: datetime | None = None

    @field_validator("as_of")
    @classmethod
    def _utc(cls, v: datetime | None) -> datetime | None:
        if v is None:
            return None
        return v.replace(tzinfo=UTC) if v.tzinfo is None else v.astimezone(UTC)

    def query_params(self, **extra: Any) -> dict[str, Any]:
        """Params for an input query: ``extra`` without ``None`` values, ``as_of`` and the limit.

        Values are JSON-safe (datetimes as ISO strings) because they are stored in
        ``assist.recipe_run.inputs`` and hashed into the fingerprint.
        """
        out = {k: v for k, v in extra.items() if v is not None}
        if self.as_of is not None:
            out["as_of"] = self.as_of.isoformat()
        out["limit"] = INPUT_LIMIT
        return {k: _json_value(v) for k, v in out.items()}


def _json_value(v: Any) -> Any:
    return v.isoformat() if isinstance(v, datetime) else v


P = TypeVar("P", bound=RecipeParams)
RecipeFn = Callable[[Mapping[str, QueryResult], P], list[dict[str, Any]]]
#: Input params from the recipe params and ``at``, the time the inputs are read for (``as_of``,
#: else the time the run started): recipes whose window is in business time derive it from
#: ``at`` instead of reading the clock.
InputFn = Callable[[P, datetime], Mapping[str, Any]]


@dataclass(frozen=True)
class Recipe:
    """A registered recipe: its public spec plus what the runner needs to call it."""

    spec: RecipeSpec
    fn: Callable[[Mapping[str, QueryResult], Any], list[dict[str, Any]]]
    params_model: type[RecipeParams]
    inputs: Mapping[str, tuple[str, Callable[[Any, datetime], Mapping[str, Any]]]]
    """Input name -> (query name, (params, at) -> query params)."""
    time_sensitive: bool = False
    """The output depends on when the inputs were read (``freshness_sla`` measures lag against
    it), so the fingerprint also holds the hour they were read in: reuse stays within that hour."""

    @property
    def name(self) -> str:
        return self.spec.name

    def parse_params(self, params: Mapping[str, Any] | RecipeParams | None) -> RecipeParams:
        if isinstance(params, self.params_model):
            return params
        raw = params.model_dump() if isinstance(params, RecipeParams) else dict(params or {})
        try:
            return self.params_model.model_validate(raw)
        except ValidationError as e:
            raise RecipeParamsError(f"{self.name}: invalid params: {e}") from e

    def input_params(
        self, params: RecipeParams, at: datetime
    ) -> dict[str, tuple[str, dict[str, Any]]]:
        """Input name -> (query name, query params) for these params.

        ``at`` is the time the inputs are read for: ``params.as_of`` when set (it wins over the
        argument), else the time the run started (the runner passes its clock).
        """
        ref = params.as_of if params.as_of is not None else at
        return {n: (q, dict(fn(params, ref))) for n, (q, fn) in self.inputs.items()}

    def compute(
        self, inputs: Mapping[str, QueryResult], params: RecipeParams
    ) -> list[dict[str, Any]]:
        """Call the function and check its rows against the declared columns and key."""
        missing = set(self.inputs) - set(inputs)
        if missing:
            raise RecipeError(f"{self.name}: missing inputs {sorted(missing)}")
        rows = self.fn(inputs, params)
        check_rows(self.spec, rows)
        return rows


def check_rows(spec: RecipeSpec, rows: Sequence[Mapping[str, Any]]) -> None:
    """Every row has exactly the declared columns; key values are present and unique.

    Checked before anything is written, so a wrong recipe fails with a clear message instead of
    a database error halfway through the insert.
    """
    want = set(spec.columns)
    seen: set[tuple[Any, ...]] = set()
    for i, row in enumerate(rows):
        if not isinstance(row, Mapping):
            raise RecipeOutputError(f"{spec.name}: row {i} is not a mapping")
        got = set(row)
        if got != want:
            extra, lacking = sorted(got - want), sorted(want - got)
            raise RecipeOutputError(
                f"{spec.name}: row {i} keys differ from the columns"
                f" (unexpected {extra}, missing {lacking})"
            )
        k = tuple(row[c] for c in spec.key)
        if any(v is None for v in k):
            raise RecipeOutputError(f"{spec.name}: row {i} has a null key {k}")
        if k in seen:
            raise RecipeOutputError(f"{spec.name}: duplicate key {k}")
        seen.add(k)


_REGISTRY: dict[str, Recipe] = {}
_loaded = False


def recipe(
    *,
    name: str,
    version: str,
    mart: str,
    inputs: Mapping[str, tuple[str, InputFn[P]]],
    key: Sequence[str],
    columns: Sequence[str],
    description: str,
    schedule: str | None = None,
    params: type[P] | None = None,
    time_sensitive: bool = False,
) -> Callable[[RecipeFn[P]], RecipeFn[P]]:
    """Register a recipe function; returns the function unchanged.

    ``params`` defaults to the annotation of the function's ``params`` argument. Declaration
    errors (bad names, key outside the columns, a params field without a default) raise
    :class:`RecipeError` at import time, so a broken recipe never reaches a run.
    """

    def register(fn: RecipeFn[P]) -> RecipeFn[P]:
        model = params if params is not None else _params_annotation(fn)
        spec = _validate(
            name=name,
            version=version,
            mart=mart,
            inputs=inputs,
            key=tuple(key),
            columns=tuple(columns),
            description=description,
            schedule=schedule,
            model=model,
        )
        existing = _REGISTRY.get(name)
        if existing is not None and _origin(existing.fn) != _origin(fn):
            raise RecipeError(f"recipe {name!r} is already registered by {_origin(existing.fn)}")
        _REGISTRY[name] = Recipe(
            spec=spec,
            fn=fn,
            params_model=model,
            inputs=dict(inputs),
            time_sensitive=time_sensitive,
        )
        return fn

    return register


def _origin(fn: Callable[..., Any]) -> str:
    return f"{fn.__module__}.{fn.__qualname__}"


def _params_annotation(fn: Callable[..., Any]) -> type[RecipeParams]:
    try:
        hint = typing.get_type_hints(fn).get("params")
    except Exception as e:  # unresolvable annotations
        raise RecipeError(f"{_origin(fn)}: cannot read the params annotation: {e}") from e
    if not (isinstance(hint, type) and issubclass(hint, RecipeParams)):
        raise RecipeError(f"{_origin(fn)}: annotate params with a RecipeParams subclass")
    return hint


def _validate(
    *,
    name: str,
    version: str,
    mart: str,
    inputs: Mapping[str, tuple[str, Callable[[Any, datetime], Mapping[str, Any]]]],
    key: tuple[str, ...],
    columns: tuple[str, ...],
    description: str,
    schedule: str | None,
    model: type[RecipeParams],
) -> RecipeSpec:
    def fail(msg: str) -> RecipeError:
        return RecipeError(f"recipe {name!r}: {msg}")

    if not _IDENT.match(name):
        raise fail("name must be lower_snake_case")
    if not version:
        raise fail("version is empty")
    if not description.strip():
        raise fail("description is empty")
    schema, _, table = mart.partition(".")
    if schema != MART_SCHEMA or not _IDENT.match(table):
        raise fail(f"mart must be {MART_SCHEMA}.<table>: {mart!r}")
    if not inputs:
        raise fail("needs at least one input")
    for input_name, value in inputs.items():
        if not (isinstance(value, tuple) and len(value) == 2 and callable(value[1])):
            raise fail(f"input {input_name!r} must be (query_name, params_fn)")
    if not columns or len(set(columns)) != len(columns):
        raise fail("columns must be non-empty and unique")
    bad = [c for c in columns if not _IDENT.match(c)]
    if bad:
        raise fail(f"bad column names {bad}")
    if not key or not set(key) <= set(columns):
        raise fail(f"key {list(key)} must be a non-empty subset of the columns")
    if schedule is not None and schedule not in SCHEDULES:
        raise fail(f"schedule must be one of {SCHEDULES} or None: {schedule!r}")
    if not issubclass(model, RecipeParams):
        raise fail("params must subclass RecipeParams")
    required = [n for n, f in model.model_fields.items() if f.is_required()]
    if required:
        raise fail(f"params fields need defaults: {required}")
    return RecipeSpec(
        name=name,
        version=version,
        description=description,
        mart=mart,
        inputs=tuple(q for q, _ in inputs.values()),
        key=key,
        columns=columns,
        params_schema=model.model_json_schema(),
        schedule=schedule,
    )


def _load() -> None:
    global _loaded
    if not _loaded:
        importlib.import_module(RECIPES_PACKAGE)
        _loaded = True


def registry() -> dict[str, Recipe]:
    """Every registered recipe by name, sorted by name."""
    _load()
    return {n: _REGISTRY[n] for n in sorted(_REGISTRY)}


def get(name: str) -> Recipe:
    _load()
    try:
        return _REGISTRY[name]
    except KeyError:
        raise UnknownRecipe(f"unknown recipe {name!r}") from None


def specs() -> list[RecipeSpec]:
    """The recipe catalog (what the planner, the API and the CLI list)."""
    return [r.spec for r in registry().values()]


def unregister(name: str) -> None:
    """Remove a recipe (tests that register throwaway recipes clean up with this)."""
    _REGISTRY.pop(name, None)


# --- hashing ----------------------------------------------------------------------------------


def canonical_json(value: Any) -> str:
    """Stable JSON: sorted keys, no spaces, non-JSON values as strings."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def sha256_json(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def params_json(params: RecipeParams) -> dict[str, Any]:
    """Params as stored and hashed: every field, defaults included, JSON-safe."""
    return params.model_dump(mode="json")


def params_hash(params: RecipeParams) -> str:
    return sha256_json(params_json(params))
