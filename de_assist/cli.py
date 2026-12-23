"""``de-assist``: index the docs, ask questions, run queries and recipes (docs/assist/SPEC.md §12).

::

    de-assist index                         # the corpus into Qdrant (changed files only)
    de-assist ask "How reliable was P1 this week?"
    de-assist queries run run_list --param pipeline_id=e1_p1_core_banking --param days=30
    de-assist recipe run run_reliability_daily --param days=14
    de-assist recipe run --scheduled        # what the e1_analytics_daily DAG runs
    de-assist analyses list --since 2026-12-18
    de-assist recipes prune --older-than-days 90 --execute
    de-assist db grant-writer --role assist_writer --password-env ASSIST_WRITER_PASSWORD --execute
    ASSIST_FREE_SQL=true de-assist sql ask "How many runs did each pipeline have, by status?"
    ASSIST_FREE_SQL=true de-assist sql eval          # accuracy of the SQL model (golden set)

Settings come from the environment (``de_assist.settings``): ``ASSIST_PROFILE``,
``ASSIST_CONFIG``, ``ASSIST_DSN`` (writes ``assist.*`` and ``analytics.*``), ``INSPECT_DSN``
(read-only reads), ``QDRANT_URL`` and the provider keys. ``--profile``, ``--config`` and
``--qdrant-path`` override them for one call.

Exit statuses follow the repo (``de_core.cli_support``): 0 done (an answer that is ``partial``,
``no_answer`` or ``flagged`` is still a done command: the status says what to read); 4 failure
(an ``error`` analysis, a failed recipe or indexed file, a degraded ``health``, a configuration
error, anything unexpected); 64 a usage error (bad option or ``--param``, unknown query, recipe
or analysis id, no DSN). ``DE_DEBUG=1`` prints tracebacks.

Heavy imports (LlamaIndex, LangGraph, Qdrant) happen inside the commands, so ``--help`` is quick
and the Airflow callable :func:`scheduled_recipes` needs only the recipes and the query layer.
"""

from __future__ import annotations

import asyncio
import json
import logging
import textwrap
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Literal

import typer

from de_assist import __version__
from de_core.cli_support import ReturnCodeGroup
from de_core.errors import CommandUsageError, ConfigError, ReturnCode

if TYPE_CHECKING:
    from de_assist.analytics.marts import PruneReport
    from de_assist.analytics.runner import ScheduledOutcome
    from de_assist.config import AssistConfig
    from de_assist.data.executor import CatalogQueryRunner
    from de_assist.settings import AssistSettings

log = logging.getLogger(__name__)

app = typer.Typer(
    cls=ReturnCodeGroup,
    help="Assist: cited, timestamped answers about the E1 pipelines and their data",
    no_args_is_help=True,
)
queries_app = typer.Typer(
    help="The named read-only queries: the raw numbers (D)", no_args_is_help=True
)
recipes_app = typer.Typer(help="The analytics recipe catalog (M)", no_args_is_help=True)
recipe_app = typer.Typer(help="Run analytics recipes into their marts", no_args_is_help=True)
analyses_app = typer.Typer(
    help="Stored analyses: every answer with its evidence", no_args_is_help=True
)
db_app = typer.Typer(help="Database setup for the Assist writer role", no_args_is_help=True)
sql_app = typer.Typer(
    help="Model-written SQL (off unless ASSIST_FREE_SQL=true): schema, ask, run, eval",
    no_args_is_help=True,
)
app.add_typer(queries_app, name="queries")
app.add_typer(recipes_app, name="recipes")
app.add_typer(recipe_app, name="recipe")
app.add_typer(analyses_app, name="analyses")
app.add_typer(db_app, name="db")
app.add_typer(sql_app, name="sql")

#: Statuses of an answer that are a finished command (exit 0); ``error`` exits 4.
DONE_STATUSES = frozenset({"answered", "partial", "no_answer", "flagged"})
SQL_OFF = "model-written SQL is off: set ASSIST_FREE_SQL=true (or sql.enabled in the config)"
#: Longest cell printed in a human table (JSON output is never cut).
CELL_CHARS = 40
MISSING = "-"


# --------------------------------------------------------------------------- options
@dataclass(frozen=True)
class Options:
    """The root options, kept on the click context for every command."""

    profile: str | None = None
    config: Path | None = None
    qdrant_path: Path | None = None

    def settings(self) -> AssistSettings:
        from de_assist.settings import AssistSettings

        try:
            s = AssistSettings.from_env()
        except ValueError as exc:  # ASSIST_PROFILE holds an unknown name
            raise ConfigError(str(exc)) from exc
        if self.profile:
            s = replace(s, profile=self.profile)
        if self.config:
            s = replace(s, config_path=self.config)
        return s

    def assist_config(self, settings: AssistSettings) -> AssistConfig:
        """The config of the chosen profile; ``--qdrant-path`` switches Qdrant to local mode on
        disk, so an offline ``index`` and a later ``ask`` share one index without a server."""
        from de_assist.config import ConfigError as AssistConfigError
        from de_assist.config import load_config

        try:
            cfg = load_config(settings=settings)
        except AssistConfigError as exc:
            raise ConfigError(str(exc)) from exc
        if self.qdrant_path is not None:
            q = cfg.qdrant.model_copy(
                update={"location": "path", "path": str(self.qdrant_path.expanduser())}
            )
            cfg = cfg.model_copy(update={"qdrant": q})
        return cfg


def _options(ctx: typer.Context) -> Options:
    root = ctx.find_root()
    return root.obj if isinstance(root.obj, Options) else Options()


@app.callback()
def main(
    ctx: typer.Context,
    profile: Annotated[
        str | None,
        typer.Option(help="config profile: default or offline (default: ASSIST_PROFILE)"),
    ] = None,
    config: Annotated[
        Path | None,
        typer.Option(help="assist config file (default: ASSIST_CONFIG, else configs/assist.yaml)"),
    ] = None,
    qdrant_path: Annotated[
        Path | None,
        typer.Option(
            help="keep the document index on disk here (Qdrant local mode), whatever the "
            "profile says: lets an offline index and later questions share it"
        ),
    ] = None,
) -> None:
    """Assist: cited, timestamped answers about the E1 pipelines and their data."""
    from de_assist.settings import PROFILES

    if profile is not None and profile not in PROFILES:
        raise typer.BadParameter(f"must be one of {', '.join(PROFILES)}", param_hint="--profile")
    ctx.obj = Options(profile=profile, config=config, qdrant_path=qdrant_path)


@contextmanager
def _usage_errors() -> Iterator[None]:
    """Caller mistakes become usage errors (exit 64), config problems exit 4 with one line."""
    from de_assist.analytics.recipe import RecipeParamsError, UnknownRecipe
    from de_assist.data.errors import QueryParamsError, UnknownQuery
    from de_assist.providers._common import ProviderConfigError
    from de_assist.sql.errors import SqlRejected, SqlUnavailable
    from de_core.inspect.errors import BadRequest, NotFound

    try:
        yield
    except (UnknownQuery, QueryParamsError, UnknownRecipe, RecipeParamsError) as exc:
        raise CommandUsageError(str(exc)) from exc
    except SqlRejected as exc:
        raise CommandUsageError(f"rejected: {exc}") from exc
    except SqlUnavailable as exc:
        raise CommandUsageError(str(exc)) from exc
    except (NotFound, BadRequest) as exc:
        raise CommandUsageError(str(exc)) from exc
    except ProviderConfigError as exc:
        raise ConfigError(str(exc)) from exc


def _query_runner() -> CatalogQueryRunner:
    from de_assist.data.executor import CatalogQueryRunner

    try:
        return CatalogQueryRunner.from_env()
    except ValueError as exc:
        raise CommandUsageError(
            "set INSPECT_DSN (or E1BANK_DSN): the database the queries read"
        ) from exc


def _write_dsn(settings: AssistSettings) -> str:
    if not settings.write_dsn:
        raise CommandUsageError(
            "set ASSIST_DSN (or E1BANK_DSN): the role that writes assist.* and analytics.*"
        )
    return settings.write_dsn


# --------------------------------------------------------------------------- parsing
def parse_params(pairs: Sequence[str]) -> dict[str, Any]:
    """``--param k=v`` pairs as a dict. A value is JSON when it parses (``30`` -> 30, ``true``,
    ``null``, ``[1,2]``, ``"P1"``), else the text as given (``2026-12-18``, ``e1_p1_core_banking``).
    """
    out: dict[str, Any] = {}
    for pair in pairs:
        key, sep, raw = pair.partition("=")
        key = key.strip()
        if not sep or not key:
            raise typer.BadParameter(f"{pair!r}: use key=value", param_hint="--param")
        if key in out:
            raise typer.BadParameter(f"{key!r} given twice", param_hint="--param")
        try:
            out[key] = json.loads(raw)
        except json.JSONDecodeError:
            out[key] = raw
    return out


def parse_time(value: str, *, end_of_day: bool = False, option: str = "--as-of") -> datetime:
    """An ISO timestamp (no zone: UTC) or a date. A date is the start of that UTC day, or with
    ``end_of_day`` its last microsecond ("as of 18 Dec" means everything written that day)."""
    text = value.strip()
    try:
        if len(text) == 10:
            d = date.fromisoformat(text)
            at = datetime.combine(d, time.min, tzinfo=UTC)
            return at + timedelta(days=1, microseconds=-1) if end_of_day else at
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise typer.BadParameter(
            f"{value!r}: use a date (2026-12-18) or a timestamp (2026-12-18T09:00:00Z)",
            param_hint=option,
        ) from None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def answer_exit_code(status: str) -> int:
    """0 for a finished answer whatever it says, 4 (failure) for an ``error`` analysis."""
    return 0 if status in DONE_STATUSES else int(ReturnCode.FAILURE)


# --------------------------------------------------------------------------- output
def _json(value: Any) -> None:
    from de_assist.answer.trace import jsonify

    typer.echo(json.dumps(jsonify(value), indent=2, ensure_ascii=False))


def _cell(value: Any, width: int = CELL_CHARS) -> str:
    if value is None:
        return MISSING
    if isinstance(value, bool):
        text = "true" if value else "false"
    elif isinstance(value, dict | list):
        text = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    else:
        text = str(value)
    text = " ".join(text.split())
    return text if len(text) <= width else text[: width - 1] + "…"


def table(columns: Sequence[str], rows: Sequence[Sequence[Any]], *, width: int = CELL_CHARS) -> str:
    """A plain text table (``col | col``), every cell cut at ``width`` characters."""
    cells = [[_cell(v, width) for v in row] for row in rows]
    widths = [max([len(c), *(len(r[i]) for r in cells)]) for i, c in enumerate(columns)]

    def line(vals: Sequence[str]) -> str:
        return " | ".join(v.ljust(w) for v, w in zip(vals, widths, strict=True)).rstrip()

    return "\n".join([line(list(columns)), "-+-".join("-" * w for w in widths), *map(line, cells)])


def _stamp(value: Any) -> str:
    return MISSING if value in (None, "") else str(value)


def _run_ids(ids: Sequence[int], shown: int = 8) -> str:
    if not ids:
        return MISSING
    head = ", ".join(str(i) for i in list(ids)[:shown])
    return head + (f" (+{len(ids) - shown} more)" if len(ids) > shown else "")


def _params_text(params: Mapping[str, Any]) -> str:
    return " ".join(f"{k}={_cell(v, 32)}" for k, v in params.items() if v is not None) or "-"


def _field(name: str, value: Any) -> str:
    return f"{name:<15} {value}"


def render_analysis(a: Mapping[str, Any]) -> str:
    """An analysis (``AnalysisRecord.as_dict()``) for people: status, the answer, each source
    with its label and time stamps, the checks that failed, the ids to come back to it."""
    out = [
        _field("status", a["status"]),
        _field("question", a["question"]),
    ]
    if a.get("standalone_question") and a["standalone_question"] != a["question"]:
        out.append(_field("standalone", a["standalone_question"]))
    out += [
        _field("asked as of", a.get("requested_as_of") or "now"),
        _field("analysed at", _stamp(a.get("analysed_at"))),
        _field(
            "data as of",
            f"{_stamp(a.get('data_as_of_min'))} .. {_stamp(a.get('data_as_of_max'))}",
        ),
        _field("business as of", _stamp(a.get("business_as_of_max"))),
        "",
        "Answer",
    ]
    answer = a.get("answer") or {}
    text = answer.get("text") or a.get("error") or MISSING
    for para in str(text).splitlines() or [MISSING]:
        out += textwrap.wrap(para, 96, initial_indent="  ", subsequent_indent="  ") or [""]
    flagged = [c for c in answer.get("claims") or [] if c.get("issues")]
    if flagged:
        out += ["", "Flagged claims (a figure the cited evidence does not hold)"]
        for c in flagged:
            labels = ",".join(c.get("sources") or [])
            out.append(f"  ! {c['text']} [{labels}] {', '.join(c['issues'])}")
    sources = a.get("sources") or []
    out += ["", f"Sources ({len(sources)})"]
    for s in sources:
        out += _render_source(s)
    if not sources:
        out.append(f"  {MISSING}")
    checks = a.get("checks") or {}
    problems = [*(checks.get("plan_problems") or [])]
    problems += [
        f"skipped {x['kind']} {x['name']}: {x['reason']}" for x in checks.get("skipped_steps") or []
    ]
    problems += [f"error in {x['node']}: {x['error']}" for x in checks.get("step_errors") or []]
    if problems:
        out += ["", "Notes"] + [f"  - {p}" for p in problems]
    cost = a.get("cost_usd") or 0.0
    out += [
        "",
        _field("analysis", a["analysis_id"]),
        _field("conversation", a.get("conversation_id") or MISSING),
        _field(
            "model",
            f"{a.get('model') or MISSING} · {a.get('latency_ms') or 0} ms · tokens "
            f"{a.get('tokens_in') or 0}/{a.get('tokens_out') or 0} · ${cost:.6f}",
        ),
    ]
    if a.get("rerun_of"):
        out.append(_field("re-run of", a["rerun_of"]))
    if a.get("reruns"):
        out.append(_field("re-runs", ", ".join(a["reruns"])))
    return "\n".join(out)


def _render_source(s: Mapping[str, Any]) -> list[str]:
    label, kind = s["label"], s["kind"]
    if kind == "doc":
        section = f"  section: {s['section']}" if s.get("section") else ""
        version = (s.get("doc_version") or "")[:12] or MISSING
        commit = (s.get("commit_sha") or "")[:12] or MISSING
        return [
            f"  [{label}] doc {s.get('doc_key') or s['name']}{section}",
            f"       version {version} · commit {commit} · indexed {_stamp(s.get('analysed_at'))}",
        ]
    params = {k: v for k, v in (s.get("params") or {}).items()}
    generated = s["name"] == "free_sql" and isinstance(params.get("sql"), str)
    sql_text = params.pop("sql", None) if generated else None
    if generated:
        params.pop("question", None)
    head = f"  [{label}] {kind} {s['name']}  {_params_text(params)}"
    if generated:
        head += "  (model-written SQL)"
    rows = s.get("row_count")
    detail = f"{MISSING if rows is None else rows} rows" + (
        " (truncated)" if s.get("truncated") else ""
    )
    if kind == "mart" and s.get("recipe_run_id") is not None:
        detail = f"recipe run {s['recipe_run_id']} · " + detail
    out = [
        head,
        f"       {detail} · analysed {_stamp(s.get('analysed_at'))}"
        f" · data as of {_stamp(s.get('data_as_of'))}"
        f" · business as of {_stamp(s.get('business_as_of'))}",
        f"       runs {_run_ids(s.get('run_ids') or [])}",
    ]
    if sql_text:
        out += [f"       | {line}" for line in str(sql_text).splitlines()]
    return out


def _as_of_lines(as_of: Mapping[str, Any]) -> list[str]:
    return [
        _field("analysed_at", _stamp(as_of.get("analysed_at"))),
        _field("data_as_of", _stamp(as_of.get("data_as_of"))),
        _field("business_as_of", _stamp(as_of.get("business_as_of"))),
        _field("run_ids", _run_ids(as_of.get("run_ids") or [])),
    ]


# --------------------------------------------------------------------------- index
def repo_root(settings: AssistSettings) -> Path:
    """The repo the corpus globs are relative to: the one holding the config file, else the
    nearest folder with ``pyproject.toml`` (as ``de_assist.retrieval.search`` decides)."""
    root = settings.config_path.resolve().parent.parent
    if (root / "pyproject.toml").exists():
        return root
    from de_core.pipeline.sqlfiles import find_repo_root

    return find_repo_root()


async def _close_index(index: Any) -> None:
    """Close the Qdrant client: local mode on disk keeps a lock until it is closed."""
    client = getattr(getattr(index, "store", None), "client", None)
    close = getattr(client, "close", None)
    if close is not None:
        await close()


@app.command()
def index(
    ctx: typer.Context,
    paths: Annotated[
        list[str] | None,
        typer.Argument(help="files or folders to index (default: the whole corpus)"),
    ] = None,
    rebuild: Annotated[
        bool, typer.Option(help="index everything into a new collection, then switch to it")
    ] = False,
    dry_run: Annotated[
        bool, typer.Option(help="list the corpus files; embed and write nothing")
    ] = False,
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """Index the docs corpus (configs/assist.yaml corpus globs) into Qdrant.

    Unchanged files are skipped (content hash); a full run also retires documents whose file
    left the corpus. Exit 4 when a file failed (the others are still indexed).
    """
    opts = _options(ctx)
    settings = opts.settings()
    cfg = opts.assist_config(settings)
    root = repo_root(settings)
    if dry_run:
        _index_dry_run(cfg, root, paths, as_json)
        return

    async def go() -> dict[str, Any]:
        from de_assist.retrieval.search import build_doc_index

        idx = build_doc_index(cfg, settings, repo_root=root)
        try:
            report = await idx.index(paths or None, rebuild=rebuild)
        finally:
            await _close_index(idx)
        return report.as_dict()

    with _usage_errors():
        result = asyncio.run(go())
    if as_json:
        _json(result)
    else:
        typer.echo(
            f"{result['collection']}: {result['files_indexed']} indexed, "
            f"{result['files_unchanged']} unchanged, {result['files_removed']} removed, "
            f"{result['files_failed']} failed; {result['chunks']} chunks written"
            + (" (rebuilt)" if result["rebuilt"] else "")
        )
        for f in result["files"]:
            if f["outcome"] in ("indexed", "failed", "removed"):
                extra = f" {f['error']}" if f.get("error") else f" ({f['chunks']} chunks)"
                typer.echo(f"  {f['outcome']:<9} {f['doc_key']}{extra}")
        typer.echo(f"commit {result['commit_sha'] or MISSING}")
    if result["files_failed"]:
        raise typer.Exit(int(ReturnCode.FAILURE))


def _index_dry_run(cfg: AssistConfig, root: Path, paths: list[str] | None, as_json: bool) -> None:
    from de_assist.ingestion.corpus import discover, resolve_paths

    files = resolve_paths(root, paths, cfg.corpus) if paths else discover(root, cfg.corpus)
    by_kind: dict[str, int] = {}
    for f in files:
        by_kind[f.source_kind] = by_kind.get(f.source_kind, 0) + 1
    result: dict[str, Any] = {
        "dry_run": True,
        "collection": cfg.collection_name,
        "files": [
            {"doc_key": f.doc_key, "source_kind": f.source_kind, "bytes": f.path.stat().st_size}
            for f in files
        ],
        "by_kind": dict(sorted(by_kind.items())),
    }
    if as_json:
        _json(result)
        return
    kinds = ", ".join(f"{k} {n}" for k, n in sorted(by_kind.items())) or "none"
    typer.echo(f"{len(files)} files would be indexed into {result['collection']} ({kinds})")
    for f in files:
        typer.echo(f"  {f.source_kind:<8} {f.doc_key}")
    typer.echo("unchanged files are skipped when the index runs")


# --------------------------------------------------------------------------- ask
@app.command()
def ask(
    ctx: typer.Context,
    question: Annotated[str, typer.Argument(help="the question, in quotes")],
    as_of: Annotated[
        str | None,
        typer.Option(
            "--as-of",
            help="ask about a past time: a timestamp (UTC if no zone) or a date (its end)",
        ),
    ] = None,
    no_recipe_runs: Annotated[
        bool,
        typer.Option(
            "--no-recipe-runs",
            help="cite stored recipe results only; never run a recipe for this answer",
        ),
    ] = False,
    conversation: Annotated[
        str | None,
        typer.Option("--conversation", help="continue this conversation id (a follow-up)"),
    ] = None,
    sql: Annotated[
        bool | None,
        typer.Option(
            "--sql/--no-sql",
            help="allow (or forbid) model-written SQL when no named query fits "
            "(default: on when ASSIST_FREE_SQL / sql.enabled)",
        ),
    ] = None,
    as_json: Annotated[bool, typer.Option("--json", help="print the analysis as JSON")] = False,
) -> None:
    """Answer one question from the pipelines' data and docs; the analysis is stored.

    Prints the status, the answer, every source with its label and analysed_at / data_as_of /
    business_as_of, and the analysis id. Exit 0 for answered, partial, no_answer and flagged;
    4 when the analysis ended in error.
    """
    if not question.strip():
        raise typer.BadParameter("the question is empty", param_hint="QUESTION")
    at = parse_time(as_of, end_of_day=True) if as_of else None
    opts = _options(ctx)
    settings = opts.settings()
    cfg = opts.assist_config(settings)
    if sql and not cfg.sql.enabled:
        raise CommandUsageError(SQL_OFF)
    _write_dsn(settings)
    qr = _query_runner()

    async def go() -> dict[str, Any]:
        from de_assist.graph.workflow import build_assistant

        assistant = build_assistant(cfg, settings, query_runner=qr)
        try:
            record = await assistant.ask(
                question,
                conversation_id=conversation,
                as_of=at,
                allow_recipe_runs=False if no_recipe_runs else None,
                allow_sql=sql,
            )
        finally:
            await _close_index(assistant.doc_index)
        result: dict[str, Any] = record.as_dict()
        return result

    with _usage_errors():
        result = asyncio.run(go())
    if as_json:
        _json(result)
    else:
        typer.echo(render_analysis(result))
    code = answer_exit_code(result["status"])
    if code:
        raise typer.Exit(code)


# --------------------------------------------------------------------------- queries
@queries_app.command("list")
def queries_list(
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """The query catalog: name, grain, columns, tables read."""
    from de_assist.data.catalog import catalog

    specs = catalog()
    if as_json:
        _json(
            {
                "items": [
                    {
                        "name": s.name,
                        "description": s.description,
                        "grain": s.grain,
                        "columns": list(s.columns),
                        "sources": list(s.sources),
                        "params_schema": s.params_schema,
                    }
                    for s in specs
                ]
            }
        )
        return
    typer.echo(
        table(
            ("name", "grain", "reads", "columns"),
            [(s.name, s.grain, ", ".join(s.sources), ", ".join(s.columns)) for s in specs],
            width=48,
        )
    )


def query_json(r: Any) -> dict[str, Any]:
    """A ``QueryResult`` as the API returns it (``POST /queries/{name}/run``)."""
    out = {
        "name": r.name,
        "params": r.params,
        "columns": list(r.columns),
        "rows": [list(row) for row in r.rows],
        "row_count": r.row_count,
        "truncated": r.truncated,
        "as_of": _as_of_json(r.as_of),
        "sql_sha256": r.sql_sha256,
        "missing_sources": list(r.missing_sources),
    }
    if getattr(r, "generated_sql", None) is not None:
        out["generated_sql"] = r.generated_sql
    return out


def mart_json(r: Any) -> dict[str, Any]:
    """A ``MartResult`` as the API returns it (``POST /recipes/{name}/run``)."""
    return {
        "recipe": r.recipe,
        "version": r.version,
        "params": r.params,
        "recipe_run_id": r.recipe_run_id,
        "reused": r.reused,
        "mart": r.mart,
        "columns": list(r.columns),
        "rows": [list(row) for row in r.rows],
        "row_count": r.row_count,
        "truncated": r.truncated,
        "as_of": _as_of_json(r.as_of),
    }


def _as_of_json(a: Any) -> dict[str, Any]:
    return {
        "analysed_at": a.analysed_at,
        "data_as_of": a.data_as_of,
        "business_as_of": a.business_as_of,
        "run_ids": list(a.run_ids),
    }


@queries_app.command("run")
def queries_run(
    name: Annotated[str, typer.Argument(help="query name (de-assist queries list)")],
    param: Annotated[
        list[str] | None,
        typer.Option("--param", "-p", help="key=value, repeatable; the value is JSON if it parses"),
    ] = None,
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """Run one named query read-only and print its rows: the raw numbers, no model involved."""
    from de_assist.answer.trace import jsonify

    params = parse_params(param or [])
    qr = _query_runner()
    with _usage_errors():
        result = jsonify(query_json(qr.run(name, params)))
    if as_json:
        _json(result)
        return
    more = " (truncated: raise --param limit=N)" if result["truncated"] else ""
    lines = [
        f"{result['name']}: {result['row_count']} rows{more}",
        _field("params", _params_text(result["params"])),
        *_as_of_lines(result["as_of"]),
    ]
    if result["missing_sources"]:
        lines.append(_field("not deployed", ", ".join(result["missing_sources"])))
    typer.echo("\n".join(lines))
    typer.echo("")
    typer.echo(table(result["columns"], result["rows"]))


# --------------------------------------------------------------------------- recipes
@recipes_app.command("list")
def recipes_list(
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """The recipe catalog: name, version, schedule, mart, inputs."""
    from de_assist.analytics.recipe import specs

    items = specs()
    if as_json:
        _json({"items": items})
        return
    typer.echo(
        table(
            ("name", "version", "schedule", "mart", "inputs", "description"),
            [
                (
                    s.name,
                    s.version,
                    s.schedule or "on demand",
                    s.mart,
                    ", ".join(s.inputs),
                    s.description,
                )
                for s in items
            ],
            width=60,
        )
    )


@recipes_app.command("prune")
def recipes_prune(
    ctx: typer.Context,
    older_than_days: Annotated[
        int,
        typer.Option(min=1, help="prune runs that started more than this many days ago"),
    ] = 90,
    execute: Annotated[
        bool, typer.Option("--execute", help="delete; without it, only report (a dry run)")
    ] = False,
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """Delete old recipe runs and their mart rows: those no analysis cites and that are not the
    latest result of their recipe and params. A dry run unless --execute."""
    report = prune_runs_now(_write_dsn(_options(ctx).settings()), older_than_days, execute)
    if as_json:
        _json(report)
        return
    verb = "deleted" if report.execute else "would delete (dry run, add --execute)"
    typer.echo(
        f"runs started before {report.cutoff.isoformat()}: {verb} {report.runs} recipe runs,"
        f" {report.mart_rows} mart rows"
    )
    if report.recipes:
        typer.echo("")
        typer.echo(
            table(
                ("recipe", "runs", "failed", "mart_rows"),
                [(n, r.runs, r.failed, r.mart_rows) for n, r in report.recipes.items()],
            )
        )


def prune_runs_now(write_dsn: str, older_than_days: int, execute: bool) -> PruneReport:
    """``marts.prune_runs`` over ``write_dsn`` with the cutoff measured from now; commits when
    ``execute``. Returns the :class:`~de_assist.analytics.marts.PruneReport`."""
    from de_assist.analytics import marts
    from de_assist.analytics.runner import _connect

    with _connect(write_dsn) as conn:
        report = marts.prune_runs(
            conn, older_than=timedelta(days=older_than_days), now=datetime.now(UTC), execute=execute
        )
        if execute:
            conn.commit()
        else:
            conn.rollback()
    log.info(
        "prune recipe runs before %s: %s runs, %s mart rows (%s)",
        report.cutoff.isoformat(),
        report.runs,
        report.mart_rows,
        "deleted" if execute else "dry run",
    )
    return report


def prune_recipe_runs(older_than_days: int = 90, execute: bool = True) -> int:
    """Task callable of ``e1_analytics_daily`` after the scheduled recipes: prune old runs.

    Returns 0 (done, also when nothing was old enough); a database error raises, so Airflow
    retries. Writes through ``ASSIST_DSN`` (else ``E1BANK_DSN``), which needs DELETE on
    ``assist.recipe_run`` (``de-assist db grant-writer`` gives it).
    """
    from de_assist.settings import AssistSettings

    settings = AssistSettings.from_env()
    if not settings.write_dsn:
        raise ValueError("set ASSIST_DSN (or E1BANK_DSN) to prune recipe runs")
    prune_runs_now(settings.write_dsn, int(older_than_days), bool(execute))
    return int(ReturnCode.SUCCESS)


@recipe_app.command("run")
def recipe_run(
    ctx: typer.Context,
    name: Annotated[str | None, typer.Argument(help="recipe name (de-assist recipes list)")] = None,
    param: Annotated[
        list[str] | None,
        typer.Option("--param", "-p", help="key=value, repeatable; the value is JSON if it parses"),
    ] = None,
    no_reuse: Annotated[
        bool,
        typer.Option("--no-reuse", help="compute again even when the inputs have not changed"),
    ] = False,
    scheduled: Annotated[
        bool,
        typer.Option(
            "--scheduled", help="run every scheduled recipe that is due, with default params"
        ),
    ] = False,
    triggered_by: Annotated[
        str,
        typer.Option(help="recorded on the recipe runs with --scheduled: cli or airflow"),
    ] = "cli",
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """Run one recipe (or reuse its stored result when the inputs are unchanged), or with
    --scheduled every recipe that is due. Exit 4 when a recipe failed."""
    if scheduled and (name or param or no_reuse):
        raise typer.BadParameter("--scheduled takes no recipe name, --param or --no-reuse")
    if not scheduled and not name:
        raise typer.BadParameter("give a recipe name, or --scheduled", param_hint="NAME")
    if triggered_by not in ("cli", "airflow"):
        raise typer.BadParameter("must be cli or airflow", param_hint="--triggered-by")
    settings = _options(ctx).settings()
    write_dsn = _write_dsn(settings)
    qr = _query_runner()
    if scheduled:
        outcomes = run_scheduled_recipes(
            qr, write_dsn, "airflow" if triggered_by == "airflow" else "cli"
        )
        _print_outcomes(outcomes, as_json)
        if any(o.status == "failed" for o in outcomes):
            raise typer.Exit(int(ReturnCode.FAILURE))
        return
    assert name is not None
    from de_assist.analytics.runner import run_recipe
    from de_assist.answer.trace import jsonify

    params = parse_params(param or [])
    with _usage_errors():
        res = run_recipe(
            name,
            params,
            query_runner=qr,
            write_dsn=write_dsn,
            triggered_by="cli",
            reuse=not no_reuse,
        )
    result = jsonify(mart_json(res))
    if as_json:
        _json(result)
        return
    more = f" (showing {len(result['rows'])})" if result["truncated"] else ""
    lines = [
        f"{result['recipe']} v{result['version']}: recipe run {result['recipe_run_id']}"
        f" ({'reused, inputs unchanged' if result['reused'] else 'computed'}),"
        f" {result['row_count']} rows in {result['mart']}{more}",
        _field("params", _params_text(result["params"])),
        *_as_of_lines(result["as_of"]),
    ]
    typer.echo("\n".join(lines))
    typer.echo("")
    typer.echo(table(result["columns"], result["rows"]))


def run_scheduled_recipes(
    query_runner: Any, write_dsn: str, triggered_by: Literal["airflow", "cli"]
) -> list[ScheduledOutcome]:
    """Every due scheduled recipe, run or reused (``runner.run_scheduled``), each outcome logged."""
    from de_assist.analytics.runner import run_scheduled

    outcomes = run_scheduled(
        query_runner=query_runner, write_dsn=write_dsn, triggered_by=triggered_by
    )
    for o in outcomes:
        log.info("recipe %s: %s (run %s) %s", o.recipe, o.status, o.recipe_run_id, o.error or "")
    return outcomes


def _print_outcomes(outcomes: Sequence[ScheduledOutcome], as_json: bool) -> None:
    if as_json:
        _json({"outcomes": list(outcomes)})
        return
    typer.echo(
        table(
            ("recipe", "outcome", "recipe_run_id", "error"),
            [(o.recipe, o.status, o.recipe_run_id, o.error) for o in outcomes],
            width=80,
        )
    )


def scheduled_recipes(triggered_by: str = "airflow") -> int:
    """Task callable of the ``e1_analytics_daily`` DAG: ``de-assist recipe run --scheduled``.

    Returns 0 when every due recipe ran or was reused, 4 when one failed: the registry raises on
    4, so Airflow retries the task, and the recipes that succeeded are no longer due, so a retry
    runs only the failed ones. Reads through ``INSPECT_DSN``, writes through ``ASSIST_DSN``
    (both fall back to ``E1BANK_DSN``, which the Airflow containers have).
    """
    from de_assist.data.executor import CatalogQueryRunner
    from de_assist.settings import AssistSettings

    settings = AssistSettings.from_env()
    if not settings.write_dsn:
        raise ValueError("set ASSIST_DSN (or E1BANK_DSN) for the recipe runs")
    by: Literal["airflow", "cli"] = "cli" if triggered_by == "cli" else "airflow"
    outcomes = run_scheduled_recipes(CatalogQueryRunner.from_env(), settings.write_dsn, by)
    failed = [o for o in outcomes if o.status == "failed"]
    for o in failed:
        log.error("scheduled recipe %s failed: %s", o.recipe, o.error)
    return int(ReturnCode.FAILURE) if failed else int(ReturnCode.SUCCESS)


# --------------------------------------------------------------------------- analyses
def _store(settings: AssistSettings) -> Any:
    from de_assist.db.store import AnalysisStore

    return AnalysisStore(_write_dsn(settings))


@analyses_app.command("list")
def analyses_list(
    ctx: typer.Context,
    since: Annotated[
        str | None,
        typer.Option(help="analysed at or after: a timestamp, or a date (from its start)"),
    ] = None,
    until: Annotated[
        str | None,
        typer.Option(help="analysed at or before: a timestamp, or a date (to its end)"),
    ] = None,
    status: Annotated[
        str | None,
        typer.Option(help="answered, partial, no_answer, flagged or error"),
    ] = None,
    run_id: Annotated[
        int | None, typer.Option("--run-id", help="analyses citing this ctl.run id")
    ] = None,
    pipeline: Annotated[
        str | None,
        typer.Option(help="analyses that read this pipeline id, or whose question names it"),
    ] = None,
    search: Annotated[str | None, typer.Option(help="text in the question")] = None,
    page: Annotated[int, typer.Option(min=1)] = 1,
    page_size: Annotated[int, typer.Option(min=1, max=200)] = 50,
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """Stored analyses, newest first."""
    from de_assist.db.store import AnalysisFilters

    start = parse_time(since, option="--since") if since else None
    end = None
    if until:
        end = parse_time(until, end_of_day=True, option="--until") + timedelta(microseconds=1)
    filters = AnalysisFilters(
        q=search,
        status=status,
        pipeline_id=pipeline,
        run_id=run_id,
        analysed_from=start,
        analysed_before=end,
    )
    store = _store(_options(ctx).settings())
    with _usage_errors():
        result = store.list_analyses(filters, page=page, page_size=page_size)
    if as_json:
        _json(result)
        return
    typer.echo(
        table(
            ("analysis_id", "analysed_at", "status", "as_of", "sources", "question"),
            [
                (
                    r["analysis_id"],
                    r["analysed_at"],
                    r["status"],
                    r["requested_as_of"] or "now",
                    r["source_count"],
                    r["question"],
                )
                for r in result["items"]
            ],
            width=60,
        )
    )
    shown = len(result["items"])
    typer.echo(f"{shown} of {result['total']} (page {result['page']})")


@analyses_app.command("show")
def analyses_show(
    ctx: typer.Context,
    analysis_id: Annotated[str, typer.Argument(help="analysis id")],
    as_json: Annotated[
        bool, typer.Option("--json", help="print the analysis with its trace as JSON")
    ] = False,
) -> None:
    """One stored analysis: answer, sources with their time stamps, checks."""
    store = _store(_options(ctx).settings())
    with _usage_errors():
        record = store.get(analysis_id, include_trace=as_json)
    result = record.as_dict(include_trace=as_json)
    if as_json:
        _json(result)
    else:
        typer.echo(render_analysis(result))


# --------------------------------------------------------------------------- db
@db_app.command("grant-writer")
def db_grant_writer(
    role: Annotated[
        str, typer.Option(help="the role ASSIST_DSN connects as (created when missing)")
    ] = "assist_writer",
    password_env: Annotated[
        str | None,
        typer.Option(
            help="environment variable holding the role's password (set on the role; never"
            " printed). Needed when the role does not exist yet"
        ),
    ] = None,
    execute: Annotated[
        bool, typer.Option("--execute", help="apply; without it, print the SQL")
    ] = False,
    dsn: Annotated[
        str | None,
        typer.Option(help="the database owner (the role that runs migrations); default E1BANK_DSN"),
    ] = None,
    owner: Annotated[
        str | None,
        typer.Option(
            help="role whose future tables get the default privileges (default: the DSN's user)"
        ),
    ] = None,
) -> None:
    """Give a role write access to assist.* and analytics.* and nothing else (ops manual 19.1).

    Prints the SQL; with --execute it connects as the owner, creates the LOGIN role when missing
    (password from --password-env), sets the password when given, and applies the grants.
    Idempotent: run it after every migration.
    """
    import os

    from psycopg.conninfo import conninfo_to_dict

    from de_assist.db.grants import GrantError, apply_writer_grants, ident, render

    target = dsn or os.environ.get("E1BANK_DSN") or ""
    password: str | None = None
    if password_env and execute:  # printing needs no password, only its variable's name
        password = os.environ.get(password_env)
        if not password:
            raise CommandUsageError(f"--password-env {password_env}: that variable is not set")
    try:
        ident(role, "role")
        if not execute:
            info = conninfo_to_dict(target) if target else {}
            database = str(info.get("dbname") or "e1bank")
            who = owner or str(info.get("user") or "e1bank")
            if password_env:
                typer.echo(
                    f"-- when {role} does not exist: CREATE ROLE {role} LOGIN PASSWORD"
                    f" <value of ${password_env}>;"
                )
            typer.echo(render(role, database=database, owner=who), nl=False)
            return
        if not target:
            raise CommandUsageError("set E1BANK_DSN or pass --dsn: the database owner connects")
        import psycopg

        with psycopg.connect(target, application_name="de_assist.grants") as conn:
            result = apply_writer_grants(conn, role, password=password, owner=owner)
    except GrantError as exc:
        raise CommandUsageError(str(exc)) from exc
    created = "created, " if result.created else ""
    pw = "password set, " if result.password_set else ""
    typer.echo(
        f"role {result.role}: {created}{pw}granted write on assist and analytics"
        f" in {result.database} (default privileges for tables {result.owner} creates)"
    )


# --------------------------------------------------------------------------- model-written SQL
def _sql_parts(ctx: typer.Context) -> tuple[Any, Any, Any]:
    """(config, runner, writer) for the ``sql`` commands; usage error when the feature is off."""
    from de_assist.retrieval.search import provider_env
    from de_assist.sql.executor import FreeSqlRunner
    from de_assist.sql.generate import build_sql_writer

    opts = _options(ctx)
    settings = opts.settings()
    cfg = opts.assist_config(settings)
    if not cfg.sql.enabled:
        raise CommandUsageError(SQL_OFF)
    runner = FreeSqlRunner(_query_runner(), cfg.sql)
    with _usage_errors():
        writer = build_sql_writer(cfg, env=provider_env(settings))
    return cfg, runner, writer


def _print_result(result: Mapping[str, Any]) -> None:
    more = " (truncated at the limit)" if result["truncated"] else ""
    masked = (result.get("params") or {}).get("masked") or []
    lines = [
        f"{result['row_count']} rows{more}",
        _field("tables", ", ".join((result.get("params") or {}).get("tables") or []) or MISSING),
        _field("masked", ", ".join(masked) or "none"),
        *_as_of_lines(result["as_of"]),
    ]
    typer.echo("\n".join(lines))
    typer.echo("")
    typer.echo(table(result["columns"], result["rows"]))


@sql_app.command("schema")
def sql_schema(
    ctx: typer.Context,
    refresh: Annotated[bool, typer.Option(help="rebuild it from the database")] = False,
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """The schema context the SQL model sees: tables, columns, PII flags, keys, joins."""
    _, runner, _ = _sql_parts(ctx)
    ctx_schema = runner.schema(refresh=refresh)
    if as_json:
        _json(ctx_schema.as_dict())
    else:
        typer.echo(ctx_schema.text())


@sql_app.command("ask")
def sql_ask(
    ctx: typer.Context,
    question: Annotated[str, typer.Argument(help="the question, in quotes")],
    as_of: Annotated[
        str | None,
        typer.Option("--as-of", help="write the query for a past time (timestamp or date)"),
    ] = None,
    run: Annotated[
        bool, typer.Option("--run/--no-run", help="run the query (default) or only check it")
    ] = True,
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """Ask the SQL model for a query, check it and run it (one repair after a rejection or a
    database error). No answer is written and nothing is stored: this shows the SQL step alone.

    Exit 0 when a valid query ran (or, with --no-run, passed the checks) or the model said the
    tables cannot answer; 4 when it was rejected, failed in the database or the model failed.
    """
    from de_assist.sql.generate import write_and_run

    if not question.strip():
        raise typer.BadParameter("the question is empty", param_hint="QUESTION")
    at = parse_time(as_of, end_of_day=True) if as_of else None
    _, runner, writer = _sql_parts(ctx)
    outcome = asyncio.run(
        write_and_run(" ".join(question.split()), writer=writer, runner=runner, as_of=at, run=run)
    )
    out: dict[str, Any] = outcome.as_dict()
    if outcome.result is not None:
        from de_assist.answer.trace import jsonify

        out["result"] = jsonify(query_json(outcome.result))
    if as_json:
        _json(out)
    else:
        for i, attempt in enumerate(outcome.attempts, 1):
            typer.echo(f"attempt {i}: {'valid' if attempt.valid else 'rejected'}")
            for line in (attempt.sql or "(no SQL)").splitlines():
                typer.echo(f"  | {line}")
            if attempt.explanation:
                typer.echo(f"  {attempt.explanation}")
            for problem in attempt.problems:
                typer.echo(f"  ! {problem}")
            if attempt.error:
                typer.echo(f"  ! database: {attempt.error}")
        if "result" in out:
            typer.echo("")
            _print_result(out["result"])
        elif outcome.failure:
            typer.echo(outcome.reason)
    if outcome.failure not in (None, "no_sql"):
        raise typer.Exit(int(ReturnCode.FAILURE))


@sql_app.command("run")
def sql_run(
    ctx: typer.Context,
    sql: Annotated[str, typer.Argument(help="one SELECT, in quotes")],
    as_of: Annotated[
        str | None, typer.Option("--as-of", help="stamp the result for a past time")
    ] = None,
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """Check and run SQL with the same guards as model-written SQL (read-only, allow-list,
    timeout, PII masked). Exit 64 when it is rejected or the database refuses it."""
    import psycopg

    from de_assist.answer.trace import jsonify

    at = parse_time(as_of, end_of_day=True) if as_of else None
    _, runner, _ = _sql_parts(ctx)
    with _usage_errors():
        try:
            result = runner.run(sql, as_of=at)
        except psycopg.OperationalError as exc:
            if not isinstance(exc, psycopg.errors.QueryCanceled):
                raise
            raise CommandUsageError("database: the query took longer than the timeout") from exc
        except psycopg.Error as exc:
            first = (str(exc).strip().splitlines() or [type(exc).__name__])[0]
            raise CommandUsageError(f"database: {type(exc).__name__}: {first}") from exc
    out = jsonify(query_json(result))
    if as_json:
        _json(out)
        return
    for line in str(result.generated_sql or "").splitlines():
        typer.echo(f"| {line}")
    typer.echo("")
    _print_result(out)


@sql_app.command("eval")
def sql_eval(
    ctx: typer.Context,
    golden: Annotated[
        Path | None,
        typer.Option(help="golden YAML (default: tests/assist/sql/golden.yaml in the repo)"),
    ] = None,
    canned: Annotated[
        bool,
        typer.Option(help="run the golden file's canned SQL instead of asking the model"),
    ] = False,
    only: Annotated[
        list[str] | None, typer.Option("--only", help="only this item id (repeatable)")
    ] = None,
    min_accuracy: Annotated[
        float, typer.Option(help="exit 4 when accuracy (percent) is below this")
    ] = 0.0,
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """Accuracy of model-written SQL over the golden set (the Inspector demo database: point
    INSPECT_DSN at it). Asks the configured SQL model each question, runs its query and
    compares the rows (order-insensitive, columns by value, numbers to 2 decimals)."""
    from de_assist.sql.golden import load_golden, run_eval

    opts = _options(ctx)
    settings = opts.settings()
    path = golden or repo_root(settings) / "tests" / "assist" / "sql" / "golden.yaml"
    if not path.is_file():
        raise CommandUsageError(f"no golden file at {path} (pass --golden PATH)")
    try:
        golden_set = load_golden(path)
    except ValueError as exc:
        raise CommandUsageError(str(exc)) from exc
    _, runner, writer = _sql_parts(ctx)
    report = asyncio.run(
        run_eval(golden_set, writer=writer, runner=runner, canned=canned, only=only or ())
    )
    result = report.as_dict()
    if as_json:
        _json(result)
    else:
        typer.echo(
            table(
                ("id", "ok", "attempts", "reason"),
                [(r.id, "yes" if r.ok else "NO", r.attempts, r.reason) for r in report.results],
                width=70,
            )
        )
        typer.echo("")
        typer.echo(
            f"accuracy {result['accuracy_pct']}% ({result['correct']}/{result['total']}) · "
            f"mean attempts {result['mean_attempts']} · model {result['model']}"
            + (" (canned SQL)" if canned else "")
            + f" · tokens {result['usage']['tokens_in']}/{result['usage']['tokens_out']}"
            f" · ${result['usage']['cost_usd']:.4f}"
        )
    if report.accuracy < min_accuracy:
        raise typer.Exit(int(ReturnCode.FAILURE))


# --------------------------------------------------------------------------- health
@app.command()
def health(
    ctx: typer.Context,
    as_json: Annotated[bool, typer.Option("--json", help="print JSON")] = False,
) -> None:
    """Check config, model keys, Qdrant and the index, the read database and the store.

    Exit 0 when every part answers, 4 when one does not.
    """
    opts = _options(ctx)
    settings = opts.settings()
    cfg = opts.assist_config(settings)
    result = asyncio.run(_health(cfg, settings))
    if as_json:
        _json(result)
    else:
        for key in ("status", "version", "profile", "config_hash"):
            typer.echo(_field(key, result[key]))
        for key in ("llm", "embedding", "qdrant", "index"):
            value = result[key]
            text = MISSING if value is None else " ".join(f"{k}={v}" for k, v in value.items())
            typer.echo(_field(key, text))
        for key in ("planner", "read_db", "store"):
            typer.echo(_field(key, result[key]))
        sql_state = result["sql"]
        typer.echo(
            _field(
                "sql", "on " + " ".join(f"{k}={v}" for k, v in sql_state.items() if k != "allow")
            )
            if sql_state["enabled"]
            else _field("sql", "off (ASSIST_FREE_SQL)")
        )
    if result["status"] != "ok":
        raise typer.Exit(int(ReturnCode.FAILURE))


def _key_present(key_env: str | None, provider: str, env: Mapping[str, str]) -> bool:
    return provider == "fake" or not key_env or bool(env.get(key_env))


def _err(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {str(exc).strip().splitlines()[0] if str(exc).strip() else ''}"


async def _health(cfg: AssistConfig, settings: AssistSettings) -> dict[str, Any]:
    from de_assist.retrieval.search import build_qdrant_client, provider_env
    from de_assist.store.qdrant import DocStore

    env = provider_env(settings)
    llm_ok = _key_present(cfg.llm.resolved_key_env, cfg.llm.provider, env)
    emb_ok = _key_present(cfg.embedding.resolved_key_env, cfg.embedding.provider, env)
    out: dict[str, Any] = {
        "status": "ok",
        "version": __version__,
        "profile": cfg.profile,
        "config_path": str(settings.config_path),
        "config_hash": cfg.config_hash(),
        "llm": {"provider": cfg.llm.provider, "model": cfg.llm.model, "configured": llm_ok},
        "planner": "rules" if cfg.planner_model.provider == "fake" else "llm",
        "embedding": {
            "provider": cfg.embedding.provider,
            "model": cfg.embedding.model,
            "configured": emb_ok,
        },
        "sql": {"enabled": cfg.sql.enabled},
    }
    healthy = llm_ok and emb_ok
    if cfg.sql.enabled:
        from de_assist.sql.generate import sql_model_name

        sql_model = cfg.sql_model
        sql_ok = _key_present(sql_model.resolved_key_env, sql_model.provider, env)
        out["sql"].update(
            model=sql_model_name(cfg),
            configured=sql_ok,
            prompt_version=cfg.sql.prompt_version,
            limit=cfg.sql.limit,
            allow=list(cfg.sql.allow),
        )
        healthy = healthy and sql_ok
    client = None
    try:
        client = build_qdrant_client(cfg, settings)
        stats = await DocStore(client, cfg).stats()
        out["qdrant"] = {"status": "ok", "location": cfg.qdrant.location}
        out["index"] = stats
    except Exception as exc:  # health reports, never raises
        healthy = False
        out["qdrant"] = {"status": "error", "location": cfg.qdrant.location, "error": _err(exc)}
        out["index"] = None
    finally:
        if client is not None:
            await client.close()
    out["read_db"] = _ping_read_db()
    out["store"] = _ping_store(settings)
    healthy = healthy and out["read_db"] == "ok" and out["store"] == "ok"
    out["status"] = "ok" if healthy else "degraded"
    return out


def _ping_read_db() -> str:
    import psycopg

    from de_core.inspect.settings import Settings

    dsn = Settings.from_env().dsn
    if not dsn:
        return "not configured (INSPECT_DSN)"
    try:
        with psycopg.connect(dsn, connect_timeout=5) as conn:
            conn.execute("SELECT 1")
    except Exception as exc:
        return f"error: {_err(exc)}"
    return "ok"


def _ping_store(settings: AssistSettings) -> str:
    from de_assist.db.store import AnalysisStore

    if not settings.write_dsn:
        return "not configured (ASSIST_DSN)"
    try:
        return "ok" if AnalysisStore(settings.write_dsn).ping() else "not migrated"
    except Exception as exc:
        return f"error: {_err(exc)}"


@app.command()
def version() -> None:
    """Print the de_assist version."""
    typer.echo(__version__)


if __name__ == "__main__":  # pragma: no cover
    app()
