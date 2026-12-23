# Pipeline Inspector user guide

The Pipeline Inspector is a read-only web app for looking at every E1 pipeline: its config, its
entities and their data, every run step by step, the quarantine, backfills and schedules. It
has two parts: a FastAPI read model in `de_core/inspect/` served by the `de-inspect` command,
and a React app in `inspector/` built to `inspector/dist` and served by the same process at
`/inspect`. It reads the `ctl` schema and the layer tables the engine already writes; it never
writes anything. This guide shows how to start it (locally, on a demo database, in Docker),
every setting, how PII masking works, and what each screen shows, with screenshots.

The design spec with every API response shape is [docs/inspector/SPEC.md](../inspector/SPEC.md).
The tables it reads are in the [control schema reference](control-schema-reference.md).

## Contents

1. [How it fits together](#1-how-it-fits-together)
2. [Starting it](#2-starting-it)
3. [Settings](#3-settings)
4. [PII masking](#4-pii-masking)
5. [Layout, navigation and common elements](#5-layout-navigation-and-common-elements)
6. [Overview](#6-overview)
7. [Pipelines](#7-pipelines)
8. [Pipeline](#8-pipeline)
9. [Runs](#9-runs)
10. [Run report](#10-run-report)
11. [Entity](#11-entity)
12. [Quarantine](#12-quarantine)
13. [Backfills](#13-backfills)
14. [Schedules](#14-schedules)
15. [The API directly](#15-the-api-directly)
16. [What can go wrong](#16-what-can-go-wrong)

---

## 1. How it fits together

```mermaid
flowchart LR
  subgraph browser[Browser]
    app[React app<br/>/inspect/#/…]
  end
  subgraph proc[de-inspect serve :8090]
    static[static files<br/>inspector/dist]
    api[FastAPI<br/>/api/v1/inspect/*]
    rm[read model<br/>de_core/inspect/*.py]
  end
  pg[(Postgres<br/>ctl, bronze, silver,<br/>gold, quarantine)]
  files[specs/**/pipeline.yaml<br/>airflow/config/dags/*.yaml]
  app -->|GET /inspect| static
  app -->|GET JSON| api --> rm
  rm -->|read-only transaction,<br/>10 s timeout| pg
  rm --> files
```

- Every request takes one pooled connection, opens a `READ ONLY` transaction with a 10-second
  statement timeout, and rolls it back. The connection is named `de_core.inspect`.
- Layer tables are always read with `LIMIT`. A table over 100,000 rows is counted from
  `pg_class.reltuples` (shown with `≈`); smaller ones get an exact `count(*)`.
- It also reads files: each `pipeline.yaml` under `specs/` (matched on `pipeline.id`, for the raw
  YAML and `freshness_max`) and the DAG YAMLs in `airflow/config/dags/`.
- Missing data shows as `–` or "not recorded", never as 0.

---

## 2. Starting it

### 2.1 On your own database

```bash
pip install -e ".[dev,api]"          # the api extra brings fastapi, uvicorn, psycopg-pool
make inspect                         # builds the app (npm ci && npm run build), then serves
# same as:
cd inspector && npm ci && npm run build && cd ..
INSPECT_DSN=postgresql://e1bank:e1bank@localhost:5432/e1bank de-inspect serve --port 8090
```

Open <http://localhost:8090/inspect/>. `/` redirects there once `inspector/dist` exists.
`make inspect` uses `INSPECT_DSN` if set, else `E1BANK_DSN`, else
`postgresql://e1bank:e1bank@localhost:5432/e1bank` (the `.env.example` values); override it on
the command line with `make inspect INSPECT_DSN=…`.

`de-inspect serve` options:

| Option | Default | Meaning |
|---|---|---|
| `--host` | `127.0.0.1` | Interface to bind |
| `--port` | `8090` | Port |
| `--dsn` | `INSPECT_DSN`, else `E1BANK_DSN` (else the deprecated `E1_DSN`) | Database to read |
| `--reload / --no-reload` | `--no-reload` | Reload on code changes (development) |

Check it is up:

```bash
curl -s http://127.0.0.1:8090/health
{"status":"ok","db":"ok","version":"0.1.0"}
```

### 2.2 On the demo database

`de-inspect demo` builds a database by running the **real** engine over the test fixture bank:
P1 runs over several replay days, one run that fails at extract (stays failed), one that fails in
gold and is resumed (attempt 2), one skipped because the lock was held, one with quarantined
rows and breached observations, a quarantine reprocess that discards a row, a backfill run, a
gold rebuild, two `ctl.backfill` rows, and P2 FDIC runs from recorded API responses (no network).
Afterwards it moves each step's timestamps back in time so the Overview has a week of history.
That is the only change made outside the engine.

```bash
make inspect-demo        # de-inspect demo --dsn postgresql://postgres@localhost:5432/e1_inspect_demo --create
INSPECT_DSN=postgresql://postgres@localhost:5432/e1_inspect_demo de-inspect serve --port 8090
```

Output (about 35 seconds):

```text
P1 runs [2, 3, 4, 5, 6, 7, 9, 10, 11]; failed 4; resumed 5;
skipped 6; quarantine 7;
backfill 9; rebuild 10
P2 runs [12, 13, 14]; backfills [1, 2]
```

`de-inspect demo` options:

| Option | Default | Meaning |
|---|---|---|
| `--dsn` | required | Target database; must be empty (no `ctl` schema) |
| `--create / --no-create` | `--no-create` | Create the database if it is missing |
| `--p2 / --no-p2` | `--p2` | Also run the P2 FDIC pipeline offline |
| `--repo-root` | the installed repo | Where `specs/` and `tests/` fixtures are |

The screenshots in this guide are from this demo database.

### 2.3 In Docker

```bash
make inspect-up
# same as:
docker compose -f docker-compose.yml -f docker-compose.inspector.yml up -d --build inspector
```

The image (`inspector/Dockerfile`) builds the app with Node 22, installs `de_core` with the `api`
extra on Python 3.12, copies `specs/` and `airflow/config/dags/`, and runs
`de-inspect serve --host 0.0.0.0 --port 8090` as a non-root user. `INSPECT_REPO_ROOT` is
`/opt/repo`. The compose service waits for the `postgres` service and sets:

| Variable | Compose default |
|---|---|
| `INSPECT_DSN` | `postgresql://${E1BANK_USER:-e1bank}:${E1BANK_PASSWORD:-e1bank}@postgres:5432/${E1BANK_DB:-e1bank}` |
| `INSPECT_SHOW_PII` | `false` |
| `INSPECT_API_KEY` | empty (no key) |

In production point `INSPECT_DSN` at a read-only database role. The container health check calls
`/health`.

### 2.4 Developing the app

```bash
cd inspector
npm ci
npm run dev                      # Vite on http://localhost:5173/inspect/, proxies /api and /health to :8090
VITE_FIXTURES=1 npm run dev      # no API needed: reads src/fixtures/*.json
npm run typecheck                # tsc --noEmit
npm run build                    # typecheck + vite build into inspector/dist
npm run fixtures                 # regenerate src/fixtures from the real configs (scripts/make_fixtures.py)
npm test                         # unit tests (Node's test runner): page helpers, the Assist client, its fixtures
```

With fixtures on, the nav foot says `Fixture data (VITE_FIXTURES=1)`. To call the API from another
origin, set `INSPECT_CORS_ORIGINS`.

The Assist fixtures (`src/fixtures/assist/*.json`) are captured from a live Inspector with
`ASSIST_ENABLED=true` on the offline profile, so they are what the API returns. On a fresh demo
database (the questions and runs the script makes are stored there):

```bash
de-inspect demo --create --dsn postgresql://postgres@localhost:5432/e1_inspect_demo
python3 inspector/scripts/make_fixtures.py --assist \
    --dsn postgresql://postgres@localhost:5432/e1_inspect_demo
# or against an Inspector already serving assist: --assist --base http://127.0.0.1:8090
```

With `--dsn` the script migrates the database, indexes two docs into an on-disk Qdrant, starts
`de-inspect serve` on a free port, asks the questions (one follow-up, two re-runs), runs a recipe
twice (the second is reused), saves every GET the pages make and stops the server. It needs the
`api` and `assist` extras.

Assist pages link quoted documents to `https://github.com/Sha-Hifzan-Razzakh/data-engineering`
(`/blob/<commit>/<path>`). A fork or a mirror sets its own at build time:
`VITE_REPO_URL=https://git.example/org/repo npm run build`, or for the image
`docker build --build-arg VITE_REPO_URL=https://git.example/org/repo -f inspector/Dockerfile .`.

---

## 3. Settings

All settings are environment variables read by `de_core/inspect/settings.py` when the API starts.

| Variable | Default | Meaning |
|---|---|---|
| `INSPECT_DSN` | none | Database to read. Falls back to `E1BANK_DSN`, the DSN every other tool reads |
| `E1_DSN` | none | **Deprecated** alias, read only when `INSPECT_DSN` and `E1BANK_DSN` are both unset; it logs a `DeprecationWarning` |
| `INSPECT_SHOW_PII` | `false` | `1`, `true`, `yes` or `on` shows PII values unmasked |
| `INSPECT_API_KEY` | none | When set, every `/api/...` call needs header `X-API-Key` with this value (compared in constant time). `/health` stays open |
| `INSPECT_REPO_ROOT` | the repo the package is installed from | Where `specs/` and `airflow/config/dags/` are |
| `INSPECT_CORS_ORIGINS` | empty (CORS off) | Comma-separated origins allowed to call the API |

Browser-side settings (nav foot, kept in this browser's `localStorage` only):

- **Theme**: follow the system, light or dark.
- **API key (optional)**: sent as `X-API-Key` when the API runs with `INSPECT_API_KEY`.

---

## 4. PII masking

A column is PII when its `ctl.column_map` row has `is_pii = true` (from `pii: true` in
`pipeline.yaml`). Today that is P1 `transaction.counterparty_account`, `client.birth_date`,
`client.gender` and `standing_order.recipient_account`; CFPB `complaint.narrative`; and DLD
`escrow_account_number`, `phone` and `email`. The API, not the browser, replaces their values with `•••` before sending
them. A null stays null.

| Layer | Column matched by |
|---|---|
| silver | `target_column` |
| bronze | any of `source_columns` |
| quarantine | `source_columns` and `target_column` (target-rule quarantine rows carry target names) |
| bronze `payload` JSON (API pipelines) | PII keys inside the JSON are masked too |

Every rows response carries `pii_masked: true|false`; the Data tabs show a `PII masked as •••`
chip and list the masked columns. Set `INSPECT_SHOW_PII=true` only where people may see the raw
values.

---

## 5. Layout, navigation and common elements

- **Left nav (232 px)**: Overview; group *Pipelines*: Pipelines, Runs, Quarantine, Backfills,
  Schedules. The foot shows the API status (green dot `API ok · 0.1.0`, or the error in red),
  the theme picker and the API key box.
- **Every selection is in the URL** (hash router): `#/runs?status=failed&has_breach=true`,
  `#/quarantine?pipeline_id=e1_p1_core_banking&entity=transaction`. Share a link and the other
  person sees the same view.
- **Report pages** (Pipeline, Run report, Entity) have numbered sections and a sticky contents
  list on the left. Each entry has a dot: green ok, amber warning, red failed, grey not recorded.
- **Status chips**: `succeeded`, `failed`, `skipped`, `running`, with the return code in a circle
  next to them. Hover a code for its meaning.
- **Charts** (`ChartFrame`) have a title, one sentence on what they encode, a legend, and a
  **Show table** button that swaps the chart for its numbers.
- **Tables** sort by clicking a header (▼ marks the sort column) and page with Previous / Next.

---

## 6. Overview

![Overview screen: tiles, runs by status, rows per day, failing runs, breaches and freshness](images/overview.png)

URL: `#/` (period: `?days=1`, `7` or `30`; the tabs read Today, 7 days, 30 days; default 7).
API: `GET /overview?days=7`.

What it shows, for runs that **started** in the period:

| Element | Meaning | Click |
|---|---|---|
| Runs | All runs; sub-line "N succeeded · N skipped" | Runs list for the period |
| Failed runs | Runs with return code 3 or 4 | Runs filtered to failed |
| Running now | Started, not closed | Runs with `status=running` |
| Rows read / Rows written | Summed from `ctl.run` ("as each run counts them": engine runs count bronze rows, API runs count rows merged) | |
| Rows quarantined | Summed, with the share of rows read | |
| Open quarantine | Open rows in every quarantine table, all time | Quarantine |
| Observation breaches | `ctl.observation` rows with `breached` | Runs with breaches |
| Stale entities | Entities whose watermark is older than `freshness_max` | |
| Pipelines | enabled / registered | Pipelines |
| Runs by status, per day | Stacked bars: succeeded, failed, skipped (running runs left out) | Show table |
| Rows written and quarantined, per day | Two lines on separate scales | Show table |
| **Needs attention**: Failing runs | Newest first: run, start, pipeline, code, failed step, message | Run report |
| Observation breaches | Value against its band, with a small bar | Run report |
| Freshness | Watermark age against `freshness_max`, stale first | |

How to read the screenshot: 14 runs in 7 days, one failed at extract (`injected failure at
extract`, the demo's drill), 5 rows still open in quarantine, and 7 P1 entities stale because the
demo's last run is 1 h 48 m old against a 15-minute `freshness_max`.

---

## 7. Pipelines

![Pipelines screen: one row per pipeline with config, last run, 7-day counts, attention and schedule](images/pipelines.png)

URL: `#/pipelines`. API: `GET /pipelines`.

One row per pipeline in `ctl.pipeline`:

| Column | Meaning |
|---|---|
| Pipeline | Id (link), description, entity count, owner, tags |
| Config | `v<version>` (the YAML format version) · short config hash; when it was applied |
| Last run | Status chip, run link, start time, duration |
| Runs, 7 days | succeeded / failed / skipped / running |
| Rows, 7 days | Rows written; rows quarantined |
| Attention | Open quarantine rows (link), stale entities |
| Schedule | DAG id (from `PIPELINE_DAGS` in `de_core/inspect/schedules.py`), cron, time zone |

Only pipelines that have run (or been applied) appear: the list comes from `ctl.pipeline`, not
from the YAML files.

---

## 8. Pipeline

![Pipeline page for e1_p1_core_banking with its seven sections](images/pipeline.png)

URL: `#/pipelines/<pipeline_id>`. API: `GET /pipelines/<id>`, `GET /pipelines/<id>/runs`.

Header badges: `file differs from applied config` (the YAML on disk has changed since the last
apply; the next run applies it), `enabled`, and an "All runs" link.

| # | Section | What it shows |
|---|---|---|
| 1 | Summary | Tiles: last run, runs in 7 days, rows written, quarantined, open quarantine, stale entities (with `freshness_max`); description, owner, version, state, tags, config hash, last run |
| 2 | Configuration | File path, config hash, file hash, applied time; **Config versions** (each hash seen in `ctl.run`, first and last run, how many runs, which is current); the raw `pipeline.yaml` with line numbers |
| 3 | Entities and data | One row per entity: load type and key, column/PII/rule counts, tables per layer (source → bronze → silver, quarantine), rows in bronze and silver, watermark age and column, open quarantine. Click an entity for its page. Below: the gold tables with row counts |
| 4 | Quality rules | Every rule in `ctl.quality_rule`: id, entity, kind, expression (the stored SQL or rule JSON), severity, action, rows quarantined in 7 days |
| 5 | Runs | The latest runs (up to 50): status, mode, read → written, quarantined, breaches, config hash with a `changed` badge, link to all runs |
| 6 | Observations | The pipeline's `observability` settings; breaches in the last 30 days; small multiples of the latest value per entity and metric against its band (breached tiles are outlined) |
| 7 | Schedule | DAG, cron, description, and its tasks with their callables and order |

The section dots summarise: amber on Summary when there is open quarantine or stale entities,
amber on Configuration when the file differs or there are several config versions, and so on.

---

## 9. Runs

![Runs list with filters and a row per run](images/runs.png)

URL: `#/runs` with filters `pipeline_id`, `status`, `mode`, `date_from`, `date_to`,
`has_breach`, `page`. API: `GET /runs` (paged, 50 a page, max 200) and `GET /runs.csv`.

| Column | Meaning |
|---|---|
| Run | Run id (link to the report) |
| Started | Start time; duration underneath |
| Pipeline | |
| Status | Status chip and return code; `at extract` (the failed step) for failed runs; `recovered from <step>` for a resumed run that succeeded |
| Mode | `params.mode`: `incremental`, `backfill`, `rebuild`, `reprocess`, `skipped`, `api`, …; `–` when not set (a gold build or bootstrap run); `2 attempts` for resumed runs |
| Read → written | `rows_read` → `rows_written` |
| Quarantined | `rows_quarantined` |
| Breaches | Observation breaches of this run |
| Config | Short hash; `changed` when it differs from the previous run of the pipeline |

**Export CSV** downloads the same rows with the same filters (no paging, at most 10,000 rows).

In the screenshot: run #4 failed at extract (code 4), run #5 is the resumed run (2 attempts,
21 h 36 m because the demo moved its first attempt back a day), #6 was skipped (lock held), #8
is the quarantine reprocess, #9 a backfill, #10 a gold rebuild, and #7 the first run after a
config change.

---

## 10. Run report

![Run report of resumed run 5: summary, steps of both attempts, entities, quality, observations, data, params](images/run_resumed.png)

URL: `#/runs/<run_id>` (`?rules=1` shows the `rule:` steps; `?data=<entity>&layer=bronze|quarantine`
picks the data tab). API: `GET /runs/<id>`, `GET /runs/<id>/rows?entity=&layer=`.

Header: status chip, attempts badge, and ← previous / next → run of the same pipeline.

| # | Section | What it shows |
|---|---|---|
| 1 | Summary | Tiles: rows read, written, quarantined, breaches (of N observations), steps (N failed); pipeline, status, mode, start and end, attempts and transient retries, resume time, config hash (same as or changed from the previous run), previous / next run |
| 2 | Steps | A waterfall of `ctl.step_log`: one bar per step attempt on a time line, coloured by status; ✕ marks a failed step. Steps are grouped by attempt ("Attempt 1", "Attempt 2 · resumed"). A checkbox shows the `rule:…` rows (hidden by default). Click a bar for its row; **Show table** lists them all |
| 3 | Entities | Per entity, rows at each layer from `ctl.reconciliation`: source → bronze → − quarantine → silver → gold, each with a `✓ matches` / `✕ differs` chip; Σ amounts for gold checks; the window read and the watermark after the run ("window not recorded" for full loads) |
| 4 | Quality | Rows matched per rule (bar chart coloured by action: quarantine, warn, fix) and a table |
| 5 | Observations | Each metric: value and band, a bar showing where the value falls, a breached chip, and a sparkline of the same metric over the previous runs |
| 6 | Data | A tab per entity; inside, "bronze rows of this run" (`_run_id` = this run) and "quarantined by this run". PII masked as `•••`. **Columns (n/m)** picks which columns to show |
| 7 | Params | `ctl.run.params` as stored (JSON) |

In the screenshot (run #5): attempt 1 locked, checked drift, extracted eight entities and failed
at `failed:transform` (the demo's injected gold failure). Attempt 2 started with `lock ×2`
("resumed"), validated, merged silver, ran every `gold:…` step, moved the watermark and observed.
`params` shows `"attempts": 2`, `"failed_step": "transform"` and `"resumed_at"`.

---

## 11. Entity

![Entity page for transaction: summary, column map, layers, watermark history, observation trends, quarantine by rule, data](images/entity.png)

URL: `#/pipelines/<pipeline_id>/entities/<entity>` (`?layer=bronze|silver|quarantine&rpage=`).
API: `GET /pipelines/<id>/entities/<entity>`, `GET /entities/<id>/<entity>/rows?layer=`.

| # | Section | What it shows |
|---|---|---|
| 1 | Summary | Tiles: bronze rows, silver rows, open quarantine (with resolved and discarded; links to the Quarantine screen filtered), watermark age (and the run that moved it; "full load" otherwise), columns (PII count, rule count), breaches; then tables, load type and overlap, primary key, source filter, watermark value, state |
| 2 | Column map | Every `ctl.column_map` row: target ← source columns, type, transform and default, PII badge, reference and `on_missing`, rules |
| 3 | Layers | Bronze, silver and quarantine tables with row counts (≈ for estimates) and when each was last written |
| 4 | Watermark history | Each run's window (from → to, length) and when the run ended. A window longer than a day follows a run that did not move the watermark (a skip or a code 3) |
| 5 | Observation trends | One chart per metric: the value per run against its band (shaded), breaches as red dots. Metrics that were always 0 (key null rates) are listed under the charts instead |
| 6 | Quarantine by rule | Open, resolved, discarded and the oldest open row per rule, with a share bar |
| 7 | Data | Tabs bronze / silver / quarantine, newest rows first, paged (25 a page), PII masked |

---

## 12. Quarantine

![Quarantine screen: totals, by-rule table, filters, and rows](images/quarantine.png)

URL: `#/quarantine` with `pipeline_id`, `entity`, `rule_id`, `status` (`open` default, `resolved`,
`discarded`, `all`), `page`. API: `GET /quarantine`, `GET /quarantine/summary`.

- **Tiles**: open (and how old the oldest is), resolved ("passed on a later run"), discarded
  ("dropped on purpose"), rules with rows.
- **By rule**: every pipeline / entity / rule with open, resolved, discarded counts, a share bar
  and the oldest open row. Click a rule to filter the rows below.
- **Filters**: pipeline, entity, rule, status tabs.
- **Rows**: quarantine id and time, entity and table, rule and reason, the row's key, status, the
  run that quarantined it and the run that resolved or discarded it.

Counts by rule use each row's first rule (`rule_id`), so they add up to the row total. API
pipeline quarantine tables have no id column, so their rows show `–` as the id. The screen only
reads: resolve or discard rows with `engine reprocess` (see the
[operations manual](operations-manual.md#9-quarantine-and-reprocessing)).

---

## 13. Backfills

![Backfill page: tiles, settings, an interval grid coloured by status and the interval table](images/backfill.png)

URLs: `#/backfills` (list) and `#/backfills/<id>`. API: `GET /backfills`, `GET /backfills/<id>`.
When `ctl.backfill` does not exist yet, the list is empty ("no backfills").

**List**: backfill id and DAG, date range, status, a progress bar, failed · running · pending
counts, who requested it and when, when it ran, duplicate keys ("not checked" until
`engine backfill verify` runs).

**One backfill**:

- Tiles: done (succeeded + no new data of total), failed ("retry with engine backfill run"),
  running · pending, average interval time, duplicate keys.
- Details: DAG, pipeline, range and interval count, requested by and when, time zone and
  parallelism, notes, when it ran, a link to the pipeline's runs in that period.
- **Intervals grid**: one cell per day, coloured by status (✓ succeeded, ⌀ no new data,
  ✕ failed, … running, · pending). Click a cell for its row.
- A red banner sums up failures with the first error.
- **Table**: interval, status and code, attempts, when it ran, how long, error.

The screenshot shows demo backfill #1: 6 days of `e1_berka_daily`, 4 succeeded, 1 no new data,
1 failed with `InjectedFailure: injected failure at extract`, so the backfill is `partial`.

---

## 14. Schedules

![Schedules screen: one card per DAG with schedule, time zone, pipelines and tasks](images/schedules.png)

URL: `#/schedules`. API: `GET /schedules` (reads `airflow/config/dags/*.yaml`; no database).

One card per DAG: tags, description, schedule (the cron with a plain reading, such as
"weekdays (Mon–Fri) at 19:30", or "when these assets update: …"), time zone, the pipelines it
runs (from `PIPELINE_DAGS`; "none in PIPELINE_DAGS" otherwise), and its tasks in dependency
order with their callables. `e1_ecb_rates` and `e1_gold_daily` are not mapped to a pipeline id.

---

## 15. The API directly

Everything the screens show comes from `GET` endpoints under `/api/v1/inspect`. With a key set,
add `-H "X-API-Key: <key>"`.

| Endpoint | Returns |
|---|---|
| `/health` (also `/health` at the root, never behind the key) | `{"status": "ok", "db": "ok"\|"error", "version"}` |
| `/overview?days=7` | Tiles, per-day series, failing runs, freshness, breaches |
| `/pipelines`, `/pipelines/{id}` | Pipeline rows; one pipeline's detail |
| `/pipelines/{id}/runs`, `/runs`, `/runs.csv` | Paged runs (`page`, `page_size` ≤ 200; filters as on the Runs screen) |
| `/runs/{run_id}`, `/runs/{run_id}/rows?entity=&layer=bronze\|quarantine` | Run report; a run's rows |
| `/pipelines/{id}/entities/{entity}`, `/entities/{id}/{entity}/rows?layer=bronze\|silver\|quarantine` | Entity detail; its newest rows |
| `/quarantine`, `/quarantine/summary` | Paged rows; counts by rule |
| `/backfills`, `/backfills/{id}` | Backfills; one with its intervals |
| `/schedules` | DAGs |

Errors are `{"error": {"code": …, "message": …}}` with 400 `BAD_REQUEST`, 401 `UNAUTHORIZED`,
404 `NOT_FOUND` or 503 `DB_UNAVAILABLE`. Example:

```bash
curl -s -H "X-API-Key: $INSPECT_API_KEY" "http://127.0.0.1:8090/api/v1/inspect/runs.csv?pipeline_id=e1_p1_core_banking" | head -2
run_id,pipeline_id,status,return_code,mode,started_at,ended_at,duration_ms,attempts,retries,rows_read,rows_written,rows_quarantined,breaches,config_hash,config_changed,failed_step
11,e1_p1_core_banking,succeeded,1,incremental,2026-12-14T11:18:56.723344+00:00,...
```

The interactive OpenAPI page is at `/docs` on the same server.

---

## 16. What can go wrong

| Symptom | Cause | Fix |
|---|---|---|
| Red `API: no database configured: set INSPECT_DSN or E1BANK_DSN` | Neither `INSPECT_DSN` nor `E1BANK_DSN` is set in the server's environment | Export `E1BANK_DSN` or `INSPECT_DSN`, or pass `--dsn` |
| `/health` says `"db": "error"` | Database unreachable | Check Postgres and the DSN |
| Every screen says `missing or wrong X-API-Key` | `INSPECT_API_KEY` is set | Enter the key in the nav foot |
| `http://localhost:8090/` is 404 | The app was not built | `make inspect-app` |
| A pipeline is missing from Pipelines | It never ran or was never applied (`ctl.pipeline` has no row) | `engine config apply <pipeline.yaml>` |
| Configuration shows no YAML | No `pipeline.yaml` under `specs/` has that `pipeline.id`, or `INSPECT_REPO_ROOT` is wrong | Set `INSPECT_REPO_ROOT` |
| Freshness shows no `freshness_max` | The pipeline YAML sets none | Add `observability.freshness_max` |
| A screen is slow or times out | A query hit the 10-second statement timeout on a large table | `ANALYZE` the table so estimates are used; narrow filters |

More in [troubleshooting](troubleshooting.md#inspector).
