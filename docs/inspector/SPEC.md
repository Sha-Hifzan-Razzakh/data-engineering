# Pipeline Inspector: build spec for E1

A read-only web app to look at every E1 pipeline, its metadata, its data and every run, in the
same depth the policy-intel Inspector gives a chat answer: a list, a page per pipeline, a report per
run, a page per entity, plus quarantine and backfills. Nothing in the engine changes: the app reads
the `ctl` schema and the layer tables the engine already writes.

## 1. Sources

| What | Where |
|---|---|
| Pipelines | `ctl.pipeline` (+ the `pipeline.yaml` under `specs/E1-uae-bank/**` whose `pipeline.id` matches, for the raw config text) |
| Entities | `ctl.pipeline_entity`, `ctl.column_map`, `ctl.quality_rule` |
| Runs | `ctl.run` (params: `mode` incremental/backfill/rebuild, `attempts`, `resumed_at`, `retries`, `windows`, `rebuild_layer`, `backfill` (a `[from, to]` pair) when present), `ctl.step_log` |
| State | `ctl.watermark`; window per run from `ctl.run.params.windows` |
| Checks | `ctl.reconciliation` (per run, entity, layer), `ctl.observation` (metric, value, band, breached) |
| Data | bronze tables (`_run_id`, `_ingested_at`, `_source_ref`, `_row_hash`, `_src_updated_at`), silver tables, quarantine tables (`quarantine_id`, `rule_id`, `reason`, `failed_rules`, `status` open/resolved/discarded, `run_id`, `quarantined_at`, `resolved_run_id`, plus the batch's own columns) |
| Backfills | `ctl.backfill`, `ctl.backfill_interval` (created by `ensure_backfill_tables`; treat missing tables as "no backfills") |
| Schedules | `airflow/config/dags/*.yaml` (dag_id, schedule, timezone, tasks). Pipeline -> DAG: `PIPELINE_DAGS` constant in `de_core/inspect/schedules.py`: `e1_p1_core_banking: e1_berka_daily`, `e1_p2_cfpb: e1_cfpb_daily`, `e1_p2_dld: e1_dld_daily`, `e1_p2_fdic: e1_fdic_weekly` |

Rules:
- Read only. One connection per request from a pool; `SET TRANSACTION READ ONLY`; statement timeout 10 s.
- Never `SELECT *` from a layer table without a `LIMIT`; row counts on layer tables use
  `pg_class.reltuples` when the table has more than 100,000 rows (flag `estimated: true`), exact `count(*)` otherwise.
- PII: any column whose `ctl.column_map.is_pii` is true (match on `target_column` for silver, on any
  of `source_columns` for bronze and quarantine) is returned as `"•••"` unless `INSPECT_SHOW_PII=true`.
  Responses that carry rows include `pii_masked: true|false`.
- Missing data is `null`, never `0`. Something the engine did not record is `null` plus, where the
  UI must explain it, a `"not_recorded"` string in the field's `_note`.
- Times are ISO 8601 with offset. Durations are `*_ms` integers.
- Settings (env): `INSPECT_DSN` (falls back to `E1BANK_DSN`, then the deprecated `E1_DSN`), `INSPECT_SHOW_PII` (default false),
  `INSPECT_API_KEY` (optional; when set every `/api` call needs header `X-API-Key`), `INSPECT_REPO_ROOT`
  (to find `specs/` and `airflow/config/dags/`; default: the repo root).

## 2. API (`/api/v1/inspect`, FastAPI, all GET)

Paged lists take `page` (1-based) and `page_size` (default 50, max 200) and return
`{"items": [...], "total": int, "page": int, "page_size": int}`.

### `GET /health` -> `{"status": "ok", "db": "ok"|"error", "version": str}`

### `GET /overview?days=7`
```json
{"days": 7, "generated_at": "...",
 "tiles": {"pipelines": 4, "enabled_pipelines": 4, "runs": 31, "succeeded": 27, "failed": 2, "skipped": 1,
           "running": 1, "rows_read": 152340, "rows_written": 150112, "rows_quarantined": 214,
           "breaches": 3, "stale_entities": 1, "open_quarantine": 188},
 "series": [{"day": "2026-12-06", "succeeded": 4, "failed": 0, "skipped": 0, "rows_written": 21012, "rows_quarantined": 30}],
 "failing": [{"pipeline_id": "...", "run_id": 41, "started_at": "...", "return_code": 4, "failed_step": "silver", "entity": "loan", "message": "..."}],
 "freshness": [{"pipeline_id": "...", "entity": "...", "last_value": "...", "updated_at": "...", "age_minutes": 812,
                "freshness_max_minutes": 15, "stale": true}],
 "breaches": [{"run_id": 40, "pipeline_id": "...", "entity": "...", "metric": "volume", "value": 12.0,
               "expected_low": 100.0, "expected_high": 300.0, "observed_at": "..."}]}
```
`freshness_max_minutes` comes from the pipeline's `observability.freshness_max` in its YAML (null if none).

### `GET /pipelines` -> `{"items": [PipelineRow]}`
```json
{"pipeline_id": "e1_p1_core_banking", "version": 2, "owner": "hifzan", "description": "...", "enabled": true,
 "config_hash": "64 hex", "applied_at": "...", "entities": 8, "tags": ["epic:e1"],
 "last_run": {"run_id": 41, "status": "succeeded", "return_code": 0, "started_at": "...", "ended_at": "...", "duration_ms": 8123} ,
 "runs_7d": {"succeeded": 6, "failed": 1, "skipped": 0, "running": 0},
 "rows_written_7d": 9012, "rows_quarantined_7d": 41, "open_quarantine": 12, "stale_entities": 0,
 "schedule": {"dag_id": "e1_berka_daily", "schedule": "0 1 * * *", "timezone": "Asia/Dubai"}}
```
`last_run` and `schedule` may be null.

### `GET /pipelines/{pipeline_id}` -> PipelineDetail
```json
{"pipeline": PipelineRow,
 "config": {"hash": "...", "path": "specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml", "yaml": "text or null",
            "versions": [{"config_hash": "...", "first_run_id": 1, "first_seen": "...", "last_seen": "...", "runs": 12, "current": true}]},
 "entities": [{"entity": "transaction", "source_table": "transaction", "bronze": "bronze.berka__trans", "silver": "silver.transaction",
               "load_type": "watermark", "primary_key": ["trans_id"], "watermark_column": "updated_at", "overlap": "00:05:00",
               "source_filter": "...", "quarantine_table": "quarantine.transaction", "enabled": true,
               "columns": 12, "pii_columns": 1, "rules": 4,
               "watermark": {"last_value": "...", "last_run_id": 41, "updated_at": "...", "age_minutes": 30} ,
               "rows": {"bronze": 1200, "silver": 1056, "estimated": false}, "open_quarantine": 3}],
 "rules": [{"rule_id": "...", "entity": "...", "kind": "range", "expression": "...", "severity": "error", "action": "quarantine",
            "enabled": true, "quarantined_7d": 4}],
 "gold": [{"table": "gold.fact_transaction", "rows": 1040, "estimated": false}],
 "observability": {"freshness_max_minutes": 15, "volume_band": 0.5, "null_rate": "key_columns", "distribution": ["amount_czk"]}}
```
`gold` lists gold tables the pipeline writes when known (P1: `e1.p1.gold_facts.FACT_TABLES` and the
dims in `e1.p1.gold_dims`; others: `[]`).

### `GET /runs` and `GET /pipelines/{pipeline_id}/runs` -> paged `RunRow`
Filters: `pipeline_id`, `status`, `mode` (incremental|backfill|rebuild), `date_from`, `date_to` (on `started_at`), `has_breach` (bool).
```json
{"run_id": 41, "pipeline_id": "...", "status": "failed", "return_code": 4, "mode": "incremental",
 "started_at": "...", "ended_at": "...", "duration_ms": 8123, "attempts": 2, "retries": 1,
 "rows_read": 1200, "rows_written": 1056, "rows_quarantined": 3, "breaches": 1,
 "config_hash": "...", "config_changed": false, "failed_step": "silver"}
```
`config_changed`: this run's hash differs from the previous run of the same pipeline.
`GET /runs.csv` returns the same rows (same filters, no paging, max 10,000) as CSV.

### `GET /runs/{run_id}` -> RunReport
```json
{"run": RunRow + {"params": {...}, "previous_run_id": 40, "next_run_id": null, "previous_config_hash": "..."},
 "steps": [{"step_no": 1, "step": "drift", "entity": null, "status": "succeeded", "return_code": 0, "rows": null,
            "message": null, "started_at": "...", "ended_at": "...", "duration_ms": 12, "attempt": 1}],
 "entities": [{"entity": "transaction", "bronze_rows": 120, "quarantined": 3,
               "reconciliation": [{"layer": "src", "row_count": 120, "amount_total": "4512.00", "matches_source": null}],
               "window": {"from": "...", "to": "..."} ,
               "watermark_after": "..."}],
 "quality": [{"entity": "...", "rule_id": "...", "kind": "...", "severity": "...", "action": "...", "rows": 3}],
 "observations": [{"entity": "...", "metric": "...", "value": 1.0, "expected_low": 0.5, "expected_high": 2.0, "breached": false,
                   "history": [{"run_id": 31, "value": 0.9}]}]}
```
`attempt` per step: counts repeats of the same `step`+`entity` in order (resumed runs keep every attempt).
`window` comes from `params.windows[entity]` (null + note if absent). `history`: the same metric for
the same pipeline and entity over the previous 10 runs.

### `GET /runs/{run_id}/rows?entity=&layer=bronze|quarantine&page=` -> paged rows
```json
{"items": [{"col": "value"}], "total": 120, "page": 1, "page_size": 50,
 "columns": [{"name": "trans_id", "type": "bigint", "pii": false}], "pii_masked": true}
```
Bronze: rows with `_run_id = run_id`. Quarantine: rows quarantined by this run.

### `GET /pipelines/{pipeline_id}/entities/{entity}` -> EntityDetail
```json
{"entity": EntityRow (as in PipelineDetail.entities),
 "columns": [{"ordinal": 1, "source_columns": ["trans_id"], "target_column": "trans_id", "target_type": "bigint",
              "transform": null, "default_value": null, "is_pii": false, "references": null, "on_missing": null, "rule_ids": []}],
 "rules": [rule as above],
 "layers": [{"layer": "bronze", "table": "bronze.berka__trans", "rows": 1200, "estimated": false, "last_ingested_at": "..."}],
 "watermark_history": [{"run_id": 41, "from": "...", "to": "...", "ended_at": "..."}],
 "observations": [{"metric": "volume", "points": [{"run_id": 41, "observed_at": "...", "value": 120, "low": 60, "high": 180, "breached": false}]}],
 "quarantine": {"open": 3, "resolved": 10, "discarded": 0, "by_rule": [{"rule_id": "...", "open": 2, "resolved": 9, "discarded": 0}]}}
```

### `GET /entities/{pipeline_id}/{entity}/rows?layer=bronze|silver|quarantine&page=` -> paged rows (latest first), same shape as run rows.

### `GET /quarantine?pipeline_id=&entity=&rule_id=&status=open|resolved|discarded|all&page=` -> paged
```json
{"pipeline_id": "...", "entity": "...", "table": "quarantine.transaction", "quarantine_id": 7, "rule_id": "...",
 "failed_rules": ["..."], "status": "open", "run_id": 41, "quarantined_at": "...", "resolved_run_id": null,
 "key": {"trans_id": 105}, "reason": "..."}
```
plus `GET /quarantine/summary` -> `{"by_rule": [{"pipeline_id", "entity", "rule_id", "open", "resolved", "discarded", "oldest_open_at"}]}`.

### `GET /backfills` -> `{"items": [{"backfill_id", "dag_id", "from_date", "to_date", "status", "requested_by", "requested_at",
"started_at", "finished_at", "intervals_total", "intervals_succeeded", "intervals_failed", "duplicate_keys",
"counts": {"pending", "running", "succeeded", "no_new_data", "failed"}}]}`
and `GET /backfills/{id}` -> that row + `"intervals": [{"interval_start", "interval_end", "status", "return_code", "attempts",
"started_at", "finished_at", "duration_ms", "error"}]`.

### `GET /schedules` -> `{"items": [{"dag_id", "description", "schedule", "timezone", "tags", "tasks": [{"task_id", "callable", "depends_on"}], "pipelines": ["..."]}]}`

Errors: `{"error": {"code": "NOT_FOUND"|"BAD_REQUEST"|"UNAUTHORIZED"|"DB_UNAVAILABLE", "message": "..."}}` with 404/400/401/503.

## 3. App (`inspector/`)

- Vite + React 18 + TypeScript + react-router (hash router). Few dependencies: charts are hand-written
  SVG components; tables are one shared `DataTable`. Built to `inspector/dist`; the API serves it at
  `/inspect` when the folder exists (mounted after the API routers).
- API calls only through `src/api.ts` (`get<T>(path, params)`), hook `useLoad(fn, deps)`. Types for
  every response above live in `src/types.ts`, named as in this spec.
- `VITE_FIXTURES=1` makes `api.ts` read `src/fixtures/*.json` (one file per endpoint, shapes as above)
  so the app runs and builds with no API.
- Look: the policy-intel Inspector's tokens (light + dark), 232 px left nav, tiles, panels, chips,
  `ChartFrame` (title, one sentence on what it encodes, legend, "show table"), numbered report sections
  with a sticky contents list whose dots are ok / warning / failed / not recorded. Status colours are
  for statuses only. Every selection lives in the URL.
- Checks: `npm run typecheck`, `npm run build`.

### Screens
```
Overview
Pipelines:  Pipelines · Runs · Quarantine · Backfills · Schedules
```
1. **Overview** - tiles, runs by status per day (stacked bars), rows written / quarantined per day
   (lines), failing runs, stale entities, observation breaches. Period select 1 / 7 / 30 days.
2. **Pipelines** - table of PipelineRow; row opens the pipeline.
3. **Pipeline** `/pipelines/:id` - sections: 1 Summary · 2 Configuration (YAML viewer + config versions)
   · 3 Entities and data (entity table: tables per layer, rows, watermark age, open quarantine; row
   opens the entity) · 4 Quality rules · 5 Runs (last 50, link to all) · 6 Observations (breaches,
   per-metric small multiples for the latest values) · 7 Schedule.
4. **Runs** `/runs` - filters (pipeline, status, mode, dates, breach) in the URL, CSV, paging.
5. **Run report** `/runs/:runId` - contents list + sections: 1 Summary (status, mode, attempts,
   retries, config changed badge, previous/next run) · 2 Steps (waterfall of step_log by time, one bar
   per step attempt, colour by status) · 3 Entities (rows per layer src -> bronze -> silver -> gold
   with reconciliation match chips, window, watermark after) · 4 Quality (rows quarantined by rule)
   · 5 Observations (value against band, small history line) · 6 Data (tabs per entity: bronze rows
   of this run, quarantined rows of this run; masked PII shown as •••) · 7 Params (raw JSON).
6. **Entity** `/pipelines/:id/entities/:entity` - column map table (source -> target, type,
   transform, PII, rules), layers with rows, watermark history, observation trend charts, quarantine by
   rule, data tabs bronze / silver / quarantine.
7. **Quarantine** `/quarantine` - summary by rule + paged rows with filters.
8. **Backfills** `/backfills` and `/backfills/:id` - progress bar per backfill; interval grid (one
   cell per interval coloured by status) + table.
9. **Schedules** `/schedules` - DAGs with schedule, tasks and the pipelines they run.

## 4. PRs (stacked; base `e1/pr-19-gold-backfill`)

| PR | Branch | Content |
|---|---|---|
| I-01 | `e1/insp-01-read-model` | `de_core/inspect/` read model (one module per area), settings, PII masking, schedules; `de_core/inspect/demo.py` builds a demo database from the P1 fixture bank + P2 fixtures (several runs incl. a failure, a resume, a backfill, quarantine rows and a breached observation); tests on Postgres; this spec at `docs/inspector/SPEC.md` |
| I-02 | `e1/insp-02-api` | FastAPI app `de_core/inspect/api.py` (routers, errors, API key, read-only pool, CSV), `de-inspect` CLI (`serve`, `demo`), static mount of `inspector/dist` at `/inspect`; API tests with TestClient against the demo database |
| I-03 | `e1/insp-03-app-shell` | `inspector/` Vite app: shell, nav, `api.ts`, `types.ts`, fixtures, shared components (Tile, ChartFrame, StackedBars, Lines, Waterfall, DataTable, StatusChip, Section/TOC, YamlView); CI job `inspector` (node 22: `npm ci`, typecheck, build) |
| I-04 | `e1/insp-04-overview-lists` | Overview, Pipelines, Runs |
| I-05 | `e1/insp-05-pipeline-run` | Pipeline page, Run report |
| I-06 | `e1/insp-06-entity-quarantine-backfills` | Entity page, Quarantine, Backfills, Schedules |
| I-07 | `e1/insp-07-integrate` | merges I-02 and I-06: compose service `inspector`, Makefile `inspect-demo` / `inspect`, README section, end-to-end smoke (API on the demo DB + built app) |
