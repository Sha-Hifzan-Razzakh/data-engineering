# CLI reference

This page lists every command the repository ships: the `engine` CLI (pipeline engine and the
Epic 1 sub-apps), the `de-inspect` CLI (Pipeline Inspector), the `python -m` entry points for
catalog, contracts, governance and recovery jobs, and every `make` target. Each command has its
real `--help` text (captured with `TYPER_USE_RICH=0 engine ... --help`), what it reads and
writes, its exit codes, an example with real output where it could be run in a sandbox, and what
can go wrong. Terms such as bronze, silver, watermark and quarantine are explained in the
[glossary](glossary.md).

## Contents

- [Before you start](#before-you-start)
- [Exit codes](#exit-codes)
- [Command map](#command-map)
- [engine: pipeline run lifecycle](#engine-pipeline-run-lifecycle) (`run`, `extract`, `validate`,
  `reprocess`, `silver`, `reconcile-keys`, `drift-check`)
- [engine db](#engine-db)
- [engine config](#engine-config)
- [engine tables](#engine-tables)
- [engine pipeline](#engine-pipeline)
- [engine backfill](#engine-backfill)
- [engine replay](#engine-replay)
- [engine fx](#engine-fx)
- [engine gold](#engine-gold)
- [engine match](#engine-match)
- [engine version](#engine-version)
- [de-inspect](#de-inspect)
- [python -m entry points](#python--m-entry-points)
- [Makefile targets](#makefile-targets)

## Before you start

**Install.** Both CLIs come from `pyproject.toml` (`[project.scripts]`):

| Script | Python entry point |
|---|---|
| `engine` | `de_core.cli:app` |
| `de-inspect` | `de_core.inspect.cli:app` |

`pip install -e ".[dev,api]"` installs both (see [Getting started](getting-started.md)). The
`replay`, `fx`, `gold` and `match` groups come from the `e1` package and are added only when it
imports; `match` also needs `rapidfuzz` and `networkx` (in the `dev` and `match` extras).

**Which database.** Every command that touches Postgres takes the DSN (connection string) from
an option first, then from the `E1BANK_DSN` environment variable. The option name differs by
command group:

| Option | Used by |
|---|---|
| `--target-dsn` | `run`, `extract`, `validate`, `reprocess`, `silver`, `reconcile-keys`, `backfill *`, `fx bootstrap`, `gold dims`, `gold facts` |
| `--dsn` | `db *`, `config apply`, `tables ensure`, `pipeline *`, `replay *`, `match *`, `de-inspect demo`, `de-inspect serve` |
| `--source-dsn` | `run`, `silver`, `reconcile-keys`, `drift-check` (default: `source.connection` in pipeline.yaml) |

`de-inspect serve` reads `INSPECT_DSN` first and falls back to `E1BANK_DSN` (the old `E1_DSN`
is a deprecated last fallback; see
[Configuration reference](configuration-reference.md#pipeline-inspector)).

**`${E1BANK_DSN}` inside pipeline.yaml.** The P1 config sets `source.connection: ${E1BANK_DSN}`.
Commands that load a config with `require_env` on (everything except `config validate`,
`config apply` and `tables ensure`) fail with `environment variable E1BANK_DSN is not set` when
it is missing. `engine run`, `fx bootstrap` and `gold dims|facts` fill it from `--target-dsn`
for you; the others do not.

**Plain help.** Typer draws boxes around help and errors. Set `TYPER_USE_RICH=0` for plain text
(that is how the help blocks below were captured).

## Exit codes

Every pipeline step reports one of five **return codes** (`de_core.errors.ReturnCode`). They are
stored in `ctl.run.return_code` and `ctl.step_log.return_code`, and most commands exit with them.

| Code | Name | Meaning | What the scheduler does |
|---|---|---|---|
| 0 | `SUCCESS` | Everything loaded | Continue |
| 1 | `SUCCESS_WITH_QUARANTINE` | Loaded; some rows went to quarantine, under the threshold | Continue; look at quarantine |
| 2 | `NO_NEW_DATA` | Nothing new to load, or the run was skipped because another run holds the pipeline lock | Continue (nothing to do) |
| 3 | `QUALITY_THRESHOLD_BREACHED` | Quarantined share passed `defaults.quarantine.threshold`; gold is not written | Airflow quality gate closes (`short_circuit_on_return_code: [3]`) |
| 4 | `FAILURE` | The run failed (source down, schema drift, bug) | Airflow retries the task |

`ctl.run.status` follows one mapping for every writer (`de_core.errors.run_status`): 0 and 1
are `succeeded`, 2 is `skipped`, 3 and 4 are `failed`.

Every command that produces a return code exits with it. One more exit status comes from the CLI
layer, not from the engine, and errors that are not a return code exit 4:

| Exit | Cause |
|---|---|
| 64 | A **usage error** (`EX_USAGE`): a missing or bad option, a missing DSN (`pass --target-dsn or set E1BANK_DSN`), an unknown command, a `replay` error, a refused `match review` decision, or `engine reprocess` on an API pipeline's quarantine table. Never 2, so it can't be mistaken for "no new data" |
| 4 | A configuration error (an invalid `pipeline.yaml`, an unknown entity, a missing prerequisite such as `config apply`) or any other uncaught error. It prints one line (`configuration error: ...`, `error: OperationalError: ...` or `<command> failed: ...`); set `DE_DEBUG=1` for the full traceback. A run that was open is closed with return code 4 |

A shell script can branch on the exit status alone: 0-4 are return codes, 64 is a usage error.
A reader that stops early (`engine ... | head`, also `de-inspect` and `de-assist`) is not an
error: the command stops writing and exits 0 quietly.
Airflow tasks call the Python functions directly and get the return code as a value.

## Command map

| Command | What it does | Writes | Exit code |
|---|---|---|---|
| `engine run` | One full pipeline run (steps 1-8) | bronze, silver, gold, quarantine, `ctl.*` | The run's return code 0-4 |
| `engine extract` | Steps 1-3 only: source to bronze | bronze, `ctl.run`, `ctl.step_log`, optionally `ctl.watermark` | The run's return code: 0, 2 (no new rows) or 4 |
| `engine validate` | Quality profile over a bronze batch | quarantine, `stage.*`, `ctl.step_log` | The result's return code 0-4 |
| `engine reprocess` | Re-check open quarantine rows | quarantine status, source stage | 0, 2 (nothing open), 4; 64 on an API pipeline's quarantine |
| `engine silver` | Validate, transform, MERGE bronze into silver | silver, quarantine, `ctl.*` | The result's return code 0-4 |
| `engine reconcile-keys` | Mark silver rows whose key left the source | silver `_is_deleted`, `ctl.run` | 0 (rows flagged or revived), 2 (nothing changed), 4 |
| `engine drift-check` | Compare the source with `contract.yaml` | nothing | 0, or 4 on breaking drift |
| `engine db upgrade\|downgrade` | Alembic migrations (logs each revision) | schemas and `ctl` tables | 0, or 4 on error |
| `engine config validate` | Validate a pipeline.yaml, print its hash | nothing | 0, or 4 |
| `engine config apply` | Write the config into `ctl.pipeline`, `pipeline_entity`, `column_map`, `quality_rule` | those four tables | 0, or 4 |
| `engine tables ensure` | Create or evolve the pipeline's tables | bronze, silver, stage, quarantine, gold DDL | 0, or 4 |
| `engine pipeline entity` | API or file entity: extract to bronze and load silver | bronze, silver, quarantine, `ctl.*` | The run's return code 0-4 |
| `engine pipeline gold` | Run the pipeline's gold `build` SQL files | gold, `ctl.run`, `ctl.step_log` | 0, 2 or 4 |
| `engine backfill create\|run\|record\|status\|list\|verify` | Backfill bookkeeping and local runs | `ctl.backfill`, `ctl.backfill_interval` | See each command |
| `engine replay init\|advance\|prune-outbox\|status` | Berka replay into `src` | `src.*`, `replay.*`, `src.outbox` | 0, or 64 on a replay error |
| `engine fx bootstrap` | ECB rates to daily AED rates | `bronze.ecb__exr`, `silver.fx_rate_daily` | The run's return code (0), or 4 |
| `engine gold dims` | P1 dimensions | `gold.dim_*` | 0, 2 (lock held) or 4 |
| `engine gold facts` | P1 facts, snapshots, monthly aggregate | `gold.fact_*`, `gold.agg_account_month` | The run's return code 0-4 (2 also when the lock is held) |
| `engine match run` | P5 counterparty matching | `silver.match_*`, `ctl.match_review`, golden records | The run's return code 0-4 |
| `engine match review list\|accept\|reject\|undo` | Work the review queue | `ctl.match_review`, `ctl.match_decision` | 0, or 64 when refused |
| `de-inspect demo` | Build the inspector demo database | a new database | 0, or 4 |
| `de-inspect serve` | Serve the read-only inspector | nothing | runs until stopped |

---

## engine: pipeline run lifecycle

These seven commands work on any `pipeline.yaml` with `version: 2` and a `postgres` source (P1
today). `engine run` is the one you schedule; the others run single steps for debugging and
repair. The run steps and the `ctl` tables they write are described in
[Architecture](architecture.md#the-run-lifecycle-engine-run) and the
[control schema reference](control-schema-reference.md).

### engine run

```console
$ engine run --help
Usage: engine run [OPTIONS] {pipeline}

  Run the pipeline once: lock, drift check, extract, silver, gold, watermark,
  close.

Arguments:
  pipeline <file>  pipeline.yaml  [required]

Options:
  --from <str>           Backfill: read changes after this ISO timestamp
  --to <str>             Backfill: read changes up to this ISO timestamp
  --rebuild-layer <str>  gold (from silver) or silver (from bronze)
  --no-resume            Start a new run even if the last one failed
  --target-dsn <str>     Target database (default: E1BANK_DSN)
  --source-dsn <str>     Source database (default: the config's)
  --help                 Show this message and exit.
```

**What it does.** One complete run of the pipeline, in eight steps:

- **Step 1, lock and open.** Takes the pipeline's Postgres advisory lock. If another run holds it, a
   `skipped` run with return code 2 is recorded and the command stops. Otherwise it applies the
   config to `ctl` (like `engine config apply`) and opens a `ctl.run` row, or resumes the last
   failed run.
- **Step 2, schema drift** against `contract.yaml` (return code 4 on a dropped or retyped column).
- **Step 3, extract to bronze** from one source snapshot. Bronze is committed here.
- **Steps 4-7: validate, MERGE into silver, gold** (the gold step the epic registered for this
   pipeline id; P1 registers it in `e1.p1.engine_steps`) **and move the watermark**, all in one
   transaction. A failure anywhere in 4-7 rolls all of them back.
- **Step 8, close** the run and record observations (freshness, volume, null rate, distribution).

| Option | Meaning |
|---|---|
| `PIPELINE` | Path to a `pipeline.yaml` (must exist) |
| `--from TS` / `--to TS` | **Backfill mode**: read changes with watermark column in `(from, to]` instead of after the stored watermark. The watermark does not move. ISO timestamps, for example `2021-01-01T00:00:00+00:00`. |
| `--rebuild-layer gold` | Empty the gold facts and rebuild them from silver. No extract, no watermark move. |
| `--rebuild-layer silver` | Empty the pipeline's silver tables, replay every bronze run in order through silver, then rebuild gold. |
| `--no-resume` | Start a new run even if the last run failed after bronze landed. Without it, the next run **resumes** the failed one (same run id, `params.attempts` + 1). |
| `--target-dsn` | Warehouse database. Default `E1BANK_DSN`. |
| `--source-dsn` | Source database. Default `source.connection` from the config. |

**Output.** One line per extracted and staged entity, the gold summary, and any observation
outside its band (on stderr). Real output from the fixture bank (see
[Getting started](getting-started.md)):

```console
$ engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
rule e1_p1_core_banking.D01a: fixed 1 rows of district (MISSING_VALUE)
rule e1_p1_core_banking.D01b: fixed 1 rows of district (MISSING_VALUE)
run 2 (incremental): return code 0
extract transaction      read         4
extract account          read         2
extract client           read         3
extract disposition      read         3
extract loan             read         0
extract card             read         0
extract standing_order   read         1
extract district         read         2
silver  district         staged         2
silver  account          staged         2
silver  client           staged         3
silver  transaction      staged         4
silver  disposition      staged         3
silver  loan             staged         0
silver  standing_order   staged         1
silver  card             staged         0
gold    19 steps, 2,574 rows
```

The mode in brackets is `incremental`, `backfill`, `rebuild` or `skipped`; a resumed run prints
`resumed attempt N`:

```console
$ engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml --rebuild-layer gold
run 10 (rebuild): return code 0
gold    19 steps, 111 rows
$ engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml --from 2021-01-01T00:00:00+00:00 --to 2030-01-01T00:00:00+00:00
run 12 (backfill): return code 0
extract transaction      read         9
...
```

**Exit code.** The run's return code (0-4). A skipped run (lock held) exits 2 and prints
`another run holds the pipeline lock: skipped (return code 2)` on stderr.

**Resume.** A run that failed after landing bronze is resumed by the next `engine run` (same run
id, `resumed attempt N`). A run whose last attempt ended with code 3 because **validation**
breached (quarantine share or a `fail` rule) is not resumed: the next run prints
`run N ended with return code 3 because validation breached: not resumed ...` on stderr and
starts a new run, which extracts the window again and so picks up fixed source rows. A code 3
from gold (for example a missing FX rate) still resumes.

**What can go wrong.**

| Symptom | Cause | Fix |
|---|---|---|
| `Invalid value: pass --target-dsn or set E1BANK_DSN` (exit 64) | No DSN | Export `E1BANK_DSN` or pass `--target-dsn` |
| `Invalid value: --rebuild-layer is gold or silver` (exit 64) | Any other layer name | Use `gold` or `silver` |
| `engine run failed: ...` and exit 4 | Source down, drift, SQL error, a config error | Read the message and `ctl.step_log` for the run; fix and rerun (the run resumes). `DE_DEBUG=1` prints the traceback |
| `observe transaction:volume = 9.0 outside [2.0, 6.0]` | A volume, null-rate or distribution observation left its band | Informational; it does not change the return code. See [operations manual](operations-manual.md) |
| A rerun right after a run reads the same rows again | `defaults.watermark.overlap` (5 minutes in P1) re-reads recent changes on purpose | Nothing: the MERGE keeps it idempotent |

### engine extract

```console
$ engine extract --help
Usage: engine extract [OPTIONS] {pipeline}

  Extract every enabled entity (or --entity ones) from one snapshot into
  bronze.

Arguments:
  pipeline <file>  pipeline.yaml  [required]

Options:
  -e, --entity <list[str]>  Only these entities (repeatable)
  --target-dsn <str>        Where bronze and ctl live (default: $E1BANK_DSN)
  --advance-watermark       Store this run's cutoff as the new watermark
  --app-role <str>          Role granted SELECT, INSERT on bronze
  --help                    Show this message and exit.
```

**What it does.** Steps 1-3 of a run for the enabled entities (or only the `-e` ones): opens one
repeatable-read snapshot on the source, reads every entity changed after its watermark (minus
the overlap), writes the rows to their bronze tables and commits. Bronze tables are created on
first use with the source's column types plus audit columns (`_run_id`, `_ingested_at`,
`_source_ref`, `_row_hash`, `_src_updated_at`).

| Option | Meaning |
|---|---|
| `PIPELINE` | Path to `pipeline.yaml` |
| `-e, --entity` | Only these entities; repeat for several |
| `--target-dsn` | Where bronze and `ctl` live (default `E1BANK_DSN`) |
| `--advance-watermark` | Store this run's cutoff as the new watermark. Off by default: `engine run` moves the watermark only after silver and gold succeed. |
| `--app-role ROLE` | Grant `SELECT, INSERT` on the bronze tables to this database role |

**Output.** `run <id>  cutoff <timestamp>`, then one line per entity with rows written and pages
read, then `return code N`.

**Exit code.** The return code it prints: 0 when rows landed, 2 when nothing was new (the run
is recorded as `skipped`), 4 on an error (a config error included); 64 for a usage error.

**What can go wrong.** Using `--advance-watermark` and then not loading silver skips those
changes for the next `engine run`. Prefer `engine run` unless you are debugging extraction.

### engine validate

```console
$ engine validate --help
Usage: engine validate [OPTIONS]

  Run the quality profile over a run's bronze batch; failing rows go to
  quarantine.

Options:
  -p, --pipeline <file>     pipeline.yaml  [required]
  --run-id <int>            Bronze rows of this run (default: latest)
  -e, --entity <list[str]>  Only these entities (repeatable)
  --target-dsn <str>        Where bronze, quarantine and ctl live
  --help                    Show this message and exit.
```

**What it does.** Runs the pipeline's quality profile (`quality.yaml`, see
[Configuration reference](configuration-reference.md#qualityyaml-quality-profile)) over one
run's bronze rows. Rows failing a `quarantine` rule go to the entity's quarantine table; `fix`
rules correct rows in a stage table; `warn` rules only count. Each rule writes a
`rule:<rule id>` row in `ctl.step_log`.

| Option | Meaning |
|---|---|
| `-p, --pipeline` | Path to `pipeline.yaml` (required) |
| `--run-id` | Which run's bronze rows. Default: the latest run. |
| `-e, --entity` | Only these entities |
| `--target-dsn` | Where bronze, quarantine and `ctl` live |

**Output** (fixture bank, run 4):

```console
$ engine validate -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
rule e1_p1_core_banking.D01a: fixed 1 rows of district (MISSING_VALUE)
rule e1_p1_core_banking.D01b: fixed 1 rows of district (MISSING_VALUE)
run 4
transaction     in         9  quarantined       0  out         9  code 0
account         in         3  quarantined       0  out         3  code 0
client          in         4  quarantined       0  out         4  code 0
disposition     in         4  quarantined       0  out         4  code 0
loan            in         2  quarantined       0  out         2  code 0
card            in         1  quarantined       0  out         1  code 0
standing_order  in         2  quarantined       0  out         2  code 0
district        in         2  quarantined       0  out         2  code 0
return code 0
```

**Exit code.** The overall return code (0-4). A config error (for example an unknown `--entity`)
exits 4. Validating a run again replaces its `open` quarantine rows instead of adding to them,
never brings back rows already `discarded` or `resolved`, and recomputes
`ctl.run.rows_quarantined` from the quarantine tables.

### engine reprocess

```console
$ engine reprocess --help
Usage: engine reprocess [OPTIONS]

  Re-validate open quarantine rows; passing rows are resolved and re-staged
  for silver.

Options:
  -p, --pipeline <file>  pipeline.yaml  [required]
  -e, --entity <str>     Entity whose quarantine to re-check  [required]
  -r, --rule <str>       Only rows caught by this rule id
  --discard              Mark rows that still fail as discarded
  --target-dsn <str>     Where bronze, quarantine and ctl live
  --help                 Show this message and exit.
```

**What it does.** Re-validates the entity's **open** quarantine rows against the current quality
profile (after you fixed a rule or the source). Rows that now pass are marked `resolved` and
re-staged so the next `engine silver --from-stage` loads them. With `--discard`, rows that still
fail are marked `discarded`; without it they stay `open`.

| Option | Meaning |
|---|---|
| `-p, --pipeline` | Path to `pipeline.yaml` (required) |
| `-e, --entity` | Entity whose quarantine to re-check (required, one entity) |
| `-r, --rule` | Only rows caught by this rule id, written as stored in `quarantine.<table>.rule_id`, for example `e1_p1_core_banking.T02` |
| `--discard` | Mark rows that still fail as `discarded` |
| `--target-dsn` | Where bronze, quarantine and `ctl` live |

**Output** (inspector demo database, which has quarantined transactions):

```console
$ engine reprocess -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml -e transaction --target-dsn "$DEMO"
run 15  checked 5  resolved 0  discarded 0  still open 5
$ engine reprocess -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml -e transaction -r e1_p1_core_banking.T02 --target-dsn "$DEMO"
run 16  checked 3  resolved 0  discarded 0  still open 3
```

**Exit code.** 0 when rows were checked, 2 when there was nothing open (the run is `skipped`), 4
on an error. The API and file pipelines (CFPB, FDIC, DLD) keep their quarantine in another
layout that `reprocess` does not support: it refuses with `error: quarantine.<table> is an
API/file pipeline quarantine table ...` and exit 64 before opening a run; for those, fix the rule
or the source and rerun the interval with `engine pipeline entity`. The full quarantine workflow
is in the [operations manual](operations-manual.md).

### engine silver

```console
$ engine silver --help
Usage: engine silver [OPTIONS]

  Validate, transform, deduplicate and MERGE a run's bronze rows into silver.

Options:
  -p, --pipeline <file>     pipeline.yaml  [required]
  --run-id <int>            Bronze rows of this run (default: latest)
  -e, --entity <list[str]>  Only these entities (repeatable)
  --target-dsn <str>        Where bronze, silver and ctl live
  --source-dsn <str>        Source database (default: source.connection)
  --skip-drift-check        Don't compare the source with the contract
  --from-stage              Use the existing source stages (after reprocess)
  --help                    Show this message and exit.
```

**What it does.** Steps 4-5 for one run's bronze rows: schema drift check (unless skipped),
validation, column transforms (compiled to SQL from `columns[].transform`), deduplication by
`dedup_order`, then a MERGE into each silver table where the newer `_src_updated_at` wins.
Loads `code_map.yaml` (next to `pipeline.yaml`) into `silver.code_map` first when the columns use
`code_map(...)`.

| Option | Meaning |
|---|---|
| `-p, --pipeline` | Path to `pipeline.yaml` (required) |
| `--run-id` | Which run's bronze rows. Default: the latest. |
| `-e, --entity` | Only these entities |
| `--target-dsn` | Where bronze, silver and `ctl` live |
| `--source-dsn` | Source database for the drift check |
| `--skip-drift-check` | Do not compare the source with `contract.yaml` |
| `--from-stage` | Load from the existing source stage tables (use after `engine reprocess`) |

**Output.** Per entity: bronze rows, quarantined, inserted, updated, unchanged, code and any
warning counts; then `return code N`.

**Exit code.** The result's return code (0-4). Schema drift prints
`schema drift, nothing loaded: ...` and exits 4.

### engine reconcile-keys

```console
$ engine reconcile-keys --help
Usage: engine reconcile-keys [OPTIONS]

  Flag silver rows whose key no longer exists at the source (and clear
  returning ones).

Options:
  -p, --pipeline <file>     pipeline.yaml  [required]
  -e, --entity <list[str]>  Only these entities (repeatable)
  --target-dsn <str>        Where bronze, silver and ctl live
  --source-dsn <str>        Source database (default: source.connection)
  --allow-empty             Accept an empty source key set
  --help                    Show this message and exit.
```

**What it does.** Reads every primary key at the source and compares it with silver. Silver rows
whose key is gone are soft-deleted (`delete_mode: soft`) or deleted (`hard`); rows whose key came
back are revived. Records a `ctl.run` with mode `reconcile_keys`.

| Option | Meaning |
|---|---|
| `-p, --pipeline` | Path to `pipeline.yaml` (required) |
| `-e, --entity` | Only these entities |
| `--target-dsn` / `--source-dsn` | Warehouse and source databases |
| `--allow-empty` | Accept an empty source key set. Without it, an empty source while silver has rows is refused (it looks like an outage, not a mass delete). |

**Output** (fixture bank):

```console
$ engine reconcile-keys -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
run 5
transaction     source keys         9  silver         9  missing      0  deleted      0  revived      0  (soft)
account         source keys         3  silver         3  missing      0  deleted      0  revived      0  (soft)
client          source keys         4  silver         4  missing      0  deleted      0  revived      0  (soft)
disposition     source keys         4  silver         4  missing      0  deleted      0  revived      0  (soft)
loan            source keys         2  silver         2  missing      0  deleted      0  revived      0  (soft)
card            source keys         1  silver         1  missing      0  deleted      0  revived      0  (soft)
standing_order  source keys         2  silver         2  missing      0  deleted      0  revived      0  (soft)
district        source keys         2  silver         2  missing      0  deleted      0  revived      0  (soft)
```

**Exit code.** 0 when a row was flagged deleted or revived, 2 when nothing changed, 4 on an error.

### engine drift-check

```console
$ engine drift-check --help
Usage: engine drift-check [OPTIONS]

  Compare the live source with contract.yaml; exit 4 on a breaking change.

Options:
  -p, --pipeline <file>     pipeline.yaml  [required]
  -e, --entity <list[str]>  Only these entities (repeatable)
  --source-dsn <str>        Source database (default: source.connection)
  --help                    Show this message and exit.
```

**What it does.** Reads the live source columns (`information_schema`) and compares them with
`contract.yaml`. It prints one line per table. What happens on a difference is set by
`defaults.schema_drift` (see [Configuration reference](configuration-reference.md#defaults)).

```console
$ engine drift-check -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
src.transaction: no change
src.account: no change
src.client: no change
src.disposition: no change
src.loan: no change
src.card: no change
src.standing_order: no change
src.district: no change
```

**Exit code.** 4 (`breaking drift: ...`) on a dropped or retyped column when the policy is
`fail`; otherwise 0. It writes nothing.

**What can go wrong.** An invalid config prints `drift-check failed: ...` and exits 4.

---

## engine db

Alembic migrations in `migrations/versions/` (`0001` schemas and control tables, `0002` Berka
`src` and `replay`, `0003` `ctl.api_extract` and `ctl.schema_snapshot`, `0004` `src.outbox`). The
version table is `public.alembic_version`.

### engine db upgrade

```console
$ engine db upgrade --help
Usage: engine db upgrade [OPTIONS] [revision]

  Apply migrations up to REVISION.

Arguments:
  revision <str>  [default: head]

Options:
  --dsn <str>  Postgres DSN; defaults to E1BANK_DSN
  --help       Show this message and exit.
```

Applies migrations up to `REVISION` (`head` by default) and logs each one to stderr
(`INFO  [alembic.runtime.migration] Running upgrade 0003 -> 0004, ...`); nothing more when the
database is already at the head. Check with
`psql "$E1BANK_DSN" -c "select version_num from public.alembic_version"` (prints `0004` today).
Exit 64 when no DSN is given; exit 4 with one line (`error: OperationalError: ...`) when the
database is unreachable. A database that is not UTF8 (`SQL_ASCII`, from `initdb` without `-E UTF8`
under a `C` locale) is refused with `error: DatabaseEncodingError: database '...' uses encoding
SQL_ASCII; the warehouse needs UTF8 ...` (exit 4): recreate it with
`createdb -E UTF8 -T template0 --locale=C.UTF-8 <name>`.

### engine db downgrade

```console
$ engine db downgrade --help
Usage: engine db downgrade [OPTIONS] [revision]

  Roll migrations back to REVISION.

Arguments:
  revision <str>  [default: base]

Options:
  --dsn <str>  Postgres DSN; defaults to E1BANK_DSN
  --help       Show this message and exit.
```

Rolls back to `REVISION`. The default is `base`, which drops the migration-owned tables and
then the schemas `src`, `bronze`, `silver`, `gold`, `quarantine`, `ctl` and `stage` (without
`CASCADE`, so the drop fails while a schema still holds tables the engine created, such as
silver tables). Pass an explicit revision such as `0003` to roll back one step.

---

## engine config

### engine config validate

```console
$ engine config validate --help
Usage: engine config validate [OPTIONS] {path}

  Validate PATH and print its config hash (environment variables may be
  unset).

Arguments:
  path <path>  [required]

Options:
  --help  Show this message and exit.
```

Parses and validates the YAML against the version 2 models and prints the pipeline id, entity
count and **config hash** (SHA-256 of the YAML before `${ENV}` substitution, so secrets do not
change it). Environment variables may be unset here.

```console
$ engine config validate specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
e1_p1_core_banking: 8 entities, hash be1578b0b5c462554d71ff7f5f3ba826379c0d8c6dbcd86f1e7966dc8e8d942e
```

An invalid file exits 4 with one line per problem, each naming the field path:

```console
$ engine config validate /tmp/bad.yaml
invalid pipeline config:
  pipeline.id: Value error, pipeline id 'Bad-Id' must be lower_snake_case
  source: Value error, a postgres source needs connection, schema
  entities: List should have at least 1 item after validation, not 0
```

`specs/E1-uae-bank/P5-counterparty-master/match/pipeline.yaml` is **not** a version 2 pipeline
config (it is the matching config, read by `engine match run`), so `engine config validate`
rejects it. See [Configuration reference](configuration-reference.md#match-config-p5).

### engine config apply

```console
$ engine config apply --help
Usage: engine config apply [OPTIONS] {path}

  Validate PATH and write it into ctl.pipeline, pipeline_entity, column_map,
  quality_rule.

Arguments:
  path <path>  [required]

Options:
  --dsn <str>      Postgres DSN; defaults to E1BANK_DSN
  --create-tables  also create or evolve each entity's tables
  --help           Show this message and exit.
```

Validates the file and upserts `ctl.pipeline`, `ctl.pipeline_entity`, `ctl.column_map` and
`ctl.quality_rule` in one transaction. Idempotent. Entities removed from the YAML are disabled,
not deleted, so their watermarks survive. `--create-tables` also runs `engine tables ensure`.

```console
$ engine config apply specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
applied e1_p1_core_banking: 8 entities, 64 columns, 10 rules (hash be1578b0b5c4)
```

The "rules" count is the inline `rules:` shorthands on columns, not the `quality.yaml` rules.

---

## engine tables

### engine tables ensure

```console
$ engine tables ensure --help
Usage: engine tables ensure [OPTIONS] {path}

  Create or evolve every entity's bronze, silver, staging, quarantine and gold
  tables.

Arguments:
  path <path>  [required]

Options:
  --dsn <str>  Postgres DSN; defaults to E1BANK_DSN
  --help       Show this message and exit.
```

Creates or evolves (adds new columns to) every entity's bronze, silver, stage and quarantine
table, then runs each gold table's `ddl` file. Safe to repeat. Mostly used for API and file
pipelines (P2, P5 GLEIF); P1 creates its tables during `engine run`.

```console
$ engine tables ensure specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml
complaint: created 4, columns added 0
```

---

## engine pipeline

Runs pipelines whose source is `http_json` or `file` (CFPB, FDIC, DLD, GLEIF). These are the
same functions the Airflow task callables in `e1/p2/*.py` and `e1/p5/gleif.py` call.

### engine pipeline entity

```console
$ engine pipeline entity --help
Usage: engine pipeline entity [OPTIONS] {path} {entity}

  Extract ENTITY into bronze and load silver; exits with the run's return
  code.

Arguments:
  path <path>   [required]
  entity <str>  [required]

Options:
  --mode <str>         api (http settings) or bulk (full file)  [default: api]
  --start <str>        interval start (ISO)
  --end <str>          interval end (ISO)
  --dsn <str>          Postgres DSN; defaults to E1BANK_DSN
  --allow-bulk-reload  load a bulk file into a non-empty silver table
  --help               Show this message and exit.
```

Applies the config, ensures the tables, then extracts one entity into bronze (raw JSON in a
`payload` column) and loads silver, recording one `ctl.run`. Prints
`run <id>: code N, landed N, merged N, quarantined N`.

| Option | Meaning |
|---|---|
| `PATH` | `pipeline.yaml` |
| `ENTITY` | Entity name from the config, for example `complaint` |
| `--mode api` | Read the HTTP endpoint (`source.http` merged with the entity's `http`) |
| `--mode bulk` | Read the full file (`source.bulk` merged with the entity's `bulk`), for first loads |
| `--start`, `--end` | The interval to read (ISO date or datetime). With only `--end`, start = end. Used by `date_slicing`. |
| `--dsn` | Warehouse database |
| `--allow-bulk-reload` | Allow a bulk load into a silver table that already has rows |

Example (first full load of CFPB complaints; needs network access to
`files.consumerfinance.gov`, not run here):

```bash
engine pipeline entity specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml complaint --mode bulk
```

**Exit code.** The run's return code.

### engine pipeline gold

```console
$ engine pipeline gold --help
Usage: engine pipeline gold [OPTIONS] {path}

  Refresh the pipeline's gold tables from silver rows changed since the last
  gold run.

Arguments:
  path <path>  [required]

Options:
  --dsn <str>  Postgres DSN; defaults to E1BANK_DSN
  --help       Show this message and exit.
```

Runs every gold table's `build` SQL file (with `%(since_run_id)s` and `%(run_id)s`) when a silver
table has rows from a newer run than the last gold run; otherwise records code 2.

```console
$ engine config apply specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml
applied e1_p2_cfpb: 1 entities, 19 columns, 0 rules (hash 726119abe3bb)
$ engine pipeline gold specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml
gold run 9: code 2
```

**What can go wrong.** Running it before the pipeline exists in `ctl.pipeline` prints
``pipeline gold failed: pipeline 'e1_p2_cfpb' is not registered in ctl.pipeline: run `engine
config apply ...` (or `engine pipeline entity`) first`` and exits 4; before the silver tables
exist it names `engine pipeline entity` or `engine tables ensure`. No run is opened.

---

## engine backfill

Backfills reload a date range, one interval per day, tracked in `ctl.backfill` and
`ctl.backfill_interval` (created on first use). The full procedure is in
[docs/e1/runbooks/backfill.md](../e1/runbooks/backfill.md) and the
[operations manual](operations-manual.md).

### engine backfill create

```console
$ engine backfill create --help
Usage: engine backfill create [OPTIONS]

  Register a backfill: one pending interval per day. Prints the matching
  Airflow command.

Options:
  --dag-id <str>              DAG to backfill  [required]
  --from-date <str>           First day, YYYY-MM-DD  [required]
  --to-date <str>             Last day, YYYY-MM-DD  [required]
  --max-parallel <int range>  [default: 3; 1<=x<=16]
  --requested-by <str>        Who asked (default: $USER)
  --notes <str>               Why this backfill
  --target-dsn <str>          Warehouse database (default: E1BANK_DSN)
  --help                      Show this message and exit.
```

Registers the backfill with one `pending` interval per day (days in the DAG's timezone, stored in
UTC) and prints the matching Airflow command.

```console
$ engine backfill create --dag-id e1_cfpb_daily --from-date 2026-11-01 --to-date 2026-11-03 --max-parallel 2 --notes docs-walkthrough
backfill 1 registered
run it in Airflow: airflow backfill create --dag-id e1_cfpb_daily --from-date 2026-11-01 --to-date 2026-11-03 --max-active-runs 2
or locally:       engine backfill run 1 --task <module.callable>
```

### engine backfill run

```console
$ engine backfill run --help
Usage: engine backfill run [OPTIONS] {backfill_id}

  Run the backfill's intervals through a task callable, up to max_parallel at
  once.

Arguments:
  backfill_id <int>  Backfill id from `backfill create`  [required]

Options:
  --task <str>                Dotted DAG task callable, e.g. e1.p2.cfpb.load
                              [required]
  --only-failed               Rerun failed only
  --max-parallel <int range>  [1<=x<=16]
  --target-dsn <str>          Warehouse database (default: E1BANK_DSN)
  --help                      Show this message and exit.
```

Runs the pending and failed intervals (only failed with `--only-failed`) through a task callable,
`max_parallel` at a time. Each call gets `interval_start`, `interval_end` and `dsn`. Any function
named in an `airflow/config/dags/*.yaml` `callable:` works, for example
`e1.p2.cfpb.load_complaints`. Prints the backfill status line.

**Exit code.** 0 when no interval failed, else 4. `--task` without a module prints
`--task is module.callable` (exit 64).

### engine backfill record

```console
$ engine backfill record --help
Usage: engine backfill record [OPTIONS] {backfill_id}

  Record one interval's outcome (for intervals run by Airflow).

Arguments:
  backfill_id <int>  [required]

Options:
  --interval-start <str>     ISO timestamp  [required]
  --return-code <int range>  [0<=x<=4; required]
  --error <str>              Error text for a failure
  --target-dsn <str>         Warehouse database (default: E1BANK_DSN)
  --help                     Show this message and exit.
```

Records one interval's outcome, for intervals Airflow ran. Return code 0 or 1 gives `succeeded`,
2 gives `no_new_data`, 3 or 4 gives `failed`.

```console
$ engine backfill record 1 --interval-start 2026-11-01T00:00:00+04:00 --return-code 0
interval 2026-11-01T00:00:00+04:00: succeeded
```

### engine backfill status

```console
$ engine backfill status --help
Usage: engine backfill status [OPTIONS] {backfill_id}

  Show a backfill and every interval's outcome; failed ones are the rerun
  list.

Arguments:
  backfill_id <int>  [required]

Options:
  --target-dsn <str>  Warehouse database (default: E1BANK_DSN)
  --help              Show this message and exit.
```

```console
$ engine backfill status 1
backfill 1 e1_cfpb_daily 2026-11-01..2026-11-03: running (1/3 done, 0 failed, max 2 parallel, duplicate keys 0)
  2026-10-31T20:00:00+00:00  succeeded    code 0
  2026-11-01T20:00:00+00:00  pending      code -
  2026-11-02T20:00:00+00:00  pending      code -
```

Backfill statuses: `planned`, `running`, `succeeded`, `partial`, `failed`. Interval statuses:
`pending`, `running`, `succeeded`, `no_new_data`, `failed`. Columns are in the
[control schema reference](control-schema-reference.md).

### engine backfill list

```console
$ engine backfill list --help
Usage: engine backfill list [OPTIONS]

  List recent backfills, newest first.

Options:
  --dag-id <str>
  --limit <int range>  [default: 20; 1<=x<=500]
  --target-dsn <str>   Warehouse database (default: E1BANK_DSN)
  --help               Show this message and exit.
```

```console
$ engine backfill list
backfill 1 e1_cfpb_daily 2026-11-01..2026-11-03: planned (0/3 done, 0 failed, max 2 parallel, duplicate keys -)
```

### engine backfill verify

```console
$ engine backfill verify --help
Usage: engine backfill verify [OPTIONS] {backfill_id}

  Count duplicate natural keys in the loaded tables and store the total on the
  backfill.

Arguments:
  backfill_id <int>  [required]

Options:
  --table <list[str]>  schema.table:key1,key2 (repeatable)  [required]
  --target-dsn <str>   Warehouse database (default: E1BANK_DSN)
  --help               Show this message and exit.
```

Counts duplicate natural keys in each `--table schema.table:key1,key2` and stores the total on
the backfill (`duplicate_keys`).

```console
$ engine backfill verify 1 --table silver.transaction:trans_id
duplicate natural keys: 0
```

**Exit code.** 0 when there are no duplicates, 3 otherwise. A `--table` without `:keys` exits 64.

---

## engine replay

Replays the Berka bank (PKDD'99 files) into the `src` schema one day at a time, so P1 has a live,
changing source. Dates are shifted by 28 years (1993-1998 becomes 2021-2026). Each command logs
at INFO level, so some lines appear twice (log line and printed line).

### engine replay init

```console
$ engine replay init --help
Usage: engine replay init [OPTIONS]

  Stage the eight Berka files and set the replay clock to the day before the
  first account.

Options:
  --data-dir <dir>  [required]
  --reset           Wipe src and staging first
  --dsn <str>       Postgres DSN (default: $E1BANK_DSN)
  --help            Show this message and exit.
```

Loads the eight `.asc` files (`account`, `card`, `client`, `disp`, `district`, `loan`, `order`,
`trans`) from `--data-dir` into the `replay` staging schema and sets `src.replay_clock` to the
day before the first account. `--reset` wipes `src` and staging first.

```console
$ engine replay init --data-dir tests/e1/replay/fixtures
replay staged: {'district': 2, 'account': 3, 'client': 4, 'disposition': 4, 'standing_order': 2, 'transaction': 11, 'loan': 2, 'card': 1}
district                2
account                 3
client                  4
disposition             4
standing_order          2
transaction            11
loan                    2
card                    1
```

### engine replay advance

```console
$ engine replay advance --help
Usage: engine replay advance [OPTIONS]

  Replay the next N days into src (one transaction per day).

Options:
  --days <int range>  Replay days to move forward  [default: 1; x>=1]
  --dsn <str>         Postgres DSN (default: $E1BANK_DSN)
  --help              Show this message and exit.
```

```console
$ engine replay advance --days 3
replayed 2021-01-01 to 2021-01-03
replayed 3 day(s): 2021-01-01 to 2021-01-03
```

At the last staged day it prints `nothing to replay: the clock is at the last staged day`.

### engine replay prune-outbox

```console
$ engine replay prune-outbox --help
Usage: engine replay prune-outbox [OPTIONS]

  Delete outbox events older than N replay days (Debezium has already
  published them).

Options:
  --older-than-days <int range>  Keep this many replay days  [default: 7;
                                 x>=0]
  --dsn <str>                    Postgres DSN (default: $E1BANK_DSN)
  --help                         Show this message and exit.
```

Deletes `src.outbox` events older than N replay days. Only prune after Debezium (P4) has
published them; see the [P4 guide](pipelines/p4-streaming-and-cdc.md).

### engine replay status

```console
$ engine replay status --help
Usage: engine replay status [OPTIONS]

  Show the replay clock and how much is left.

Options:
  --dsn <str>  Postgres DSN (default: $E1BANK_DSN)
  --help       Show this message and exit.
```

```console
$ engine replay status
replay date      2021-01-03
staged range     2021-01-01 to 2021-03-05
days remaining   61
transactions     4 of 11
```

All `replay` commands turn a replay error (for example, `init` not run yet) into a usage error
(exit 64).

---

## engine fx

### engine fx bootstrap

```console
$ engine fx bootstrap --help
Usage: engine fx bootstrap [OPTIONS]

  Load ECB USD and CZK rates and derive AED rates for every calendar day.

Options:
  -p, --pipeline <file>  pipeline.yaml  [required]
  --csv <file>           ECB csvdata file (offline)
  --start <str>          First day, YYYY-MM-DD
  --end <str>            Last day, YYYY-MM-DD
  --target-dsn <str>     Where silver and gold live
  --help                 Show this message and exit.
```

Loads ECB USD and CZK reference rates (from the ECB data API, or from `--csv` offline), derives
AED through the USD peg, and fills every calendar day (weekends and holidays carry the last
rate forward) into `silver.fx_rate_daily`. Default range: `e1.p1.fx.DEFAULT_START` to
`DEFAULT_END`. `gold facts` needs these rates for `amount_aed`.

```console
$ engine fx bootstrap -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml --csv /tmp/wa_run/ecb_synth.csv --start 2021-01-01 --end 2022-12-31
run 1: 1088 ECB observations, 2190 daily rows, inserted 2190, updated 0
```

**Exit code.** The run's return code (0), or 4 (`fx bootstrap failed: ...`). A `--start` or
`--end` that is not `YYYY-MM-DD` exits 64.

---

## engine gold

P1 gold builds outside `engine run`, used by the `e1_gold_daily` DAG. Both take the same pipeline
lock as `engine run`, so they never overlap with it.

### engine gold dims

```console
$ engine gold dims --help
Usage: engine gold dims [OPTIONS]

  Build dim_date, dim_district, dim_client and dim_account (SCD Type 1).

Options:
  -p, --pipeline <file>  pipeline.yaml  [required]
  --as-of <str>          Age-band date (default: replay clock)
  --target-dsn <str>     Where silver and gold live
  --help                 Show this message and exit.
```

Builds `gold.dim_date`, `gold.dim_district`, `gold.dim_client` and `gold.dim_account` (SCD Type
1, with unknown and inferred members) from the SQL in `sql/e1/p1/gold/refresh/`.

```console
$ engine gold dims -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
run 6 (as of 2021-02-02)
010_dim_date           gold.dim_date      inserted      0  updated      0  inferred    0
020_dim_district       gold.dim_district  inserted      0  updated      0  inferred    0
030_dim_client         gold.dim_client    inserted      0  updated      0  inferred    0
040_inferred_owners    gold.dim_client    inserted      0  updated      0  inferred    0
050_dim_account        gold.dim_account   inserted      0  updated      0  inferred    0
```

**Exit code.** The run's return code (0); 2 when another run holds the lock
(`gold dims skipped: ...`); 4 on failure.

### engine gold facts

```console
$ engine gold facts --help
Usage: engine gold facts [OPTIONS]

  Bring fact_transaction, the balance and loan snapshots and agg_account_month
  up to date.

Options:
  -p, --pipeline <file>  pipeline.yaml  [required]
  --as-of <str>          Snapshot the balances up to this day (default: replay
                         clock)
  --target-dsn <str>     Where silver and gold live
  --help                 Show this message and exit.
```

Brings `gold.fact_transaction`, `gold.fact_account_balance_daily`, `gold.fact_loan` and
`gold.agg_account_month` up to date with silver runs since the last facts build (SQL in
`sql/e1/p1/gold/facts/`), then reconciles silver and gold row counts and totals.

```console
$ engine gold facts -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
run 7 (no silver runs after 4, snapshot through 2021-02-02): return code 2
010_touched_transactions         _tx_touched                                 0
020_inferred_accounts            gold.dim_account                            0
050_snapshot_ranges              _snap_range                                 0
030_fact_transaction_delete      gold.fact_transaction                       0
040_fact_transaction_upsert      gold.fact_transaction                       0
045_fact_transaction_realign     gold.fact_transaction                       0
055_snapshot_drop_deleted        gold.fact_account_balance_daily             0
060_snapshot_delete              gold.fact_account_balance_daily             0
070_snapshot_insert              gold.fact_account_balance_daily             0
080_fact_loan_upsert             gold.fact_loan                              0
085_fact_loan_delete             gold.fact_loan                              0
090_agg_month_delete             gold.agg_account_month                      0
092_agg_month_drop_deleted       gold.agg_account_month                      0
095_agg_month_insert             gold.agg_account_month                      0
reconcile transaction      silver         9          25,152.50  gold         9          25,152.50  matches
reconcile account_balance  silver         3          23,852.50  gold         3          23,852.50  matches
```

"no silver runs after 4" means nothing new since run 4 (that is why the code is 2); with new
silver runs the line reads `silver runs 5..7`.

**Exit code.** The run's return code: 0, 1, 2 (nothing new, or the lock is held), 3 on a
reconciliation mismatch, 4 on failure.

---

## engine match

P5 counterparty matching. Its config is
`specs/E1-uae-bank/P5-counterparty-master/match/pipeline.yaml` (fixed path; there is no option to
change it). Details are in the [P5 guide](pipelines/p5-counterparty-golden-records.md).

### engine match run

```console
$ engine match run --help
Usage: engine match run [OPTIONS]

  Run the full matching pipeline once; exits with its return code.

Options:
  --dsn <str>  Postgres DSN (default: E1BANK_DSN)
  --help       Show this message and exit.
```

Runs the matching steps once, each logged in `ctl.step_log`: `lock`, `standardise`, `block`,
`score`, `decide` (reviewer decisions), `cluster`, `review` (queue), `golden` (survivorship and
SCD Type 2) and `metrics`. It creates its tables from `sql/e1/p5/ddl/` first. Sources whose silver
table does not exist yet are skipped with a warning.

```console
$ engine match run
match source fdic skipped: silver.bank_institution does not exist
match source gleif skipped: silver.lei_entity does not exist
match source dld_developer skipped: silver.v_p5_dld_developer does not exist
match source dld_office skipped: silver.v_p5_dld_broker does not exist
run 13: return code 2
```

**Exit code.** The run's return code.

### engine match review

```console
$ engine match review --help
Usage: engine match review [OPTIONS] COMMAND [ARGS]...

  Work the match review queue

Options:
  --help  Show this message and exit.

Commands:
  list    Show reviews, highest score first.
  accept  The two records are the same counterparty.
  reject  The two records are different counterparties (splits them on...
  undo    Withdraw this review's decision; the pair goes back to its score.
```

```console
$ engine match review list --help
Usage: engine match review list [OPTIONS]

  Show reviews, highest score first.

Options:
  --status <str>       open, decided or expired  [default: open]
  --limit <int range>  [default: 50; x>=1]
  --dsn <str>          Postgres DSN (default: E1BANK_DSN)
  --help               Show this message and exit.
```

```console
$ engine match review list
no open reviews
```

Each row shows review id, score, queue reason and the two records as `source:name`.

```console
$ engine match review accept --help
Usage: engine match review accept [OPTIONS] {review_id}

  The two records are the same counterparty.

Arguments:
  review_id <int>  [required]

Options:
  --by <str>      Reviewer name (default: the OS user)
  --reason <str>  Why; required  [required]
  --dsn <str>     Postgres DSN (default: E1BANK_DSN)
  --help          Show this message and exit.
```

```console
$ engine match review reject --help
Usage: engine match review reject [OPTIONS] {review_id}

  The two records are different counterparties (splits them on the next run).

Arguments:
  review_id <int>  [required]

Options:
  --by <str>      Reviewer name (default: the OS user)
  --reason <str>  Why; required  [required]
  --dsn <str>     Postgres DSN (default: E1BANK_DSN)
  --help          Show this message and exit.
```

```console
$ engine match review undo --help
Usage: engine match review undo [OPTIONS] {review_id}

  Withdraw this review's decision; the pair goes back to its score.

Arguments:
  review_id <int>  [required]

Options:
  --by <str>      Reviewer name (default: the OS user)
  --reason <str>  Why; required  [required]
  --dsn <str>     Postgres DSN (default: E1BANK_DSN)
  --help          Show this message and exit.
```

`accept` records a `match` decision, `reject` a `no_match` decision (the pair is split on the
next `match run`), `undo` withdraws a decision. `--reason` is required; `--by` defaults to the
OS user. A refused decision (for example, the review is already decided) prints
`refused: ...` and exits 64.

Before the first `engine match run` (which creates the review tables), `review list` prints
``no review queue yet: ctl.match_review is created by the first `engine match run` `` and exits 0;
`accept`, `reject` and `undo` print the same after `refused:` and exit 64. An unexpected error
in `match run` closes its run with code 4 and exits 4.

---

## engine version

```console
$ engine version --help
Usage: engine version [OPTIONS]

  Print the de_core version.

Options:
  --help  Show this message and exit.
```

```console
$ engine version
0.1.0
```

---

## de-inspect

The Pipeline Inspector: a read-only web app and API over `ctl` and the layer tables. Screens and
settings are in the [inspector user guide](inspector-user-guide.md); the API contract is in
[docs/inspector/SPEC.md](../inspector/SPEC.md).

```console
$ de-inspect --help
Usage: de-inspect [OPTIONS] COMMAND [ARGS]...

  Pipeline Inspector (read-only API and demo database)

Options:
  --install-completion  Install completion for the current shell.
  --show-completion     Show completion for the current shell, to copy it or
                        customize the installation.
  --help                Show this message and exit.

Commands:
  demo   Build the demo database on DSN by running the real engine over...
  serve  Serve the API at /api/v1/inspect (and the built app at /inspect...
```

### de-inspect demo

```console
$ de-inspect demo --help
Usage: de-inspect demo [OPTIONS]

  Build the demo database on DSN by running the real engine over the fixture
  bank.

Options:
  --dsn <str>             target database (must be empty)  [required]
  --create / --no-create  create the database if missing  [default: no-create]
  --p2 / --no-p2          also run the P2 FDIC pipeline offline  [default: p2]
  --repo-root <path>      repo with specs/ and tests/ fixtures
  --help                  Show this message and exit.
```

Builds a demo database by running the **real** engine over the Berka fixture bank
(`tests/e1/replay/fixtures`) with synthetic ECB rates, plus the P2 FDIC pipeline from recorded
responses (`tests/e1/p2/fixtures`, no network). It includes failed, resumed, skipped, quarantine,
backfill and rebuild runs. The target database must be empty (no `ctl.run`); `--create` creates
it, which needs a role allowed to `CREATE DATABASE`.

```console
$ make inspect-demo INSPECT_DEMO_DSN=postgresql://postgres@localhost:5433/e1_inspect_demo
de-inspect demo --dsn postgresql://postgres@localhost:5433/e1_inspect_demo --create
WARNING:de_core.engine.run:pipeline locked; run skipped
...
P1 runs [2, 3, 4, 5, 6, 7, 9, 10, 11]; failed 4; resumed 5;
skipped 6; quarantine 7;
backfill 9; rebuild 10
P2 runs [12, 13, 14]; backfills [1, 2]
```

It took about 30 seconds. **Exit code** 0, or 4 (`error: ...`) when the database is not empty or
the fixtures are missing.

### de-inspect serve

```console
$ de-inspect serve --help
Usage: de-inspect serve [OPTIONS]

  Serve the API at /api/v1/inspect (and the built app at /inspect when
  present).

Options:
  --host <str>            interface to bind  [default: 127.0.0.1]
  --port <int>            port to listen on  [default: 8090]
  --dsn <str>             database to inspect (default: INSPECT_DSN, else E1BANK_DSN)
  --reload / --no-reload  reload on code changes (development)  [default: no-
                          reload]
  --help                  Show this message and exit.
```

Serves the API at `/api/v1/inspect` and, when `inspector/dist` exists (`make inspect-app`), the
app at `/inspect/`. Needs the `api` extra (uvicorn); without it, it prints
`install the api extra: pip install -e ".[api]"` and exits 4. `--dsn` overrides `INSPECT_DSN`.

```console
$ INSPECT_DSN=postgresql://postgres@localhost:5433/e1_inspect_demo de-inspect serve --port 8197 &
INFO:     Uvicorn running on http://127.0.0.1:8197 (Press CTRL+C to quit)
$ curl -s localhost:8197/api/v1/inspect/health
{"status":"ok","db":"ok","version":"0.1.0"}
```

---

## python -m entry points

These modules have their own command lines. Run them from the repository root.

### Catalog, contracts and governance generators

The single source for column metadata is `e1/catalog/columns.py`. These commands generate files
from it; each `--check` exits 1 when a generated file is stale, which CI runs.

```console
$ python -m e1.catalog.generate --help
usage: generate.py [-h] [--check]

Generate catalog artifacts from `e1.catalog.columns`. python -m e1.catalog.generate # write all
generated files python -m e1.catalog.generate --check # exit 1 if any generated file is stale

options:
  -h, --help  show this help message and exit
  --check     fail if generated files are stale
```

```console
$ python -m e1.catalog.export --help
usage: export.py [-h] --dsn DSN [--out OUT] [--table TABLE]

Export local silver and gold tables to Parquet, one directory per table. python -m
e1.catalog.export --dsn "$E1BANK_DSN" --out data/export Writes
<out>/<schema>/<table>/part-00000.parquet with column types taken from the catalog, so Databricks
loads them with the intended Delta schema (see spark/e1_p6/src/load_delta.py). Needs pyarrow (`pip
install pyarrow`).

options:
  -h, --help     show this help message and exit
  --dsn DSN
  --out OUT
  --table TABLE  schema.name; repeat; default all
```

```console
$ python -m e1.contracts.generate --help
usage: generate.py [-h] [--check]

Generate one Open Data Contract Standard (ODCS) file per gold table from the catalog. python -m
e1.contracts.generate # write contracts/e1/<table>.odcs.yaml python -m e1.contracts.generate
--check # exit 1 if any contract is stale or missing Everything except the contract version and
freshness promise (e1/contracts/versions.py) comes from e1/catalog/columns.py, so a catalog change
shows up as a contract diff in the PR.

options:
  -h, --help  show this help message and exit
  --check     fail if contracts are stale
```

```console
$ python -m e1.contracts.compat --help
usage: compat.py [-h] --base BASE

Classify contract changes against the PR base branch and enforce version bumps. python -m
e1.contracts.compat --base origin/epic/e1 Breaking (needs a major version bump): table or column
removed, column renamed (shows as a removal), type changed or narrowed, a column made required, a
new required column, a required column made optional, primary key changed, contract removed. Non-
breaking: nullable column added, type widened, description, tags or classification changed. A
breaking change without a major bump fails; so does a version that goes down.

options:
  -h, --help   show this help message and exit
  --base BASE  git ref of the PR base, e.g. origin/epic/e1
```

```console
$ python -m e1.governance.policy --help
usage: policy.py [-h] [--check]

Generate Unity Catalog governance SQL from the single-source catalog. python -m
e1.governance.policy # write spark/e1_p6/sql/governance.sql python -m e1.governance.policy --check
# exit 1 if the file is stale The generated file keeps the catalog as the placeholder
``{{catalog}}`` so one file serves ``e1_bank_dev`` and ``e1_bank_prod``; `render()` substitutes it
at apply time.

options:
  -h, --help  show this help message and exit
  --check     fail if the file is stale
```

```console
$ python -m e1.recovery.gov_tables --help
usage: gov_tables.py [-h] [--check]

Single source for the recovery log tables in the ``gov`` schema. ``python -m
e1.recovery.gov_tables`` writes ``spark/e1_p6/sql/recovery.sql``; ``--check`` fails if that file
is stale (a test runs it in CI).

options:
  -h, --help  show this help message and exit
  --check     fail if recovery.sql is stale
```

```console
$ python -m e1.serving.segments --help
usage: segments.py [-h] [--check]

SQL for gold.agg_customer_segment (P6 columns tab), for Postgres and Databricks.

options:
  -h, --help  show this help message and exit
  --check     fail if generated SQL is stale
```

`python -m e1.contracts.policy` takes no options and checks the contract policy. Exit 0 when it
passes, 1 on any violation; `--help` prints the checks (P01 to P05) and exits 0 without running
them; an unknown option exits 64:

```console
$ python -m e1.contracts.policy
policy ok: 18 tables, 8 contracts
```

### Recovery jobs (Databricks)

`e1.recovery.cli` is what the P6 Databricks tasks (`spark/e1_p6/src/backup.py`, `retention.py`,
`restore_drill.py`) call. Every command needs a Spark session with Unity Catalog, so it does not
run locally.

```console
$ python -m e1.recovery.cli --help
Usage: python -m e1.recovery.cli [OPTIONS] COMMAND [ARGS]...

  Epic 1 recovery: backups, retention, restore drills

Options:
  --install-completion  Install completion for the current shell.
  --show-completion     Show completion for the current shell, to copy it or
                        customize the installation.
  --help                Show this message and exit.

Commands:
  backup     Deep-clone every gold table, then drop expired clones.
  retention  Purge rows past their retention class; dry run unless...
  drill      Restore tables from their latest clone, verify and time...
```

```console
$ python -m e1.recovery.cli backup --help
Usage: python -m e1.recovery.cli backup [OPTIONS]

  Deep-clone every gold table, then drop expired clones.

Options:
  --catalog <str>    e1_bank_dev or e1_bank_prod  [required]
  --keep-days <int>  Nightly clones to keep  [default: 7]
  --help             Show this message and exit.
```

```console
$ python -m e1.recovery.cli retention --help
Usage: python -m e1.recovery.cli retention [OPTIONS]

  Purge rows past their retention class; dry run unless --execute.

Options:
  --catalog <str>        [required]
  --dry-run / --execute  Count only (default)  [default: dry-run]
  --help                 Show this message and exit.
```

```console
$ python -m e1.recovery.cli drill --help
Usage: python -m e1.recovery.cli drill [OPTIONS]

  Restore tables from their latest clone, verify and time them; fail if any
  check fails.

Options:
  --catalog <str>      [required]
  --table <list[str]>  Tables to restore
  --help               Show this message and exit.
```

`drill` exits 1 when any restored table fails its checks.

### Streaming tools (P4)

The P4 scripts live in `streaming/` and are covered in the
[P4 guide](pipelines/p4-streaming-and-cdc.md). They need the `stream` extra and the stream compose
stack.

| Module | Does |
|---|---|
| `python -m streaming.create_topics` | Create or converge the topics in `streaming/topics.yaml` |
| `python -m streaming.rabbit_setup` | Apply RabbitMQ definitions |
| `python -m streaming.register_connectors` | Register the Debezium connectors and wait until RUNNING |
| `python -m streaming.register_schemas` | Register the outbox Avro schemas (BACKWARD) |
| `python -m streaming.slot_guard` | Check logical replication slots; exits 2 on a critical slot |
| `python -m streaming.smoke` / `streaming.cdc_smoke` | End-to-end checks; they take no options. `--help` prints what they check and exits 0 without connecting; an unknown option exits 64 |
| `python -m streaming.alerts_consumer` | Reference consumer for `alerts.notify` |
| `python -m streaming.coinbase.producer` | Coinbase trades to Kafka |
| `python -m streaming.ops.consumer_lag`, `.gaps`, `.latency`, `.reconcile`, `.scheduler`, `.balance_drill`, `.price_e2e` | Stream operations and drills (`price_e2e` takes no options; `--help` exits 0 without connecting) |

---

## Makefile targets

Every target, with what `make -n` prints (the commands it runs).

| Target | Runs (`make -n`) | Notes |
|---|---|---|
| `install` | `pip install -e ".[dev,api]"` then `pre-commit install` | The same extras CI installs; `api` is what `de-inspect serve` and the gold API need |
| `lint` | `ruff check .` then `ruff format --check .` | Same as CI |
| `format` | `ruff check --fix .` then `ruff format .` | Rewrites files |
| `types` | `mypy` | Strict, packages `de_core` and `e1`, `python_version = 3.12` (as CI) |
| `test` | `pytest` | Database tests use `E1_TEST_DSN` or start a temporary Postgres 16 cluster |
| `test-slow` | `pytest --run-slow` | Also runs tests marked `slow` (full Berka data needs `BERKA_DATA_DIR`) |
| `up` | `docker compose up -d` | Base Postgres 16 only (`docker-compose.yml`) |
| `down` | `docker compose down` | Keeps the `pgdata` volume |
| `inspect-app` | `cd inspector && npm ci && npm run build` | Builds `inspector/dist` |
| `inspect-demo` | `de-inspect demo --dsn postgresql://postgres@localhost:5432/e1_inspect_demo --create` | Override with `make inspect-demo INSPECT_DEMO_DSN=...` |
| `inspect` | `cd inspector && npm ci && npm run build` then `INSPECT_DSN=<INSPECT_DSN, else $E1BANK_DSN, else postgresql://e1bank:e1bank@localhost:5432/e1bank> de-inspect serve --port 8090` | Override with `make inspect INSPECT_DSN=...` |
| `inspect-up` | `docker compose -f docker-compose.yml -f docker-compose.inspector.yml up -d --build inspector` | Inspector in Docker on port 8090 |
| `assist-install` | `pip install -e ".[dev,api,assist]"` | Assist's extra on top of `install`; `de-assist` is in the [Assist user guide](assist-user-guide.md#12-cli-reference) |
| `assist-index` | `de-assist index` | Indexes the docs corpus into Qdrant (profile and keys from the environment) |
| `assist-up` | `docker compose -f docker-compose.yml -f docker-compose.inspector.yml -f docker-compose.assist.yml up -d --build qdrant inspector` | Qdrant plus the Inspector with `/api/v1/assist` |
| `assist-demo` | `de-assist --qdrant-path ~/.cache/de_assist/qdrant-offline index`, `ask`, `queries run`, `recipe run --scheduled`, `analyses list`, offline on `INSPECT_DEMO_DSN` | Run `make inspect-demo` first |

Two Makefile variables have defaults you can override on the command line:

| Variable | Default |
|---|---|
| `INSPECT_DSN` | `$E1BANK_DSN` from the environment, else `postgresql://e1bank:e1bank@localhost:5432/e1bank` (the `.env.example` value) |
| `INSPECT_DEMO_DSN` | `postgresql://postgres@localhost:5432/e1_inspect_demo` |

**What can go wrong.**

| Target | Symptom | Fix |
|---|---|---|
| `up`, `inspect-up` | `failed to connect to the docker API` | Start Docker; or use a local Postgres (see [Getting started](getting-started.md#option-b-a-local-postgres-without-docker)) |
| `inspect-demo` | `error: the database already has a ctl schema` | Drop the demo database or pick a new name |
