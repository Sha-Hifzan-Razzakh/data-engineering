# Configuration reference

Every configuration file and environment variable the repository reads, key by key: the
`pipeline.yaml` version 2 format, the source contract (`contract.yaml`), quality profiles
(`quality.yaml`), code maps (`code_map.yaml`), the P5 matching config, the Airflow DAG spec YAML
and pools, the Databricks bundle variables, the Terraform variables, and every environment
variable (including `.env.example` and the `INSPECT_*` settings). For each key you get its type,
default, what reads it and an example copied from the repo. Terms such as watermark, bronze and
quarantine are in the [glossary](glossary.md).

## Contents

- [Where configuration lives](#where-configuration-lives)
- [pipeline.yaml (version 2)](#pipelineyaml-version-2)
  - [Loading rules](#loading-rules)
  - [Top level](#top-level)
  - [pipeline](#pipeline)
  - [source](#source)
  - [source.http and entity http](#sourcehttp-and-entity-http)
  - [source.bulk and entity bulk](#sourcebulk-and-entity-bulk)
  - [defaults](#defaults)
  - [entities](#entities)
  - [entities[].columns](#entitiescolumns)
  - [Transforms](#transforms)
  - [Inline rule shorthands](#inline-rule-shorthands)
  - [entities[].checks](#entitieschecks)
  - [gold](#gold)
  - [contract, quality, alerts](#contract-quality-alerts)
  - [How defaults resolve](#how-defaults-resolve)
- [contract.yaml (source contract)](#contractyaml-source-contract)
- [quality.yaml (quality profile)](#qualityyaml-quality-profile)
- [code_map.yaml](#code_mapyaml)
- [Match config (P5)](#match-config-p5)
- [DAG spec YAML (Airflow)](#dag-spec-yaml-airflow)
- [Airflow pools](#airflow-pools)
- [Databricks bundles](#databricks-bundles)
- [Terraform variables](#terraform-variables)
- [Environment variables](#environment-variables)
- [What can go wrong](#what-can-go-wrong)

## Where configuration lives

| File | Format / model | Read by | Validate with |
|---|---|---|---|
| `specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml` | pipeline v2, `de_core.config.models.PipelineConfig` | `engine run` and the other lifecycle commands | `engine config validate` |
| `specs/E1-uae-bank/P1-core-banking-batch/contract.yaml` | `de_core.silver.drift.SourceContract` | `engine run`, `engine silver`, `engine drift-check` | `engine drift-check` |
| `specs/E1-uae-bank/P1-core-banking-batch/quality.yaml` | `de_core.validate.models.QualityProfile` | `engine run`, `engine validate`, `engine silver`, `engine reprocess` | `engine validate` |
| `specs/E1-uae-bank/P1-core-banking-batch/code_map.yaml` | `domains:` mapping | `engine silver` (into `silver.code_map`) | `engine silver` |
| `specs/E1-uae-bank/P2-orchestration/{cfpb,fdic,dld}/pipeline.yaml` | pipeline v2 (`http_json` / `file` sources) | `engine pipeline entity\|gold`, `e1/p2/*.py` | `engine config validate` |
| `specs/E1-uae-bank/P5-counterparty-master/gleif/pipeline.yaml` | pipeline v2 (`file` source) | `e1/p5/gleif.py` | `engine config validate` |
| `specs/E1-uae-bank/P5-counterparty-master/match/pipeline.yaml` | `e1.p5.match_config.MatchConfig` (**not** pipeline v2) | `engine match run` | `python -c "from e1.p5.match_config import load_match_config; load_match_config()"` |
| `airflow/config/dags/*.yaml` | `e1.orchestration.dag_spec.DagSpec` | `airflow/dags/factory.py` | `pytest tests/e1/orchestration/test_dag_spec.py` (main CI), or the one-liner under [DAG spec YAML](#dag-spec-yaml-airflow) |
| `airflow/config/pools.json` | Airflow pool import | `airflow-init` service | `tests/airflow/test_compose.py` |
| `spark/e1_p3/databricks.yml`, `spark/e1_p6/databricks.yml` | Databricks Asset Bundle | `databricks bundle deploy` | `databricks bundle validate` |
| `infra/terraform/*.tf`, `infra/terraform/envs/*.tfvars` | Terraform | `terraform plan/apply` | `terraform validate` |
| `.env` (from `.env.example`) | `KEY=value` | Docker Compose; your shell | none |
| `streaming/topics.yaml`, `streaming/alerts.yaml`, `streaming/coinbase/config.yaml`, `streaming/connectors/*.json` | P4 formats | `streaming/*` scripts | see the [P4 guide](pipelines/p4-streaming-and-cdc.md) |

There is no ECB or Berka `pipeline.yaml` in `P2-orchestration/`: the ECB and Berka task
callables (`e1/p2/ecb.py`, `e1/p2/berka.py`) load the P1 config, which owns
`silver.fx_rate_daily` and the Berka entities.

---

## pipeline.yaml (version 2)

One file per pipeline. The engine reads everything it does from it: which tables to read, which
columns to take and how to map, cast and transform each one, how to filter at the source, how to
merge, where failing rows go and what to watch. No table or column name appears in engine code.

### Loading rules

`de_core.config.loader.load_config` reads a file in this order:

1. Parse YAML (must be a mapping).
2. Compute the **config hash**: SHA-256 of the document as sorted, compact JSON, **before**
   environment substitution. The hash identifies the config, not the secrets. It is stored in
   `ctl.pipeline.config_hash` and on every `ctl.run`.
3. Replace `${NAME}` and `${NAME:-default}` in every string with environment values. An unset
   variable without a default is an error (`environment variable NAME is not set`), except in
   `engine config validate`, `config apply` and `tables ensure`, which leave it as is.
4. Validate with pydantic. Errors print one line per field path, for example
   `entities.0.columns.2.target: ...`.

Rules that apply everywhere:

| Rule | Detail |
|---|---|
| Unknown keys | Rejected (`Extra inputs are not permitted`) at every level |
| Identifiers | Pipeline id, entity name, source table, column names, watermark column, primary key: `lower_snake_case` (`^[a-z_][a-z0-9_]*$`) |
| Qualified tables | `bronze`, `silver`, `route.quarantine`, `gold[].table`: `schema.table` in lower_snake_case |
| Durations | `30s`, `5m`, `1h`, `2d` (or anything pydantic reads as a timedelta) |
| SQL types | Plain types such as `bigint`, `text`, `char(2)`, `"numeric(12,2)"`, `"text[]"`; quote ones with commas or brackets |
| Calls | `transform` and `rules` entries look like `name` or `name(args)` |

### Top level

| Key | Type | Required | Default | Meaning |
|---|---|---|---|---|
| `version` | `2` | yes | | Format version; only 2 is accepted |
| `pipeline` | mapping | yes | | Identity, see [pipeline](#pipeline) |
| `source` | mapping | yes | | Where data comes from, see [source](#source) |
| `defaults` | mapping | no | all defaults | Settings every entity inherits, see [defaults](#defaults) |
| `entities` | list | yes (1+) | | One per source table or endpoint, see [entities](#entities) |
| `gold` | list | no | `[]` | Gold tables, see [gold](#gold) |
| `contract` | path | no | none | Source contract file, relative to this file |
| `quality` | path | no | none | Quality profile file, relative to this file |
| `alerts` | mapping | no | `{on_failure: [log], on_quality_breach: [log]}` | See [contract, quality, alerts](#contract-quality-alerts) |

### pipeline

| Key | Type | Default | Meaning |
|---|---|---|---|
| `id` | identifier | required | Pipeline id: the key in `ctl.pipeline`, `ctl.run`, the run lock and the inspector. Examples: `e1_p1_core_banking`, `e1_p2_cfpb` |
| `owner` | text | required | Owner, stored in `ctl.pipeline.owner` |
| `description` | text | none | Stored in `ctl.pipeline.description` |
| `tags` | list of text | `[]` | Shown by the inspector, for example `[epic:e1, domain:core-banking]` |

### source

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | `postgres`, `http_json`, `file` | required | Which extractor runs. `postgres`: `engine run` (P1). `http_json` and `file`: `engine pipeline entity` (P2, P5 GLEIF) |
| `connection` | DSN | none | Source database. **Required for `postgres`.** P1 uses `${E1BANK_DSN}` (the replay lives in the same database) |
| `schema` | identifier | none | Source schema. **Required for `postgres`** (P1: `src`) |
| `discovery.include_tables` | list of globs | `["*"]` | Tables to consider (shell-style match, `fnmatch`) |
| `discovery.exclude_tables` | list of globs | `[]` | Tables to skip. P1: `[replay_clock, outbox]` |
| `discovery.exclude_columns_matching` | list of regexes | `[]` | Columns to ignore everywhere. P1: `["^_"]` |
| `extraction.isolation` | `read_committed`, `repeatable_read`, `serializable` | `repeatable_read` | Snapshot isolation for the extract transaction (all entities read one snapshot) |
| `extraction.page_by` | list | `[updated_at, pk]` | Keyset paging order; `pk` expands to the primary key; the order always ends unique |
| `extraction.page_size` | int > 0 | `50000` | Rows per page |
| `http` | mapping | none | Default HTTP settings for every entity. **Required (with `base_url`) for `http_json`** |
| `bulk` | mapping | none | Default bulk-file settings for every entity |

P1 example:

```yaml
source:
  type: postgres
  connection: ${E1BANK_DSN}
  schema: src
  discovery:
    include_tables: ["*"]
    exclude_tables: [replay_clock, outbox]
    exclude_columns_matching: ["^_"]
  extraction:
    isolation: repeatable_read
    page_by: [updated_at, pk]
    page_size: 50000
```

### source.http and entity http

`source.http` gives defaults; each entity's `http` overrides them key by key (`params` and
`headers` are merged, entity values win). Used with `engine pipeline entity --mode api`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `base_url` | URL | none | Host, for example `https://api.fdic.gov/banks` |
| `endpoint` | path | none | Path under `base_url`. `base_url` and `endpoint` must both be set by the time an entity runs |
| `params` | mapping | `{}` | Query parameters sent on every request |
| `headers` | mapping | `{}` | Request headers (the repo sends a `User-Agent`) |
| `response_format` | `json`, `csv` | `json` | Body format |
| `records_path` | dotted path | none | Where the list of records sits in the response, for example `hits.hits` |
| `record_path` | dotted path | none | Inside each list item, where the record sits, for example `_source` |
| `total_path` | dotted path | none | The total record count the API reports, for example `hits.total.value` (used for reconciliation) |
| `auth` | mapping | none | See the auth table below |
| `pagination` | mapping | none (single page) | See the pagination table below |
| `date_slicing` | mapping | none | Read a date range in windows, see below |
| `rate_limit.per_second` | float > 0 | required if `rate_limit` set | Requests per second |
| `rate_limit.burst` | int >= 1 | `1` | Requests allowed at once |
| `concurrency` | int >= 1 | `1` | Parallel requests |
| `timeout` | seconds > 0 | `30.0` | Request timeout |
| `dedup_keys` | list | `[]` | Remove repeated records by these fields. Required when `date_slicing.overlap` is set |
| `field_map` | mapping | `{}` | `canonical_name: source.path`. Renames source fields to the names the columns read; dotted paths flatten nested objects. Unmapped fields are kept in bronze |

`auth`:

| Key | Default | Meaning |
|---|---|---|
| `kind` | `none` | `none`, `api_key`, `bearer`, `oauth_client_credentials` |
| `name` | `X-Api-Key` | Header or query parameter name (`api_key`) |
| `location` | `header` | `header` or `query` (`api_key`) |
| `value` | none | The key; required for `api_key` |
| `token` | none | Required for `bearer` |
| `token_url`, `client_id`, `client_secret` | none | Required for `oauth_client_credentials` |
| `scope` | none | OAuth scope |

Secrets come in through `${ENV}`; the DLD file shows the pattern:

```yaml
    auth:
      kind: oauth_client_credentials
      token_url: ${DUBAI_PULSE_TOKEN_URL:-https://api.dubaipulse.gov.ae/oauth/client_credential/accesstoken?grant_type=client_credentials}
      client_id: ${DUBAI_PULSE_CLIENT_ID:-}
      client_secret: ${DUBAI_PULSE_CLIENT_SECRET:-}
```

`pagination`:

| Key | Default | Meaning |
|---|---|---|
| `strategy` | `none` | `offset`, `page_number`, `cursor`, `none` |
| `page_size` | `100` | Records per page |
| `offset_param`, `limit_param` | `offset`, `limit` | Parameter names for `offset` |
| `page_param`, `size_param`, `start` | `page`, `per_page`, `1` | Parameter names and first page for `page_number` |
| `next_path` | none | Where the next cursor sits in the response; required for `cursor` |
| `cursor_param` | none | Parameter that carries the cursor |

`date_slicing`:

| Key | Default | Meaning |
|---|---|---|
| `from_param`, `to_param` | required | Query parameters for the window start and end |
| `step` | `1d` | Window size |
| `overlap` | `0` | Extra time re-read at each window edge (needs `dedup_keys`) |
| `fmt` | `%Y-%m-%d` | `strftime` format of the dates |
| `rolling_days` | none | Read the N days before the interval end instead of the interval itself (late updates) |

Date slicing needs an interval (`--start/--end` or the Airflow data interval); without one the
entity fails with `date slicing needs a data interval`.

CFPB example (`specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml`):

```yaml
    http:
      endpoint: /data-research/consumer-complaints/search/api/v1/
      params: {format: json, no_aggs: "true", sort: created_date_desc}
      records_path: hits.hits
      record_path: _source
      total_path: hits.total.value
      pagination: {strategy: offset, page_size: 1000, offset_param: frm, limit_param: size}
      date_slicing:
        from_param: date_received_min
        to_param: date_received_max
        rolling_days: 30
        step: 7d
        overlap: 1d
      dedup_keys: [complaint_id]
```

### source.bulk and entity bulk

A full extract published as a CSV file (optionally inside a ZIP), for first loads
(`engine pipeline entity --mode bulk`) and file sources. Entity `bulk` overrides `source.bulk`;
`field_map` entries are merged.

| Key | Default | Meaning |
|---|---|---|
| `url` | none | Download this file (streamed to a temporary file) |
| `path` | none | Read this local file or folder instead (relative to the current directory). Exactly one of `url` and `path` |
| `member` | none | File name inside a ZIP, for example `complaints.csv` |
| `encoding` | `utf-8` | DLD uses `utf-8-sig` (byte-order mark) |
| `delimiter` | `,` | CSV delimiter |
| `field_map` | `{}` | `canonical: header`. Headers are snake_cased first (`Entity.LegalName` becomes `entity_legalname`) |

For DLD, the landing folder at run time is `$E1_DLD_LANDING` if set, else
`<repo>/data/landing/dld` (`e1.p2.dld_landing.landing_root`); see the
[P2 guide](pipelines/p2-orchestration-and-api-sources.md).

### defaults

Settings every entity inherits (see [How defaults resolve](#how-defaults-resolve)).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `load_type` | `full`, `watermark`, `cdc` | `watermark` | `watermark`: read rows changed after the stored watermark. `full`: read everything each run. `cdc`: accepted, but no code handles it specially, so the Postgres extractor reads such an entity in full like `full` (P4 streams CDC outside this engine) |
| `watermark.column` | identifier | required if set | Change-tracking column at the source, P1: `updated_at` |
| `watermark.overlap` | duration | `0` | Re-read this much before the stored watermark, to catch late commits. P1: `5m` |
| `hash_columns` | `business` or list | `business` | Columns hashed into `_row_hash` to detect changes. `business`: every mapped target column except the primary key |
| `merge.newer_wins_column` | text | `_src_updated_at` | In the silver MERGE, a row replaces the stored one only when this value is newer. GLEIF uses `last_update_ts` |
| `merge.delete_mode` | `soft`, `hard`, `none` | `soft` | What `engine reconcile-keys` does with silver rows whose key left the source: flag `_is_deleted`, delete, or only count |
| `quarantine.threshold` | 0-1 | `0.01` | Largest share of a batch that may be quarantined |
| `quarantine.on_breach` | `return_code_3`, `fail`, `warn` | `return_code_3` | Over the threshold: return code 3 (gold not written), raise a failure (code 3 via `QualityThresholdError`), or only log |
| `schema_drift.new_nullable_column` | `add_and_warn`, `warn`, `fail`, `ignore` | `add_and_warn` | A new source column: add it to bronze and warn; warn; stop; or do nothing |
| `schema_drift.dropped_or_retyped` | `fail`, `warn` | `fail` | A mapped column dropped or a contract column retyped: stop with code 4 before loading, or warn |
| `observability.freshness_max` | duration | none | Band for the `freshness_s` observation (seconds since the newest `_src_updated_at` in silver) |
| `observability.volume_band` | float > 0 | none (0.5 used) | Allowed relative change against the median of the last 7 runs, for `volume` and distribution observations (0.5 = ±50%) |
| `observability.null_rate` | `key_columns`, `all`, `none`, or a list of columns | `key_columns` | Which columns get a `null_rate:<column>` observation. Key columns must be 0 |
| `observability.distribution` | list of columns | `[]` | Columns that get `p50:` and `p95:` observations |

Observations go to `ctl.observation` and never change the return code. P1:

```yaml
defaults:
  load_type: watermark
  watermark: {column: updated_at, overlap: 5m}
  hash_columns: business
  merge:
    newer_wins_column: _src_updated_at
    delete_mode: soft
  quarantine: {threshold: 0.01, on_breach: return_code_3}
  schema_drift: {new_nullable_column: add_and_warn, dropped_or_retyped: fail}
  observability: {freshness_max: 15m, volume_band: 0.5, null_rate: key_columns, distribution: [amount_czk]}
```

### entities

One entry per source table (postgres) or endpoint/file (http_json, file).

| Key | Type | Default | Meaning |
|---|---|---|---|
| `name` | identifier | required | Entity name, unique in the pipeline. Used in `ctl`, quality rules, `-e/--entity` |
| `source_table` | identifier | required | Source table name (postgres) or a label for the endpoint/file |
| `bronze` | `schema.table` | required | Bronze table, for example `bronze.berka__trans` |
| `silver` | `schema.table` | none | Silver table, for example `silver.transaction` |
| `primary_key` | list of identifiers | required (1+) | Natural key; every column must also be a `columns[].target` |
| `load_type` | `full`, `watermark`, `cdc` | `defaults.load_type` | Per-entity override (P1 `district` is `full`) |
| `watermark` | mapping | `defaults.watermark` | Per-entity override. An entity with `load_type: watermark` and no watermark is an error |
| `source_filter` | SQL | none | `WHERE` condition applied at the source and in key reconciliation. Trusted repo config |
| `dedup_order` | list | `[]` | `column [asc\|desc]` order that keeps one row per key, for example `[_src_updated_at desc]` |
| `columns` | list | required (1+) | Target columns, see [columns](#entitiescolumns) |
| `passthrough` | bool | `true` | Accepted, but not read by the engine today: silver only ever holds mapped columns. P1 sets `false` on `client` to document that the raw birth number stops at bronze |
| `quality_profile` | text | none | Accepted, not read by the engine: `quality.yaml` rules match entities by their `entity:` field |
| `route.quarantine` | `schema.table` | `quarantine.<silver table name>` | Quarantine table for this entity |
| `enabled` | bool | `true` | Disabled entities are skipped and marked disabled in `ctl.pipeline_entity` |
| `http` | mapping | none | Overrides `source.http` (see above) |
| `bulk` | mapping | none | Overrides `source.bulk` (see above) |
| `checks` | list | `[]` | Row checks on the typed stage, see [checks](#entitieschecks) |

P1 example:

```yaml
  - name: transaction
    source_table: transaction
    bronze: bronze.berka__trans
    silver: silver.transaction
    primary_key: [trans_id]
    source_filter: "trans_date <= (SELECT replay_date FROM src.replay_clock)"
    dedup_order: [_src_updated_at desc]
    quality_profile: transaction
    route: {quarantine: quarantine.transaction}
```

### entities[].columns

Each entry produces one silver column.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `source` | identifier or list | required | Source column(s), or canonical field(s) for API/file sources. Multi-column transforms take a list |
| `target` | identifier | required | Silver column name, unique in the entity |
| `type` | SQL type | none | Target type, for example `bigint`, `"numeric(12,2)"`, `char(2)` |
| `nullable` | bool | `true` | `false` adds an implicit not-null target rule: null rows are quarantined |
| `transform` | call | none | One transform, see [Transforms](#transforms) |
| `default` | text | none | Value used when the source is blank. With `code_map`, only a blank source gets the default; an unknown code stays NULL (and fails not-null) |
| `rules` | list of calls | `[]` | Inline target rules, see [shorthands](#inline-rule-shorthands) |
| `references` | `schema.table.column` | none | Foreign key in silver, for example `silver.account.account_id`. Also orders entities parents-first |
| `on_missing` | `quarantine`, `inferred_member`, `null` | none | What to do when the referenced row is missing: quarantine the row, let gold create an inferred member, or keep NULL. Needs `references` |
| `pii` | bool | `false` | Stored as `ctl.column_map.is_pii`; the inspector masks it unless `INSPECT_SHOW_PII=true` |

```yaml
      - {source: account_id, target: account_id, type: bigint, nullable: false,
         references: silver.account.account_id, on_missing: inferred_member}
      - {source: [amount, type], target: signed_amount_czk, type: "numeric(12,2)",
         nullable: false, transform: signed_amount}
      - {source: account, target: counterparty_account, type: text,
         transform: blank_or_zero_to_null, pii: true}
```

### Transforms

Two registries exist, because postgres sources and API/file sources stage data differently.

**Postgres sources** (`de_core.transform.registry`, compiled to SQL over the typed source stage):

| Transform | Sources | Result |
|---|---|---|
| `code_map(domain)` | 1 | English value from `silver.code_map` for this domain (see [code_map.yaml](#code_mapyaml)) |
| `blank_to_null` | 1 | Trimmed text, NULL when blank |
| `blank_or_zero_to_null` | 1 | Trimmed text, NULL when blank or `0` |
| `trim`, `upper`, `lower` | 1 | Text clean-up |
| `signed_amount` / `signed_amount(domain)` | 2: `[amount, code]` | `+amount` when the code maps to `credit` in the domain (default `trans_direction`), else `-amount`. Option `credit=...` |
| `add_months` | 2: `[date, months]` | Date plus that many months |
| `birth_number_to_date(shift_years=N)` | 1 | Czech birth number `YYMMDD` (women: month + 50) to a date, shifted N years (P1: 28) |
| `birth_number_to_gender` | 1 | `F` when month > 50, else `M` |
| `in_set(A\|B)` | 1 | Boolean: value in the set |
| `question_mark_to_null` | 1 | NULL when the value is `?` or blank |
| `is_question_mark` | 1 | Boolean: value was `?` (also reads a `<source>_missing` flag a fix rule raised) |

**API and file sources** (`de_core.pipeline.transforms`, compiled to null-safe SQL over the JSON
`payload`; casts use `stage.try_*` helpers so a bad value quarantines one row instead of failing
the load):

| Transform | Result |
|---|---|
| `blank_to_null`, `trim`, `upper`, `lower` | Text clean-up |
| `parse_date` / `parse_date(YYYYMMDD)` | ISO `YYYY-MM-DD[...]` or US `MM/DD/YYYY`; the argument picks a compact format |
| `yes_no` | `Yes`/`No` to boolean, anything else NULL |
| `not_blank` | True when the field holds non-blank text |
| `split_list` / `split_list(;)` | JSON array, or text split on a separator, to `text[]` |
| `json` | The raw JSON value (for `jsonb` columns) |
| `scale(1000)` | Number times a constant (FDIC reports thousands of USD) |
| `matches(regex)` | True when the field matches (case-insensitive) |
| `sha256` (multi-field) | Hex SHA-256 of the fields joined with `\|`, a key for sources without one |
| `first_present` (multi-field) | First field with non-blank text |

An unknown transform name fails the load with a list of the known names.

### Inline rule shorthands

`columns[].rules` entries become `ctl.quality_rule` rows (`de_core.config.rules`) with id
`<pipeline>.<entity>.<column>.<name>`, severity `error`, action `quarantine`. They run on the
target (silver) row after transforms.

| Shorthand | Passing condition |
|---|---|
| `not_null` | `col IS NOT NULL` |
| `non_negative` | `col >= 0` |
| `positive` | `col > 0` |
| `unique` | unique per batch |
| `allowed(A\|B\|C)` | `col IN ('A','B','C')` |
| `regex(pattern)` | `col ~ 'pattern'` |

### entities[].checks

Row checks on the typed staging row, used by the API/file pipelines (CFPB `C02`).

| Key | Default | Meaning |
|---|---|---|
| `id` | required | Letters, digits, underscores |
| `expression` | required | SQL that is true for a passing row; may use `{interval_start}` and `{interval_end}` (bound as parameters) |
| `reason` | required | Stored with the quarantined row |
| `action` | `quarantine` | `quarantine` or `warn` |

```yaml
    checks:
      - id: C02
        expression: "date_received <= ({interval_end})::date"
        reason: date_received is after the interval end
```

### gold

| Key | Type | Default | Used by the engine? | Meaning |
|---|---|---|---|---|
| `table` | `schema.table` | required | yes | Gold table name |
| `ddl` | path | none | yes (`tables ensure`, `pipeline gold`) | Idempotent DDL file, relative to the repo root |
| `build` | path | none | yes (`pipeline gold`) | Refresh SQL, gets `%(since_run_id)s` and `%(run_id)s`; a literal `%` is written `%%` |
| `kind` | `dimension`, `transaction_fact`, `periodic_snapshot`, `accumulating_snapshot`, `aggregate`, `reference` | none | validated only | Table kind |
| `scd` | `1` or `2` | none | validated only | Only for `kind: dimension` |
| `natural_key` | list | `[]` | validated only | Required for `kind: dimension` |
| `grain` | list | `[]` | no | One row per these columns |
| `unknown_member`, `inferred_members` | bool | `false` | no | Dimension design notes |
| `partition.by`, `partition.interval` | column; `day`, `month`, `year` | none | no | Partitioning note |
| `depends_on` | list | `[]` | no | Upstream tables |

P1 gold is built by Python steps (`e1/p1/gold_dims.py`, `e1/p1/gold_facts.py`) and the SQL in
`sql/e1/p1/gold/`, not by `build` files; its `gold:` list documents the model. P2 uses `ddl` and
`build`:

```yaml
gold:
  - table: gold.fact_complaint
    kind: transaction_fact
    grain: [complaint_id]
    ddl: sql/e1/p2/gold/ddl/001_fact_complaint.sql
    build: sql/e1/p2/gold/refresh/fact_complaint.sql
    depends_on: [silver.complaint]
```

### contract, quality, alerts

| Key | Meaning |
|---|---|
| `contract` | Path (relative to the pipeline file) of the [source contract](#contractyaml-source-contract). Without it, no drift check runs |
| `quality` | Path of the [quality profile](#qualityyaml-quality-profile). Without it, only inline rules and implicit not-null/reference rules run |
| `alerts.on_failure`, `alerts.on_quality_breach` | Lists of hook names. **Accepted but not read by the engine today.** Airflow alerting is set per DAG in the DAG spec (`on_failure`), whose valid hooks are `log`, `alert`, `ctl_run_failed`. (P1 lists `email`, which no code implements.) |

### How defaults resolve

`PipelineConfig.resolve(entity)` builds what the engine runs (`ResolvedEntity`):

| Setting | Value |
|---|---|
| `load_type` | entity's, else `defaults.load_type` |
| `watermark` | entity's, else `defaults.watermark`; dropped when `load_type` is not `watermark` |
| `hash_columns` | `business` expands to every target column not in the primary key |
| `merge`, `quarantine`, `schema_drift`, `observability` | always `defaults` (no per-entity override) |
| `quarantine_table` | `route.quarantine`, else `quarantine.` + the silver table name |
| `http`, `bulk` | `source.http` / `source.bulk` merged with the entity's |

---

## contract.yaml (source contract)

Lists every source table and column with the type the pipeline expects, written as Postgres
`format_type()` prints it. `engine run` (step 2), `engine silver` and `engine drift-check` compare
the live source with it. Model: `de_core.silver.drift.SourceContract`.

| Key | Type | Default | Meaning |
|---|---|---|---|
| `version` | int | `1` | Format version |
| `source_schema` | text | required | Schema the tables live in (`src`) |
| `tables.<table>.<column>.type` | text | required | Expected type, for example `integer`, `character(6)`, `"numeric(12,2)"`, `timestamp with time zone` |
| `tables.<table>.<column>.nullable` | bool | `true` | Expected nullability |

```yaml
version: 1
source_schema: src
tables:
  client:
    client_id: {type: integer, nullable: false}
    birth_number: {type: character(6), nullable: false}
    district_id: {type: integer, nullable: false}
    created_at: {type: timestamp with time zone, nullable: false}
    updated_at: {type: timestamp with time zone, nullable: false}
```

What a difference does depends on `defaults.schema_drift`. A dropped column that no mapping reads
is only a warning. Gold-side contracts are different files: ODCS YAML in `contracts/e1/`,
generated by `python -m e1.contracts.generate` (see the [P6 guide](pipelines/p6-governance-and-serving.md)).

---

## quality.yaml (quality profile)

Source-layer rules that run on each entity's bronze batch (run step 4), before the silver
transforms. Model: `de_core.validate.models.QualityProfile`.

| Key | Type | Meaning |
|---|---|---|
| `version` | `1` | Format version |
| `pipeline` | text | Pipeline id (informational) |
| `rules` | list (1+) | Rules; ids must be unique |

Rule keys:

| Key | Default | Applies to | Meaning |
|---|---|---|---|
| `id` | required | all | Letters, digits, underscores. Stored as `<pipeline>.<id>` in quarantine and `ctl.step_log` (`rule:<pipeline>.<id>`) |
| `entity` | required | all | Entity name, a list, or `"*"` for every entity |
| `kind` | required | all | `null`, `unique`, `range`, `allowed`, `regex`, `reference`, `cross_column`, `cross_table`, `statistical` |
| `description` | `""` | all | Free text |
| `severity` | `error` | all | `warn` or `error` |
| `action` | `quarantine` | all | `quarantine` (move to quarantine), `warn` (count), `fail` (keep rows, run returns 3, no gold), `fix` (correct with `set`) |
| `reason` | rule id upper-cased | all | `UPPER_SNAKE_CASE` reason code stored with quarantined rows |
| `layer` | `source` | all | `source` (bronze columns) or `target` |
| `column` | none | `null`, `range`, `allowed`, `regex`, `reference`, `statistical` (`null_rate`, `mean`) | Column checked |
| `allow_null` | `false` | column rules | Let NULL pass |
| `blank_is_null` | `false` | `null` | Treat blank text as NULL |
| `min`, `max` | none | `range`, `statistical` | Bounds (at least one) |
| `values` | `[]` | `allowed` | Allowed values |
| `pattern` | none | `regex` | Regular expression |
| `columns` | `[]` | `unique` | Key columns |
| `keep_order` | `[]` | `unique` with `fix` | Which duplicate to keep, `column [asc\|desc]` |
| `references` | none | `reference` | `schema.table.column` |
| `also_stage_of` | none | `reference` | Also accept keys in this run's stage of that entity |
| `check` | none | `cross_column`, `cross_table` (required); any kind | SQL true for a passing row; `$stage` is replaced by the stage table |
| `derive` | `{}` | `check` rules | Helper columns computed before the check (`name: SQL`) |
| `stage_index` | `[]` | `check` rules | Index the stage on these columns first (speed) |
| `metric` | none | `statistical` | `quarantine_share`, `null_rate`, `row_count`, `mean` |
| `set` | `{}` | `fix` | `column: SQL` replacements (required for `fix`, except `unique`) |
| `flag_column` | none | `fix` | Boolean column set true on fixed rows |

Constraints checked on load: `statistical` rules cannot `quarantine`; `fix` needs `set` (except
`unique`); each kind needs its fields. A `statistical` rule on `quarantine_share` replaces
`defaults.quarantine.threshold` for that entity.

Order inside one entity (`de_core.validate.engine`): fix rules, unique-fix deduplication, row
rules (quarantine tags, warn/fail counts), move tagged rows to quarantine, statistical rules.

Examples from `specs/E1-uae-bank/P1-core-banking-batch/quality.yaml`:

```yaml
  - id: T02
    entity: transaction
    kind: range
    description: amount is zero or more
    column: amount
    min: 0
    action: quarantine
    reason: NEGATIVE_AMOUNT

  - id: D01a
    entity: district
    kind: cross_column
    description: unemployment rate 1995 holds '?' for one district; set to null, raise the flag
    check: unemp_rate_95 IS NULL OR unemp_rate_95 <> '?'
    severity: warn
    action: fix
    set: {unemp_rate_95: "NULL"}
    flag_column: unemp_rate_95_missing
    reason: MISSING_VALUE

  - id: R01
    entity: "*"
    kind: statistical
    description: quarantined share of a batch is 1% or less; above it gold is not written
    metric: quarantine_share
    max: 0.01
    action: fail
```

---

## code_map.yaml

Source codes and their English values. `engine silver` loads it from the folder of
`pipeline.yaml` into `silver.code_map` (`domain`, `code`, `english`, `notes`, `updated_at`). Each
domain is replaced as a whole; domains the file does not name are left alone. If columns use
`code_map(domain)` and the file is missing, or lacks a domain, the load fails with a config error.

```yaml
domains:
  loan_status:           # loan.status
    A: finished, paid
    B: finished, not paid
    C: running, on time
    D: running, in debt
```

---

## Match config (P5)

`specs/E1-uae-bank/P5-counterparty-master/match/pipeline.yaml` is read by `engine match run`
(`e1.p5.match_config.MatchConfig`). It is **not** a pipeline v2 file. Unknown keys are rejected.

| Key | Default | Meaning |
|---|---|---|
| `pipeline` | required | Pipeline id (`e1_p5_counterparty_match`) |
| `owner` | `hifzan` | Owner |
| `description` | none | Description |
| `schedule` | none | Free text (`after e1/gold/daily`); no DAG reads it yet |
| `sources[]` | required | `name` (`cfpb`, `fdic`, `gleif`, `dld_developer`, `dld_office`), `table`, `key`, `distinct` (default `false`), `filter` (SQL) |
| `standardise.upper` | `true` | Upper-case names |
| `standardise.strip_punctuation` | `true` | Remove punctuation |
| `standardise.replace` | `{"&": " AND "}` | Text replacements |
| `standardise.drop_suffixes` | `[]` | Legal suffixes dropped from the end (`NA`, `LLC`, `PJSC`, ...) |
| `standardise.stop_words` | `[THE, OF]` | Words removed |
| `blocking.rules` | `[first_token_country, shared_identifier]` | Any of `first_token_country`, `shared_identifier`, `website_domain` |
| `blocking.pair_budget` | `200000` | Hard limit of candidate pairs per run |
| `blocking.split_block_over` | `5000` | Split a first-token block with more pairs on the second token |
| `blocking.same_source_allowed` | `[dld_developer]` | Sources that may match within themselves |
| `scoring.deterministic` | `[lei, fdic_cert, registry_id]` | Identifiers that decide a match outright |
| `scoring.weights` | `{name: 0.6, tokens: 0.3, location: 0.1}` | Must sum to 1 |
| `scoring.unknown_location` | `renormalise` | `renormalise` or `zero` when a side has no location |
| `thresholds.auto_match` | `0.92` | Score at or above: match |
| `thresholds.review` | `0.80` | Score at or above (and below auto_match): review queue. Must be below `auto_match` |
| `clustering.max_cluster_size` | `25` | Larger clusters are not merged (rule M07) |
| `clustering.review_stale_days` | `14` | Open reviews older than this warn (M05) |
| `evaluation.labelled_pairs` | `tests/e1/p5/fixtures/labelled_pairs.csv` | Labelled pairs for precision/recall (relative to the repo root; skipped if missing) |
| `evaluation.min_precision`, `min_recall` | `0.95`, `0.85` | Metric floors |
| `evaluation.match_rate_drift` | `0.10` | Allowed change in match rate |

---

## DAG spec YAML (Airflow)

One file per DAG in `airflow/config/dags/` (or `$E1_DAG_CONFIG_DIR`). `airflow/dags/factory.py`
turns each into an Airflow 3 DAG (`e1.orchestration.airflow_factory`). The file name must equal
`dag_id` plus `.yaml`. Unknown keys are rejected. The models are pure Python, so the main CI
validates them without Airflow.

DAG keys:

| Key | Type | Default | Meaning |
|---|---|---|---|
| `dag_id` | `^[a-z][a-z0-9_]*$` | required | Must match the file name |
| `description` | text | `""` | DAG description |
| `schedule` | 5-field cron | none | Cron in `timezone`, run on a data-interval timetable |
| `schedule_assets` | list of asset URIs | `[]` | Run when these assets update. Set `schedule` or `schedule_assets`, not both |
| `timezone` | IANA zone | `Asia/Dubai` | Schedule and start-date timezone |
| `start_date` | date | required | First data interval |
| `catchup` | bool | `false` | Airflow catchup |
| `max_active_runs` | int >= 1 | `1` | Parallel DAG runs |
| `default_args` | mapping | see below | Task defaults |
| `pool` | text | none | Pool for every task (from `pools.json`) |
| `priority_weight` | int >= 1 | `1` | Task priority (tasks can override) |
| `tags` | list (1+) | required | Airflow tags |
| `tasks` | list (1+) | required | See task keys |
| `publishes` | list of asset URIs | `[]` | A final `publish_assets` task (after every leaf task) updates these assets |
| `on_failure` | list of `log`, `alert`, `ctl_run_failed` | `[log, alert]` | Failure callbacks (`e1.orchestration.alerts`). `alert` posts to `E1_ALERT_WEBHOOK`; `ctl_run_failed` only logs today |
| `deadline.reference` | `dagrun_queued_at`, `dagrun_logical_date` | `dagrun_queued_at` | When the deadline clock starts (Airflow 3.1+) |
| `deadline.interval` | duration | required if `deadline` | Alert if the run has not finished by then |
| `deadline.callback` | dotted path | `e1.orchestration.alerts.deadline_missed` | Called on a missed deadline |

`default_args`:

| Key | Default | Meaning |
|---|---|---|
| `owner` | `hifzan` | Task owner |
| `retries` | `3` | 0-10 |
| `retry_delay` | `2m` | Duration |
| `retry_exponential_backoff` | `2.0` | Multiplier; `0` disables; `true`/`false` map to `2.0`/`0.0` |
| `max_retry_delay` | `30m` | Duration or null |
| `execution_timeout` | `30m` | Duration |

Task keys:

| Key | Default | Meaning |
|---|---|---|
| `task_id` | required | `^[a-z][a-z0-9_]*$`, unique |
| `callable` | required | `package.module.function` or `package.module:function`; must return a return code 0-4. Code 4 raises so Airflow retries |
| `params` | `{}` | Keyword arguments; Jinja such as `"{{ data_interval_start }}"` is rendered by Airflow |
| `depends_on` | `[]` | Upstream task ids (cycles are rejected) |
| `group` | none | Task group id |
| `pool` | DAG `pool` | Pool override |
| `priority_weight` | DAG value | Priority override |
| `execution_timeout` | `default_args` | Duration override |
| `expand.param`, `expand.values` | none | Dynamic task mapping: one instance per value, passed as `param` |
| `short_circuit_on_return_code` | `[]` | Codes (0-4) that close a quality gate: a `<task_id>_quality_gate` task skips everything downstream and sends a `quality_threshold` alert |
| `inlets`, `outlets` | `[]` | Asset URIs for lineage (OpenLineage to Marquez) |

Example (`airflow/config/dags/e1_cfpb_daily.yaml`):

```yaml
dag_id: e1_cfpb_daily
description: CFPB complaints, rolling 30-day window
schedule: "0 6 * * *"
timezone: Asia/Dubai
start_date: 2026-09-01
max_active_runs: 3
pool: cfpb_api
priority_weight: 5
tags: [e1, p2, cfpb]
tasks:
  - task_id: load
    callable: e1.p2.cfpb.load_complaints
    params:
      mode: api
      interval_start: "{{ data_interval_start }}"
      interval_end: "{{ data_interval_end }}"
    short_circuit_on_return_code: [3]
  - task_id: build_gold
    depends_on: [load]
    callable: e1.p2.cfpb.build_gold
    params: {}
publishes: [e1/silver/complaint]
```

Validate every file without Airflow (real output):

```console
$ python -c "from pathlib import Path; from e1.orchestration.dag_spec import load_dag_specs; [print(s.dag_id, s.schedule or s.schedule_assets) for s in load_dag_specs(Path('airflow/config/dags'))]"
e1_berka_daily 0 1 * * *
e1_cfpb_daily 0 6 * * *
e1_dld_daily 0 7 * * *
e1_ecb_rates 30 19 * * 1-5
e1_fdic_weekly 0 3 * * 1
e1_gold_daily ['e1/silver/berka', 'e1/silver/fx_rate_daily']
```

The six DAGs in the repo:

| DAG | Schedule (Asia/Dubai) | Tasks | Publishes |
|---|---|---|---|
| `e1_berka_daily` | `0 1 * * *` | `replay_advance`, `p1_engine` | `e1/silver/berka` |
| `e1_cfpb_daily` | `0 6 * * *` | `load`, `build_gold` | `e1/silver/complaint` |
| `e1_dld_daily` | `0 7 * * *` | `load` (mapped over transactions, projects, brokers), `build_gold` | `e1/silver/property_transaction` |
| `e1_ecb_rates` | `30 19 * * 1-5` | `load_rates` | `e1/silver/fx_rate_daily` |
| `e1_fdic_weekly` | `0 3 * * 1` | `refresh` (mapped over institutions, history), `load_financials`, `build_gold` | `e1/silver/bank` |
| `e1_gold_daily` | assets `e1/silver/berka`, `e1/silver/fx_rate_daily` | `build_dimensions`, `build_facts`, `reconcile` (deadline 2h) | `e1/gold/daily` |

`airflow/dags/e1_platform_smoke.py` is a hand-written smoke DAG for the lineage check. No DAG
runs P5 (GLEIF or matching) yet: not built yet.

## Airflow pools

`airflow/config/pools.json`, imported by the `airflow-init` service. Pools cap parallel calls per
external API.

| Pool | Slots | Used by |
|---|---|---|
| `cfpb_api` | 2 | `e1_cfpb_daily` |
| `fdic_api` | 2 | `e1_fdic_weekly` |
| `ecb_api` | 1 | `e1_ecb_rates` |
| `dubai_pulse_api` | 1 | `e1_dld_daily` |

---

## Databricks bundles

Deploy with `databricks bundle deploy -t dev|prod`; override a variable with
`--var name=value`. Both bundles build a wheel of the repo (`de_core` and `e1`) and attach it as a
dependency.

### spark/e1_p3/databricks.yml (P3 treasury lakehouse)

| Variable | Default | dev | prod | Meaning |
|---|---|---|---|---|
| `catalog` | none (required per target) | `e1_bank_dev` | `e1_bank_prod` | Unity Catalog catalog; the Terraform catalogs. A new target must set it |
| `max_files` | `"10"` | | `"25"` | Quota guard: most files downloaded per run |
| `salt_buckets` | `"8"` | | | Salted two-stage daily aggregates in gold; `"0"` turns salting off |
| `retention_hours` | `"168"` | | | VACUUM retention; 168 is the minimum the task accepts |

Jobs and their job parameters:

| Job | Schedule | Job parameters (default) |
|---|---|---|
| `e1_p3_daily` | `0 0 9 * * ?` Asia/Dubai, timeout 3600 s | `symbols` (`BTCUSDT,ETHUSDT,BNBUSDT,SOLUSDT,XRPUSDT`), `mode` (`daily` or `monthly_backfill`), `month` (`YYYY-MM`), `reprocess` (`"false"`) |
| `e1_p3_weekly_maintenance` | `0 0 3 ? * SUN` | `symbols`, `allow_below_minimum` (`"false"`) |
| `e1_p3_restore_table` | manual | `table` (`silver.trade`), `version`, `timestamp`, `steps_back` (`"1"`), `execute` (`"false"`: dry run) |

The `dev` target uses `mode: development`, which prefixes resource names and pauses schedules.

### spark/e1_p6/databricks.yml (P6 governance and recovery)

| Variable | Default | Meaning |
|---|---|---|
| `catalog` | none; `dev`: `e1_bank_dev`, `prod`: `e1_bank_prod` | Target catalog (matches Terraform) |
| `salt_mode` | `table` | How id masks get their salt: `table` (`gov.hash_salt`) or `constant` (from Key Vault, injected at apply time) |
| `retention_mode` | `--dry-run` | `--dry-run` (count only) or `--execute` |
| `source_root` | **none, required on every deploy** | Folder written by `python -m e1.catalog.export`, for example `abfss://landing@<account>.dfs.core.windows.net/export`. The storage account name has a random suffix (Terraform output `lake_urls.landing`), so there is no default: pass `--var source_root=...` or set `BUNDLE_VAR_source_root` |

| Job | Schedule (Asia/Dubai) | Tasks |
|---|---|---|
| `e1_p6_load_delta_<target>` | manual | `load_delta_and_comments`, then `apply_governance` |
| `e1_p6_backup_nightly_<target>` | `0 0 2 * * ?` | `deep_clone_gold` (`--keep-days 7`) |
| `e1_p6_retention_weekly_<target>` | `0 0 3 ? * SUN` | `purge_by_class` |
| `e1_p6_restore_drill_monthly_<target>` | `0 0 4 1 * ?`, timeout 14400 s (the RTO target) | `restore_and_verify` on `gold.fact_transaction` and `gold.dim_account` |

---

## Terraform variables

`infra/terraform/variables.tf`. Set them in `envs/<env>.tfvars`, with `-var`, or as `TF_VAR_<name>`.

| Variable | Type | Default | Meaning |
|---|---|---|---|
| `env` | string | required | `dev` or `prod`; each gets its own resources and catalog `e1_bank_<env>` |
| `subscription_id` | string | `null` | Azure subscription (or `ARM_SUBSCRIPTION_ID`) |
| `location` | string | `uaenorth` | Azure region |
| `name_prefix` | string | `e1bank` | 3-10 lowercase letters or digits |
| `databricks_account_id` | string | `00000000-0000-0000-0000-000000000000` | Databricks account id; set `TF_VAR_databricks_account_id` |
| `budget_amount_usd` | number | `100` | Monthly budget; alerts at 100% actual and 90% forecasted |
| `budget_start_date` | string | `2027-01-01T00:00:00Z` | First day of the budget month, RFC 3339 |
| `budget_contact_emails` | list(string) | `["owner@example.com"]` | Budget alert recipients |
| `bronze_cool_after_days` | number | `30` | Days before bronze blobs move to the cool tier |
| `github_repository` | string | `Sha-Hifzan-Razzakh/data-engineering` | Repository allowed to deploy through GitHub OIDC |
| `berka_regions` | list(string) | the 8 Berka regions | Each gets an `analysts_<region>` group used by row filters |
| `extra_tags` | map(string) | `{}` | Tags added to every resource |

`envs/dev.tfvars` and `envs/prod.tfvars` set `env`, `location`, `budget_amount_usd`,
`budget_start_date` and `budget_contact_emails`. The backend (`azurerm`, Azure AD auth) gets its
settings from `envs/dev.backend.hcl` (copy `envs/dev.backend.hcl.example`: `resource_group_name`,
`storage_account_name`, `container_name`, `key`). Outputs: `resource_group_name`,
`storage_account_name`, `lake_urls`, `key_vault_uri`, `databricks_workspace_url`, `catalog_name`,
`github_deployer_client_id`, `tenant_id`. The bootstrap order is in [infra/README.md](../../infra/README.md).

---

## Environment variables

### .env.example

Copy it to `.env` (git-ignored). Docker Compose reads `.env` automatically; your shell does not,
so export what the CLIs need (`set -a; . ./.env; set +a`). `.env.example` lists **every**
environment variable the repo reads, each with a comment; optional ones are commented out and
show their default. `tests/test_env_example.py` scans the code and config files and fails when a
variable is read but missing from `.env.example`, or listed but read by nothing.

The set (uncommented) entries:

| Variable | Example value | Read by |
|---|---|---|
| `E1BANK_USER` | `e1bank` | `docker-compose.yml` (`POSTGRES_USER`, default `e1bank`), `docker-compose.inspector.yml`, `docker-compose.airflow.yml` |
| `E1BANK_PASSWORD` | `e1bank` | `docker-compose.yml` (`POSTGRES_PASSWORD`, default `e1bank`), `docker-compose.inspector.yml`, `docker-compose.airflow.yml` |
| `E1BANK_DB` | `e1bank` | `docker-compose.yml` (`POSTGRES_DB`, default `e1bank`), `docker-compose.inspector.yml`, `docker-compose.airflow.yml` |
| `E1BANK_DSN` | `postgresql://e1bank:e1bank@localhost:5432/e1bank` | Every `engine` command, Alembic, `${E1BANK_DSN}` in the P1 config, P2 task callables, the gold API and the Inspector (fallbacks), the streaming jobs |
| `DUBAI_PULSE_CLIENT_ID`, `DUBAI_PULSE_CLIENT_SECRET` | empty | DLD API credentials (only for `mode: api`) |
| `AIRFLOW_UID` | `50000` | `docker-compose.airflow.yml` (container user; on Linux use `id -u` so the containers can write `airflow/logs` and `data/landing/dld`) |
| `AIRFLOW_FERNET_KEY` | empty | Airflow `AIRFLOW__CORE__FERNET_KEY` |
| `AIRFLOW_JWT_SECRET` | `change-me` | Airflow `AIRFLOW__API_AUTH__JWT_SECRET` (default `local-only-change-me`) |

The password `e1bank` is the same everywhere a default exists: the compose files, the Makefile
`INSPECT_DSN`, and the streaming jobs' built-in DSN (`postgresql://e1bank:e1bank@localhost:5432/e1bank`).
A copied `.env.example` therefore works with all of them. Change `E1BANK_PASSWORD` and the
password in `E1BANK_DSN` together, before the first `make up` (the volume keeps the password it
was created with), and on anything but a local machine.

Inside the Airflow containers `docker-compose.airflow.yml` sets `E1BANK_DSN` itself (the
`environment:` block wins over `env_file`), because the `.env` value names `localhost`, which in
a container is the container: the default is
`postgresql://${E1BANK_USER}:${E1BANK_PASSWORD}@postgres:5432/${E1BANK_DB}` (the base file's
`postgres` service), and `AIRFLOW_E1BANK_DSN` replaces it to use a database outside compose. The
callables read `E1BANK_DSN` and the API URLs in their pipeline specs; Airflow connections
(`AIRFLOW_CONN_*`) are not used, so `.env.example` declares none.

### Pipeline engine and tests

| Variable | Default | Meaning |
|---|---|---|
| `E1BANK_DSN` | none | Warehouse database for every command (see above) |
| `E1_TEST_DSN` | none | Test database server (must be UTF8); otherwise tests start a temporary Postgres 16 cluster with `initdb -E UTF8 --no-locale` (as root they run it as the `postgres` OS user) |
| `DE_DEBUG` | `0` | `1` makes the `engine` and `de-inspect` CLIs print the full traceback of an unexpected error instead of one line |
| `BERKA_DATA_DIR` | none | Folder with the full Berka `.asc` files for slow tests (`pytest --run-slow`) |
| `UPDATE_SNAPSHOTS` | none | `1` rewrites the SQL snapshot files in `tests/de_core/sqlgen` |
| `E1_SPARK_DELTA` | `1` | `0` skips the Delta Lake tests in `tests/e1/p3` |
| `PYSPARK_SUBMIT_ARGS` | set by `tests/e1/p3/conftest.py` | Spark packages for Delta tests |
| `USER` | OS | `engine backfill create --requested-by` default |

### P2 sources and Airflow

| Variable | Default | Meaning |
|---|---|---|
| `E1_DAG_CONFIG_DIR` | `airflow/config/dags`, else `/opt/airflow/e1config/dags` | Where the DAG factory reads DAG specs |
| `E1_ALERT_WEBHOOK` | none | Slack or Teams incoming webhook for `alert` hooks, quality-gate and deadline alerts; alerts always go to the log too |
| `E1_DLD_LANDING` | `<repo>/data/landing/dld` | DLD landing root. The Airflow containers set it to `/opt/repo/data/landing/dld`, where `./data/landing/dld` is mounted |
| `AIRFLOW_E1BANK_DSN` | the compose `postgres` service | `E1BANK_DSN` inside the Airflow containers |
| `DUBAI_PULSE_BASE_URL` | `https://api.dubaipulse.gov.ae` | DLD API host (`${...}` in the DLD config) |
| `DUBAI_PULSE_TOKEN_URL` | Dubai Pulse token URL | OAuth token endpoint |
| `DUBAI_PULSE_CLIENT_ID`, `DUBAI_PULSE_CLIENT_SECRET` | empty | OAuth credentials (only for `mode: api`) |
| `AIRFLOW_VERSION` | `3.4.1` | Airflow image build argument |
| `MARQUEZ_VERSION` | `0.51.1` | Marquez image tag |

### Pipeline Inspector

`de_core.inspect.settings.Settings.from_env`:

| Variable | Default | Meaning |
|---|---|---|
| `INSPECT_DSN` | falls back to `E1BANK_DSN` | Database to inspect; when unset the Inspector reads the same database as every other tool |
| `E1_DSN` | none | **Deprecated** alias, read only when `INSPECT_DSN` and `E1BANK_DSN` are both unset (with a `DeprecationWarning`) |
| `INSPECT_SHOW_PII` | `false` | `1`, `true`, `yes`, `on` show PII columns unmasked |
| `INSPECT_API_KEY` | none | When set, every `/api` call needs header `X-API-Key` |
| `INSPECT_REPO_ROOT` | the repo the package is installed from | Where `specs/` and `airflow/config/dags/` are read |
| `INSPECT_CORS_ORIGINS` | empty (CORS off) | Comma-separated origins, for the Vite dev server |

### Gold API and governance (P6)

`e1.serving.api.settings` and `e1.governance.salt`:

| Variable | Default | Meaning |
|---|---|---|
| `E1_API_DSN` | falls back to `E1BANK_DSN` | Database the gold API reads |
| `E1_API_TOKENS` | empty | Bearer tokens: `token=role[:Region A\|Region B],token2=role`, for example `t1=data_engineer,t2=analyst:Prague\|south Moravia,t3=auditor` |
| `E1_HASH_SALT` | required | Salt for id masking (32-128 lowercase hex) |
| `E1_API_STATEMENT_TIMEOUT_MS` | `5000` | Per-query timeout (100-60000) |
| `E1_API_MAX_PAGE_SIZE` | `500` | Largest page (1-500) |
| `E1_KEY_VAULT_URL` | none | When set (and the `azure` extra is installed), the salt is read from Key Vault |
| `E1_SALT_SECRET_NAME` | `e1-hash-salt` | Key Vault secret name |

Run the API with `uvicorn --factory e1.serving.api.app:create_app`; details are in the
[P6 guide](pipelines/p6-governance-and-serving.md).

### Streaming (P4)

| Variable | Default | Read by |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` | Every streaming script and Spark job |
| `SCHEMA_REGISTRY_URL` | `http://localhost:8081` | Producers, schema registration, Spark jobs |
| `SCHEMA_REGISTRY_INTERNAL_URL` | `http://schema-registry:8081` | Connector JSON (inside Docker) |
| `CONNECT_URL` | `http://localhost:8083` | `register_connectors`, smoke tests |
| `RABBITMQ_URL` | `http://localhost:15672` | `rabbit_setup`, `smoke` (management API) |
| `RABBITMQ_USER`, `RABBITMQ_PASSWORD` | `e1bank`, `e1bank` | Compose and the management API |
| `RABBITMQ_AMQP_URL` | `amqp://e1bank:e1bank@localhost:5672/%2F` | Alert job and consumer |
| `DEBEZIUM_USER`, `DEBEZIUM_PASSWORD` | `debezium`, `debezium` | CDC role (compose and connector JSON) |
| `E1BANK_DB_HOST`, `E1BANK_DB_PORT` | `postgres`, `5432` | Connector JSON |
| `E1_CHECKPOINT_ROOT` | `checkpoints` | Spark checkpoint root |
| `E1_CHECKPOINT_VERSION` | `v1` | CDC-to-silver checkpoint version (bump to replay) |
| `E1_PRICE_CHECKPOINT_VERSION` | `v1` | Price job checkpoint version |
| `E1_ALERTS_CHECKPOINT_VERSION` | `v1` | Balance and alerts job checkpoint version |
| `E1_SILVER_STREAM_SCHEMA` | `silver_stream` | Delta schema for CDC silver |
| `E1_SILVER_STREAM_ROOT` | none | Keep Delta files at `<root>/<schema>/<table>` (local runs) |
| `E1_MAX_OFFSETS_PER_TRIGGER` | `20000` | Back-pressure per micro-batch |
| `E1_ALERTS_CONFIG` | `streaming/alerts.yaml` | Alert rules file |
| `E1_ALERTS_PUBLISH` | `1` | `0`, `false`, `no` keep alerts pending (no RabbitMQ) |
| `GITHUB_STEP_SUMMARY` | set by GitHub Actions | Drills write a summary there |

### Typer

| Variable | Meaning |
|---|---|
| `TYPER_USE_RICH` | `0` prints plain help and errors (no boxes) |

---

## What can go wrong

| Symptom | Cause | Fix |
|---|---|---|
| `environment variable E1BANK_DSN is not set` | A config uses `${E1BANK_DSN}` and the command loads it with `require_env` on | Export `E1BANK_DSN` |
| `Extra inputs are not permitted` | Typo or a key from another format (for example `engine config validate` on the match config) | Fix the key; check the table for that file |
| `entity 'x' loads by watermark but has none` | `load_type: watermark` without `watermark` here or in `defaults` | Add a watermark or set `load_type: full` |
| `primary key columns not mapped: ...` | A primary key column has no `columns[].target` | Map it |
| `on_missing needs references` | `on_missing` without `references` | Add `references: schema.table.column` |
| `a dimension needs natural_key` / `scd applies only to dimensions` | Gold metadata rules | Fix the `gold` entry |
| `date slicing with overlap needs dedup_keys to remove repeats` | `date_slicing.overlap` without `dedup_keys` | Add `dedup_keys` |
| `columns use code_map domains [...] but no code_map.yaml` | `code_map(...)` without the seed file next to `pipeline.yaml` | Add `code_map.yaml` |
| `.../e1_x.yaml: dag_id 'e1_y' must match the file name` | DAG file renamed | Rename the file or the id |
| `set either schedule or schedule_assets, not both` | Both set | Keep one |
| Config hash changes although nothing "real" changed | The hash covers the whole YAML document (comments excluded, key order normalised) | Expected for any value change; secrets via `${ENV}` do not change it |
