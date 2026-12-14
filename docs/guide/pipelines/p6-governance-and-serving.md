# P6: governance and serving

P6 puts the Epic 1 data under control and serves it. Terraform builds the Azure resources and
the Unity Catalog catalogs. A single Python catalog (`e1/catalog/columns.py`) describes every
silver and gold table once; from it the repo generates the data dictionary, table comments,
ODCS data contracts and the Unity Catalog governance SQL (masks and row filters). Databricks
jobs load the exported tables into Delta, apply the governance, back up gold every night,
purge by retention class and rehearse restores. Gold is served two ways: a read-only FastAPI
service over Postgres that applies the same masks in Python, and a Power BI semantic model
over Unity Catalog. This guide describes every part, how to run it and what can go wrong.

## Contents

- [At a glance](#at-a-glance)
- [How the pieces connect](#how-the-pieces-connect)
- [The single-source catalog](#the-single-source-catalog)
- [Data contracts (ODCS)](#data-contracts-odcs)
- [Terraform and Unity Catalog](#terraform-and-unity-catalog)
- [Catalog load to Unity Catalog](#catalog-load-to-unity-catalog)
- [Governance: masks, row filters, PII scan, salt, access review](#governance-masks-row-filters-pii-scan-salt-access-review)
- [Recovery and retention](#recovery-and-retention)
- [Segment aggregate (`gold.agg_customer_segment`)](#segment-aggregate-goldagg_customer_segment)
- [Serving API](#serving-api)
- [Power BI semantic model](#power-bi-semantic-model)
- [Generators and checks you can run locally](#generators-and-checks-you-can-run-locally)
- [Tests](#tests)
- [What can go wrong](#what-can-go-wrong)
- [Known limits](#known-limits)

## At a glance

| Part | Where | Runs on | Ran here |
| --- | --- | --- | --- |
| Catalog and generators | [`e1/catalog/`](../../../e1/catalog/) | Python | Yes (`--check`) |
| Contracts | [`contracts/e1/*.odcs.yaml`](../../../contracts/e1/), [`e1/contracts/`](../../../e1/contracts/) | Python, CI | Yes (`--check`, policy) |
| Infrastructure | [`infra/terraform/`](../../../infra/terraform/), [`infra/README.md`](../../../infra/README.md) | Azure + Databricks account | No (no Terraform, no Azure) |
| Load, governance, recovery jobs | [`spark/e1_p6/`](../../../spark/e1_p6/) bundle, [`spark/e1_p6/README.md`](../../../spark/e1_p6/README.md) | Databricks | No |
| Governance code | [`e1/governance/`](../../../e1/governance/) | Python (SQL generated for Databricks) | Yes (`--check`, tests) |
| Recovery code | [`e1/recovery/`](../../../e1/recovery/) | Spark on Databricks | Tests only |
| Segment aggregate | [`e1/serving/segments.py`](../../../e1/serving/segments.py), [`sql/gold/agg_customer_segment.sql`](../../../sql/gold/agg_customer_segment.sql) | Postgres / Databricks | Yes (Postgres) |
| Serving API | [`e1/serving/api/`](../../../e1/serving/api/) | uvicorn + Postgres | Yes |
| Power BI model | [`bi/e1/README.md`](../../../bi/e1/README.md) | Power BI Desktop / Service | No (documentation as code) |

Classification, mask, row filter, retention class, RPO and RTO are in the
[glossary](../glossary.md).

## How the pieces connect

```mermaid
flowchart TB
    cols["e1/catalog/columns.py<br/>(18 tables, every column)"] -->|python -m e1.catalog.generate| dd["docs/e1/data_dictionary.md<br/>spark/e1_p6/sql/catalog_comments.sql<br/>spark/e1_p6/sql/postgres_comments.sql"]
    cols -->|python -m e1.contracts.generate| odcs["contracts/e1/*.odcs.yaml"]
    cols -->|python -m e1.governance.policy| gov["spark/e1_p6/sql/governance.sql"]
    cols -->|python -m e1.serving.segments| seg["sql/gold/agg_customer_segment*.sql"]
    cols --> masking["e1/serving/masking.py"]
    pg[("Postgres silver + gold<br/>(P1)")] -->|python -m e1.catalog.export| pq["Parquet<br/>data/export/&lt;schema&gt;/&lt;table&gt;/"]
    pq -->|ADLS landing/export| job1["e1_p6_load_delta<br/>load_delta + apply_governance"]
    tf["infra/terraform"] --> uc[("Unity Catalog<br/>e1_bank_dev / e1_bank_prod")]
    job1 --> uc
    uc --> jobs["e1_p6_backup_nightly<br/>e1_p6_retention_weekly<br/>e1_p6_restore_drill_monthly"]
    uc --> pbi["Power BI semantic model<br/>(analysts service principal)"]
    pg --> api["E1 gold API<br/>FastAPI, masks in Python"]
```

## The single-source catalog

[`e1/catalog/columns.py`](../../../e1/catalog/columns.py) is the only place a table or column is
described. It covers the 18 P1 tables: the 8 silver entities, `silver.code_map`,
`silver.fx_rate_daily` and the 8 gold tables. Per table: grain, kind, owner, retention class,
row filter. Per column: type, Spark type, nullability, classification (`public`, `internal`,
`confidential`, `pii`), PII kind (`direct`, `quasi`), mask and description.

`python -m e1.catalog.generate` writes, and `--check` fails if any is stale:

| Output | Used by |
| --- | --- |
| [`docs/e1/data_dictionary.md`](../../e1/data_dictionary.md) | People |
| `spark/e1_p6/sql/catalog_comments.sql` | `e1_p6_load_delta`: table and column comments, owner, retention, classification, PII and mask tags in Unity Catalog |
| `spark/e1_p6/sql/postgres_comments.sql` | The same comments on the Postgres tables |

**Retention classes:** R1 30 days in Azure (nightly purge of older bronze files, then
VACUUM); R2 3 years from the business date (monthly purge, then VACUUM with 7 days of time
travel); R3 life of the project, no purge.

## Data contracts (ODCS)

One Open Data Contract Standard v3.1.0 file per gold table in `contracts/e1/`
(`dim_date`, `dim_district`, `dim_client`, `dim_account`, `fact_transaction`,
`fact_account_balance_daily`, `fact_loan`, `agg_account_month`), generated by
`python -m e1.contracts.generate` from the catalog. Versions and freshness promises live in
[`e1/contracts/versions.py`](../../../e1/contracts/versions.py) (`CONTRACT_VERSIONS`:
`dim_client` and `fact_transaction` at `2.0.0` since `birth_date`, `birth_year`, `gender` and
`client_age_at_transaction` became optional for unknown and inferred members, the rest
`1.0.0`; `LATENCY_DAYS` 1 day except `dim_date`). Each contract carries `servers` for
`e1_bank_dev` and `e1_bank_prod`, the schema with `logicalType`, `physicalType`, `required`,
`primaryKey`, `classification` and tags such as `row_filter:account_filter` or the mask name.

| Command | Does |
| --- | --- |
| `python -m e1.contracts.generate [--check]` | Write (or check) the contract files |
| `python -m e1.contracts.policy` | Policy checks P01 to P05; exit 1 on any violation |
| `python -m e1.contracts.compat --base origin/epic/e1` | Classify contract changes against the base branch; a breaking change without a major version bump fails |

Policy checks: **P01** every PII column has a mask and the governance SQL attaches it;
**P02** every gold table has an owner, a grain, a registered version and a contract file;
**P03** every gold table keyed by `district_sk` or `account_sk` has a row filter the SQL
attaches; **P04** every column has a valid classification and its contract agrees; **P05**
every masked column's contract property carries its mask tag.

Breaking changes (major bump): a table or column removed or renamed, a type changed or
narrowed, a column made required, a new required column, a required column made optional, a
primary key change, a contract removed. Non-breaking: a nullable column added, a type
widened, description, tags or classification changed.

The `contracts` GitHub workflow runs generate `--check`, governance `--check`, policy,
compat against the base branch, and lints the contracts with the Data Contract CLI.

## Terraform and Unity Catalog

[`infra/terraform/`](../../../infra/terraform/), one configuration, two environments.

| File | Creates |
| --- | --- |
| `main.tf` | Resource group; ADLS Gen2 with containers `landing`, `bronze`, `silver`, `gold`, `backup`, `catalog`; lifecycle (bronze to cool after 30 days, landing deleted after 90); Key Vault (RBAC); monthly budget with alerts at 100% actual and 90% forecast; GitHub OIDC deployer |
| `databricks.tf` | Premium workspace; access connector (managed identity); storage credential; one external location per container |
| `catalog.tf` | Account groups `data_engineers`, `analysts`, `analysts_<region>` (one per Berka region), `auditors`; catalog `e1_bank_<env>` with schemas `bronze`, `silver`, `gold`, `quarantine`, `ctl`, `gov`, `backup`; grants |
| `outputs.tf` | `resource_group_name`, `storage_account_name`, `lake_urls`, `key_vault_uri`, `databricks_workspace_url`, `catalog_name`, `github_deployer_client_id`, `tenant_id` |

Variables (`variables.tf`): `env`, `subscription_id`, `location`, `name_prefix`,
`databricks_account_id`, `budget_amount_usd`, `budget_start_date`, `budget_contact_emails`,
`bronze_cool_after_days`, `github_repository`, `berka_regions`, `extra_tags`. `envs/dev.tfvars`
as committed:

```hcl
env                   = "dev"
location              = "uaenorth"
budget_amount_usd     = 100
budget_start_date     = "2027-01-01T00:00:00Z"
budget_contact_emails = ["owner@example.com"]
# subscription_id and databricks_account_id: pass with -var or TF_VAR_* (not committed).
```

Bootstrap (not run here: no Terraform binary or Azure account in this sandbox):

```bash
# once: a state resource group, storage account and tfstate container; then
cp infra/terraform/envs/dev.backend.hcl.example infra/terraform/envs/dev.backend.hcl   # fill in
az login
export ARM_SUBSCRIPTION_ID=... TF_VAR_databricks_account_id=...
cd infra/terraform
terraform init -backend-config=envs/dev.backend.hcl
terraform plan -var-file=envs/dev.tfvars -out dev.tfplan
terraform apply dev.tfplan
```

CI: the `terraform` workflow runs `fmt -check`, `init -backend=false` and `validate` on pull
requests touching `infra/` (and `plan` when the Azure variables exist); `terraform-drift` runs
a weekly plan and opens an issue on drift. Nothing in CI runs `apply`.

## Catalog load to Unity Catalog

The bundle [`spark/e1_p6/databricks.yml`](../../../spark/e1_p6/databricks.yml)
(`e1-p6-governance`; targets `dev` → `e1_bank_dev`, `prod` → `e1_bank_prod`). Variables:
`catalog`, `salt_mode` (`table` default, or `constant`), `retention_mode` (`--dry-run` default,
or `--execute`), `source_root`. `source_root` has no default and is required on every deploy:
the storage account name ends in a random suffix, so take it from the Terraform output
`lake_urls.landing` and pass it with `--var` (or export `BUNDLE_VAR_source_root`).

```bash
python -m e1.catalog.export --dsn "$E1BANK_DSN" --out data/export      # needs pyarrow
# upload data/export/ to the ADLS landing container under export/
cd spark/e1_p6
databricks bundle deploy -t dev --var source_root=abfss://landing@<account>.dfs.core.windows.net/export
databricks bundle run e1_p6_load_delta -t dev
```

`e1_p6_load_delta` has two tasks:

1. `load_delta_and_comments` (`src/load_delta.py --catalog --source-root --comments`):
   overwrites each Delta table with the catalog's Spark types, then applies
   `catalog_comments.sql`.
2. `apply_governance` (`src/apply_governance.py --catalog --governance-sql --salt-mode
   [--sample-rows 1000]`): applies `governance.sql`, runs the PII scan into
   `gov.pii_scan_result` and the tag-drift check.

`e1.catalog.export` writes `<out>/<schema>/<table>/part-00000.parquet` per table with
column types and nullability from the catalog; `--table schema.name` (repeatable) limits it.
The unknown members (`-1`) and inferred members export too: every gold dims or facts build
stamps dimension rows that have no `_run_id` with its own run, and the columns that stay
empty for those members (`dim_client.birth_date`, `birth_year`, `gender`,
`fact_transaction.client_age_at_transaction`) are nullable in the catalog.

## Governance: masks, row filters, PII scan, salt, access review

`python -m e1.governance.policy` generates
[`spark/e1_p6/sql/governance.sql`](../../../spark/e1_p6/sql/governance.sql) (with the catalog as
the placeholder `{{catalog}}`); `--check` fails when it is stale.

**`gov` tables** it creates: `hash_salt`, `region_group_map` (8 Berka regions →
`analysts_<region>`), `access_review`, `pii_scan_result`, `contract_test_result`,
`cost_daily`. The recovery logs (`backup_log`, `restore_drill`, `retention_run`,
`drift_check`) come from [`e1/recovery/gov_tables.py`](../../../e1/recovery/gov_tables.py) into
`spark/e1_p6/sql/recovery.sql` (`python -m e1.recovery.gov_tables [--check]`). Columns of every
`gov` table are in the [control schema reference](../control-schema-reference.md).

**Mask functions** (every function lets `data_engineers` see stored values):

| Function | Analysts see | Applied to |
| --- | --- | --- |
| `mask_birth_date` | 1 January of the birth year | `silver.client.birth_date`, `gold.dim_client.birth_date` |
| `mask_string_null` | NULL | `gender` |
| `mask_id_bigint` | Salted SHA-256, first 15 hex digits as BIGINT (still joinable) | `gold.dim_client.client_id`, `gold.dim_account.account_id` |
| `mask_id_string` | SHA-256 hex of salt plus value | `counterparty_account`, `recipient_account` |
| `mask_name_initials` | Initials, for example `A. K.` | (defined for name columns) |
| `mask_contact` | All but the last 2 characters replaced by `*` | (defined for contact columns) |

`SET MASK` is attached to 8 columns.

**Row filters**, attached to 7 gold tables:

| Function | Keeps | Tables |
| --- | --- | --- |
| `region_filter` | Rows whose `region` maps to the user's region group | `gold.dim_district` |
| `district_filter` | Rows whose `district_sk` maps to the user's region | `gold.dim_client`, `gold.dim_account`, `gold.fact_transaction` |
| `account_filter` | `district_filter` applied to the account's district | `gold.fact_account_balance_daily`, `gold.fact_loan`, `gold.agg_account_month` |

**PII scan** ([`e1/governance/pii_scan.py`](../../../e1/governance/pii_scan.py)): samples every
string column and counts values matching detectors (with Luhn, IBAN and birth-number
validation). A column not classified `pii` whose match rate passes the threshold is
`untagged_pii`; a free-text column that should be scrubbed reports `residual_pii` on any match.
The tag-drift check fails on columns or tables missing from the catalog, or classification
tags that disagree with it.

**Salt** ([`e1/governance/salt.py`](../../../e1/governance/salt.py)): 32 to 128 lowercase hex
characters. `salt_mode = table` reads `gov.hash_salt` inside the mask; `constant` injects the
Key Vault secret `e1-hash-salt` (`E1_KEY_VAULT_URL`) at apply time, or `E1_HASH_SALT` locally.
`rotation_plan(catalog, current_version, salt)` inserts a new version and switches
`is_current` in one statement; masks hash on read, so nothing stored is re-hashed, but
extracts made from masked views (Power BI, API caches) must be refreshed.

**Access review** ([`e1/governance/access_review.py`](../../../e1/governance/access_review.py)):
builds the quarterly grants query over Unity Catalog privilege views and the PII-read audit
over `system.access.audit`, turns grants into review rows and writes the CSV a reviewer fills
in (`write_csv`). Decisions go to `gov.access_review`.

## Recovery and retention

| Job | Schedule (Asia/Dubai) | Script → `e1.recovery.cli` command | Does |
| --- | --- | --- | --- |
| `e1_p6_backup_nightly` | 02:00 daily | `src/backup.py` → `backup --catalog --keep-days 7` | `DEEP CLONE` every gold table into `<catalog>.backup.gold__<table>__<yyyymmdd>`, log `gov.backup_log`, drop clones older than 7 days. A rerun the same day replaces that day's clone |
| `e1_p6_retention_weekly` | 03:00 Sunday | `src/retention.py` → `retention --catalog --dry-run\|--execute` | Purge by class (R1 30 days by `_ingested_at`, R2 3 years from the business date, R3 never), then `VACUUM ... RETAIN 168 HOURS`; dry run unless `retention_mode=--execute`; log `gov.retention_run` |
| `e1_p6_restore_drill_monthly` | 04:00 on the 1st | `src/restore_drill.py` → `drill --catalog --table gold.fact_transaction --table gold.dim_account` | Restore from the newest clone into `<catalog>.drill`, compare rows with `gov.backup_log` and a content checksum, measure RPO (24 h) and RTO (4 h), log `gov.restore_drill`, fail if any check fails |

R2 tables without a business date (reference rows such as accounts and clients) are listed in
`EXEMPT` in [`e1/recovery/retention.py`](../../../e1/recovery/retention.py) with the reason, so
every catalog table is accounted for. Production retention:
`databricks bundle deploy -t prod --var retention_mode=--execute`. The release and restore
steps for people are in the [release and rollback runbook](../../e1/runbooks/release_and_rollback.md).

## Segment aggregate (`gold.agg_customer_segment`)

[`e1/serving/segments.py`](../../../e1/serving/segments.py) generates the BI aggregate for both
engines: `sql/gold/agg_customer_segment.sql` (a Postgres materialised view) and
`sql/gold/agg_customer_segment.databricks.sql` (`CREATE OR REPLACE TABLE`). One row per month,
region, age band, gender, product mix and balance band, built from `agg_account_month`,
`dim_account`, `dim_client`, `dim_district` and `fact_loan`.

Suppression (G03):

1. **Primary:** a cell with fewer than 10 clients has every measure set to null.
2. **Secondary:** within one month and region, if exactly one cell is primary-suppressed, the
   next-smallest cell is suppressed too.
3. Region totals are computed from unsuppressed cells only.

Apply and refresh on Postgres (run here on the fixture bank; every cell has fewer than 10
clients, so every cell is suppressed):

```console
$ psql "$E1BANK_DSN" -q -f sql/gold/agg_customer_segment.sql
psql:sql/gold/agg_customer_segment.sql:4: NOTICE:  materialized view "agg_customer_segment" does not exist, skipping
$ psql "$E1BANK_DSN" -c "select snapshot_month, region, age_band, gender, product_mix, balance_band_aed, client_count, suppressed, suppression_reason from gold.agg_customer_segment"
 snapshot_month |    region     | age_band | gender | product_mix | balance_band_aed | client_count | suppressed | suppression_reason
 2021-01-01     | Prague        | 45-54    | F      | loan        | 0-5k             |              | t          | primary
 2021-01-01     | Prague        | under 25 | F      | card        | 0-5k             |              | t          | primary
 2021-01-01     | north Moravia | 45-54    | M      | loan        | 0-5k             |              | t          | primary
 ...
(9 rows)
```

After each gold load: `REFRESH MATERIALIZED VIEW CONCURRENTLY gold.agg_customer_segment;`.

## Serving API

A read-only FastAPI service over Postgres gold
([`e1/serving/api/`](../../../e1/serving/api/)). Because Unity Catalog masks do not exist in
Postgres, [`e1/serving/masking.py`](../../../e1/serving/masking.py) applies the same rules in
Python, driven by the same catalog; `mask_id_bigint` gives the same value as the SQL function,
so masked ids still join.

**Settings** (environment, [`settings.py`](../../../e1/serving/api/settings.py)):

| Variable | Required | Meaning |
| --- | --- | --- |
| `E1_API_DSN` | yes (falls back to `E1BANK_DSN`) | Database to read |
| `E1_HASH_SALT` | yes | Mask salt, 32 to 128 lowercase hex characters |
| `E1_API_TOKENS` | yes in practice | `token=role[:Region A\|Region B],token2=role`; roles `data_engineer`, `analyst`, `auditor` |
| `E1_API_STATEMENT_TIMEOUT_MS` | no (5000) | Per-request statement timeout |
| `E1_API_MAX_PAGE_SIZE` | no (500) | Page size cap |

Every request runs in a read-only transaction from a small connection pool (5 connections).

**Routes:**

| Method and path | Returns | Notes |
| --- | --- | --- |
| `GET /health` | `{"status": "ok"}` | No token |
| `GET /accounts/{account_sk}/balance` | `Balance`: account, region, frequency, card type, loan flag, latest closing balance in CZK and AED, owner, `masked` | 404 outside the caller's regions |
| `GET /accounts/{account_sk}/transactions?limit=&cursor=` | `TransactionPage`: items, `limit`, `next_cursor` | Keyset paging; 400 on a bad cursor |
| `GET /segments?month=&region=` | `SegmentReport`: cells, region totals, suppression note | Analysts see their regions only |
| `GET /complaints/summary?month=&product=` | `ComplaintSummary`: `month`, `totals` and `by_product` (complaint count, `timely_pct`, disputed, with narrative) for complaints received in one month, from `gold.fact_complaint` (P2 CFPB gold) | `month` is any day of the month, default the latest month received. Same numbers for every role (US data, no region scope). 503 until the P2 CFPB pipeline has built `gold.fact_complaint` |

Roles: `data_engineer` sees stored values; `analyst` and `auditor` get masked ids, birth
date as 1 January and gender null; an analyst token with regions sees only those regions.
OpenAPI docs are at `/docs`.

**Run it locally.** Run here against the P1 fixture bank:

```console
$ export E1_API_DSN="$E1BANK_DSN"
$ export E1_HASH_SALT=$(python -c "import secrets; print(secrets.token_hex(32))")
$ export ENG=$(python -c "import secrets; print(secrets.token_urlsafe(16))")
$ export PRAGUE=$(python -c "import secrets; print(secrets.token_urlsafe(16))")
$ export AUDIT=$(python -c "import secrets; print(secrets.token_urlsafe(16))")
$ export E1_API_TOKENS="$ENG=data_engineer,$PRAGUE=analyst:Prague,$AUDIT=auditor"
$ uvicorn --factory e1.serving.api.app:create_app --port 8077
```

```console
$ curl -s localhost:8077/health
{"status":"ok"}
$ curl -s localhost:8077/accounts/1/balance
{"detail":"missing or invalid bearer token"}
$ curl -s -H "Authorization: Bearer $ENG" localhost:8077/accounts/1/balance
{"account_sk":1,"account_id":1,"region":"Prague","statement_frequency":"monthly","card_type":"classic","has_loan":false,"as_of":"2021-03-05","closing_balance_czk":"452.50","closing_balance_aed":"71.83","owner":{"client_id":1,"birth_date":"1998-12-13","gender":"F"},"masked":false}
$ curl -s -H "Authorization: Bearer $PRAGUE" localhost:8077/accounts/1/balance
{"account_sk":1,"account_id":305086260896804076,"region":"Prague",...,"owner":{"client_id":305086260896804076,"birth_date":"1998-01-01","gender":null},"masked":true}
$ curl -s -H "Authorization: Bearer $PRAGUE" localhost:8077/accounts/3/balance
{"detail":"account not found"}
$ curl -s -H "Authorization: Bearer $ENG" "localhost:8077/accounts/1/transactions?limit=2"
{"items":[{"trans_id":100,"date":"2021-01-01","direction":"credit","operation":"cash credit","category":"unspecified","counterparty_bank":null,"amount_czk":"1000.00","amount_aed":"153.60","signed_amount_aed":"153.60","balance_aed":"153.60"},{"trans_id":102,...}],"limit":2,"next_cursor":"MjAyMTAxMDM6MTAy"}
$ curl -s -H "Authorization: Bearer $ENG" localhost:8077/complaints/summary
{"detail":"gold.fact_complaint does not exist: run the P2 CFPB pipeline first"}
```

The P1 fixture bank has no CFPB gold, hence the 503. Once the P2 CFPB pipeline has run, the
same call returns the latest month (this output is from four test complaints):

```console
$ curl -s -H "Authorization: Bearer $ENG" "localhost:8077/complaints/summary?month=2024-01-01"
{"month":"2024-01-01","totals":{"complaint_count":4,"timely_pct":"66.67","disputed_count":1,"with_narrative_count":2},"by_product":[{"complaint_count":3,"timely_pct":"50.00","disputed_count":1,"with_narrative_count":1,"product":"Mortgage"},{"complaint_count":1,"timely_pct":"100.00","disputed_count":0,"with_narrative_count":1,"product":"Credit card"}],"note":"CFPB complaints received in the month; US data, so region scopes do not apply. timely_pct counts only complaints that carry a timely-response flag."}
```

The masked `account_id` depends on the salt, so yours will differ. Account 3 is in north
Moravia, so the Prague analyst gets 404, not 403: the API does not reveal that it exists.

## Power BI semantic model

[`bi/e1/README.md`](../../../bi/e1/README.md) is the model's definition as code: tables,
star relationships, DAX measures, row-level security and the connection. Summary:

| Setting | Value |
| --- | --- |
| Connector | Azure Databricks, the SQL warehouse of `e1_bank_dev` or `e1_bank_prod` |
| Identity | A service principal in `analysts`, so Unity Catalog masks and row filters apply |
| Storage mode | Import for `agg_customer_segment` and dimensions; DirectQuery for `fact_transaction` |
| Tables | `gold.agg_customer_segment`, `agg_account_month`, `fact_account_balance_daily`, `fact_loan`, `dim_account`, `dim_client`, `dim_district`, `dim_date` |
| RLS | One role per Berka region (`analysts_prague`, ...), filtering `dim_district[region]` and `agg_customer_segment[region]` |
| Refresh | After the nightly gold job; after a salt rotation |

Checks before publishing: no visible segment cell under 10 clients; viewing as each role shows
only that region; birth dates show as 1 January and client ids are hashed. Not built or run
here: there is no committed TMDL export yet.

## Generators and checks you can run locally

All of these ran clean here (exit 0):

```console
$ python -m e1.catalog.generate --check
$ python -m e1.contracts.generate --check
$ python -m e1.governance.policy --check
$ python -m e1.recovery.gov_tables --check
$ python -m e1.serving.segments --check
$ python -m e1.contracts.policy
policy ok: 18 tables, 8 contracts
```

After editing `e1/catalog/columns.py`, run each generator without `--check`, then commit the
code and the generated files together.

## Tests

| Tests | Covers |
| --- | --- |
| `tests/e1/catalog/test_catalog.py`, `test_export.py` | Catalog consistency, generated files current, Parquet export |
| `tests/e1/contracts/test_generate.py`, `test_policy.py`, `test_compat.py` | Contract generation, P01 to P05, breaking-change classification |
| `tests/e1/governance/test_policy.py`, `test_pii_scan.py`, `test_salt.py`, `test_access_review.py` | Governance SQL, detectors and drift, salt validation and rotation, review rows |
| `tests/e1/recovery/test_backup.py`, `test_restore.py`, `test_retention.py`, `test_gov_tables.py` | Clone names and pruning, drill evaluation, retention cut-offs and exemptions, generated recovery SQL (with a fake SQL runner) |
| `tests/e1/serving/test_masking.py`, `test_segments.py`, `test_api.py` | Python masks match the SQL rules, suppression, API roles, regions, paging |

```console
$ pytest tests/e1/recovery tests/e1/serving tests/e1/governance tests/e1/contracts tests/e1/catalog
138 passed in 3.27s
```

## What can go wrong

| Symptom | Cause | What to do |
| --- | --- | --- |
| `python -m e1.catalog.export` stops with `ArrowInvalid: Column '_run_id' is declared non-nullable but contains nulls` | The database was built before the fix: its unknown members (`-1`) have no `_run_id` yet, or an inferred member was created by hand with `gold.ensure_inferred_*` and no run id | Run `engine gold dims` (or `engine run`) once; it stamps those rows with its run, then export again |
| API exits at start with `salt must be 32-128 lowercase hex characters` | `E1_HASH_SALT` is not hex | Use `python -c "import secrets; print(secrets.token_hex(32))"` |
| API exits with `E1_API_DSN (or E1BANK_DSN) is not set` or `E1_HASH_SALT is not set` | Missing settings | Set them |
| Every call returns 401 | No `Authorization: Bearer <token>`, or the token is not in `E1_API_TOKENS` | Check the token list |
| An analyst gets 404 for an account that exists | The account's region is outside the token's regions | Expected |
| `/segments` shows only suppressed cells | Fewer than 10 clients per cell (always the case on the fixture bank) | Expected; load the full Berka data |
| `--check` fails in CI | A generated file is stale | Run the generator without `--check` and commit |
| `e1.contracts.compat` fails | A breaking change without a major version bump in `e1/contracts/versions.py` | Bump the major version, or make the change non-breaking |
| Restore drill fails | Row count or checksum differs from the clone, or RPO (24 h) / RTO (4 h) missed | Check that last night's backup ran; read `gov.restore_drill.notes` |

## Known limits

- The catalog, contracts, masks, row filters and recovery jobs cover the 18 P1 tables only.
  P2 to P5 tables (for example `silver.complaint.narrative`, `silver.dld_broker.phone` and
  `email`, `gold.dim_counterparty`) and `gold.agg_customer_segment` are not in the catalog, so
  they get no Unity Catalog mask, contract or backup.
- `gov.contract_test_result`, `gov.cost_daily` and `gov.drift_check` are created, but nothing
  writes them yet.
- `salt_mode = table` needs Unity Catalog to let a mask read a table its caller cannot; this
  is still to confirm.
- The Power BI model is documented, not committed as TMDL.
