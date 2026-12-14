# P1: core-banking batch (Berka replay to gold)

P1 is the batch line for the bank's own core-banking data. A replay engine feeds the Berka
(PKDD'99 Czech bank) dataset into a Postgres `src` schema one business day at a time, as if a
real core-banking system were writing it. The `de_core` engine then reads the changes,
lands them in `bronze`, checks and translates them into `silver`, and builds a star schema in
`gold` with amounts in Czech koruna (CZK) and UAE dirham (AED). Every step is recorded in the
`ctl` control tables. This guide describes every part of the line: the source, the config
files, each table per layer, the run lifecycle, how to run it locally and on a schedule, the
checks, the tests and what can go wrong.

## Contents

- [At a glance](#at-a-glance)
- [Data flow](#data-flow)
- [The source: the Berka replay](#the-source-the-berka-replay)
- [Config files](#config-files)
- [Tables per layer](#tables-per-layer)
- [FX rates: silver.fx_rate_daily](#fx-rates-silverfx_rate_daily)
- [Gold build](#gold-build)
- [The run lifecycle (`engine run`)](#the-run-lifecycle-engine-run)
- [Run it locally (worked example)](#run-it-locally-worked-example)
- [Run it on a schedule](#run-it-on-a-schedule)
- [Other P1 commands](#other-p1-commands)
- [Checks](#checks)
- [Tests](#tests)
- [What can go wrong](#what-can-go-wrong)
- [Known limits](#known-limits)

## At a glance

| Item | Value |
| --- | --- |
| Pipeline id | `e1_p1_core_banking` |
| Config folder | [`specs/E1-uae-bank/P1-core-banking-batch/`](../../../specs/E1-uae-bank/P1-core-banking-batch/) |
| Source | Postgres schema `src`, filled by `engine replay` (code in [`e1/replay/`](../../../e1/replay/)) |
| Engine | `engine run` ([`de_core/engine/run.py`](../../../de_core/engine/run.py)) plus the P1 gold step ([`e1/p1/engine_steps.py`](../../../e1/p1/engine_steps.py)) |
| Layers | `src` → `bronze.berka__*` → `silver.*` (+ `quarantine.*`) → `gold.dim_*`, `gold.fact_*`, `gold.agg_account_month` |
| Load type | Watermark on `updated_at` with a 5-minute overlap; `district` is a full load |
| Gold SQL | [`sql/e1/p1/gold/`](../../../sql/e1/p1/gold/) (`ddl/`, `refresh/`, `facts/`) and [`sql/e1/p1/silver/000_fx_rate_daily.sql`](../../../sql/e1/p1/silver/000_fx_rate_daily.sql) |
| Schedule | Airflow DAG `e1_berka_daily` (01:00 Asia/Dubai), then `e1_gold_daily` (asset-triggered) |
| Column reference | [docs/e1/data_dictionary.md](../../e1/data_dictionary.md) (generated, every silver and gold column) |
| Runs locally here | Yes. The full sequence below was run on the fixture bank in this repo. |

Terms such as *watermark*, *quarantine*, *inferred member* and *SCD Type 1* are explained in
the [glossary](../glossary.md).

## Data flow

```mermaid
flowchart LR
    subgraph replay["Berka replay (e1/replay)"]
        asc[".asc files<br/>data/berka or tests/e1/replay/fixtures"] -->|engine replay init| rs["replay.* staging"]
        rs -->|engine replay advance| src["src.* tables<br/>+ src.replay_clock<br/>+ src.outbox"]
    end
    src -->|"step 3: extract (one snapshot)"| br["bronze.berka__*<br/>append-only"]
    br -->|"step 4: validate (quality.yaml)"| q["quarantine.*"]
    br -->|"step 5: transform + MERGE"| sv["silver.*"]
    ecb["ECB CSV<br/>(USD, CZK per EUR)"] -->|engine fx bootstrap /<br/>e1_ecb_rates DAG| fx["silver.fx_rate_daily"]
    sv -->|"step 6: gold dims"| dims["gold.dim_date, dim_district,<br/>dim_client, dim_account"]
    sv --> facts["gold.fact_transaction<br/>fact_account_balance_daily<br/>fact_loan, agg_account_month"]
    fx --> facts
    dims --> facts
    src -.->|"src.outbox (P4 CDC)"| p4["P4 streaming"]
```

Everything from step 4 to the watermark update runs in one database transaction, so a failure
in silver or gold leaves no half-written layer behind.

## The source: the Berka replay

The replay turns eight static Berka files into a live-looking core-banking database. It lives
in [`e1/replay/`](../../../e1/replay/) and is driven by `engine replay`.

| Element | What it is |
| --- | --- |
| Input files | `account.asc`, `card.asc`, `client.asc`, `disp.asc`, `district.asc`, `loan.asc`, `order.asc`, `trans.asc` (semicolon-delimited). The full set goes in `data/berka/` (git-ignored, see [`data/README.md`](../../../data/README.md)); a tiny fixture bank is committed in [`tests/e1/replay/fixtures/`](../../../tests/e1/replay/fixtures/). |
| `replay.*` schema | Staging: every file loaded once by `engine replay init`. |
| `src.*` schema | What P1 reads: `district`, `account`, `client`, `disposition`, `standing_order`, `transaction`, `loan`, `card`. Each row has `created_at` and `updated_at`. Created by migration `0002_src_berka`. |
| `src.replay_clock` | One row (`id = 1`) with `replay_date`, the business day the bank has reached. |
| `src.outbox` | Business events (`AccountOpened`, `TransactionPosted`, `LoanStatusChanged`) written in the same transaction as the day's changes, for P4. Migration `0004_outbox`. |
| Date shift | Berka dates (1993 to 1998) are moved forward 28 years: 2021-01-01 to 2026-12-31. |
| Loans | A loan recorded as finished (A or B) is inserted as running (A as C, B as D) and switched to its recorded status on its maturity date, so status changes happen over time. |
| Transactions | Each replay day is one database transaction: every row of that day lands and the clock moves, or nothing does. `src.account.current_balance` is kept up to date by the replay. |

Dataset sizes:

| Data set | districts | accounts | clients | dispositions | standing orders | transactions | loans | cards | Replay days |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Full Berka (`data/berka`) | 77 | 4,500 | 5,369 | 5,369 | 6,471 | 1,056,320 | 682 | 892 | 2021-01-01 to 2026-12-31 |
| Fixture bank (`tests/e1/replay/fixtures`) | 2 | 3 | 4 | 4 | 2 | 11 | 2 | 1 | 2021-01-01 to 2021-03-05 (64 days) |

## Config files

All four files sit in `specs/E1-uae-bank/P1-core-banking-batch/`. The full key reference for
`pipeline.yaml` v2, `contract.yaml` and quality profiles is in the
[configuration reference](../configuration-reference.md).

### `pipeline.yaml`

Declares the source, the defaults and the eight entities. The defaults block:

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

What these mean in practice:

- **Watermark.** Each run reads rows whose `updated_at` is after the last stored value, minus
  5 minutes of overlap. The overlap re-reads a few rows; the MERGE skips unchanged ones.
- **Newer wins.** In the MERGE, a row only replaces silver when its `_src_updated_at` is newer.
- **Soft delete.** A key that disappears from the source is flagged `is_deleted = true` by
  `engine reconcile-keys`, never removed.
- **Quarantine threshold.** If more than 1% of an entity's batch is quarantined, the run ends
  with return code 3 and gold is not written.
- **Schema drift.** A new nullable source column is added to bronze with a warning; a dropped
  or retyped column stops the run with return code 4.

One entity, as written in the file (the transaction entity shows every column feature):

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
    columns:
      - {source: trans_id, target: trans_id, type: bigint, nullable: false}
      - {source: account_id, target: account_id, type: bigint, nullable: false,
         references: silver.account.account_id, on_missing: inferred_member}
      - {source: type, target: direction, type: text, nullable: false,
         transform: code_map(trans_direction)}
      - {source: [amount, type], target: signed_amount_czk, type: "numeric(12,2)",
         nullable: false, transform: signed_amount}
      - {source: account, target: counterparty_account, type: text,
         transform: blank_or_zero_to_null, pii: true}
```

The `gold:` block in the file lists the eight gold tables, their kind, grain and
dependencies. It is descriptive: P1 gold is built by the registered gold step, not from that
block (see [Known limits](#known-limits)).

### `contract.yaml`

The source contract: every `src` table and column with the type P1 expects, written as
Postgres `format_type()` prints it. `engine drift-check` and the drift step of `engine run`
compare the live source with it before anything loads.

### `quality.yaml`

Source-layer rules. They run on each entity's bronze batch (run step 4), before the silver
transforms. Inline `rules:` in `pipeline.yaml` are target-layer rules that run after the
transforms.

| Rule | Entity | Kind | Checks | Action | Reason code |
| --- | --- | --- | --- | --- | --- |
| T01 | transaction | unique | One row per `trans_id`; keep the newest `_src_updated_at` | fix | (duplicates dropped) |
| T02 | transaction | range | `amount` is zero or more | quarantine | `NEGATIVE_AMOUNT` |
| T03 | transaction | allowed | `type` in PRIJEM, VYDAJ, VYBER | quarantine | `UNKNOWN_TYPE` |
| T04 | transaction | reference | `account_id` exists in `silver.account` or this run's batch | warn | `ORPHAN_ACCOUNT` |
| T05 | transaction | cross_table | `trans_date` on or before the replay clock | quarantine | `FUTURE_DATE` |
| T06 | transaction | cross_column | Running balance chains within the day or to the previous day | warn | `BALANCE_BREAK` |
| T07 | transaction | cross_column | Blank `k_symbol` becomes NULL | fix | `BLANK_K_SYMBOL` |
| D01a | district | cross_column | `unemp_rate_95` of `?` becomes NULL, flag raised | fix | `MISSING_VALUE` |
| D01b | district | cross_column | `crimes_95` of `?` becomes NULL, flag raised | fix | `MISSING_VALUE` |
| C01 | client | cross_column | Birth number parses as YYMMDD (women: month + 50) and the day exists | quarantine | `BAD_BIRTH_NUMBER` |
| A01 | account | allowed | `frequency` is a known code | quarantine | `UNKNOWN_FREQUENCY` |
| P01 | disposition | allowed | `type` is OWNER or DISPONENT | quarantine | `UNKNOWN_ROLE` |
| L01 | loan | allowed | `status` in A, B, C, D | quarantine | `UNKNOWN_STATUS` |
| L02 | loan | allowed | `duration` in 12, 24, 36, 48, 60 | quarantine | `UNKNOWN_DURATION` |
| L03 | loan | cross_column | `amount > 0 AND payments > 0` | quarantine | `NON_POSITIVE_AMOUNT` |
| K01 | card | allowed | `type` in junior, classic, gold | quarantine | `UNKNOWN_CARD_TYPE` |
| O01 | standing_order | range | `amount` at least 0.01 | quarantine | `NON_POSITIVE_AMOUNT` |
| R01 | every entity | statistical | Quarantined share of the batch is 1% or less | fail | `quarantine_share` |

T06 stays a warning on purpose: on the full data 47,716 of 1,056,320 rows (4.5%) have no
matching prior balance, because Berka does not record same-day order. Quarantining them would
remove real transactions. The count is logged per run as a `ctl.step_log` row named
`rule:e1_p1_core_banking.T06`.

### `code_map.yaml`

Czech codes and their English values. `engine silver` (and so `engine run`) loads it into
`silver.code_map`; each domain is replaced as a whole. Domains: `trans_type`,
`trans_direction`, `operation`, `k_symbol`, `frequency`, `disp_type`, `loan_status`,
`order_symbol`. Example:

```yaml
  loan_status:           # loan.status
    A: finished, paid
    B: finished, not paid
    C: running, on time
    D: running, in debt
```

## Tables per layer

### Source to bronze to silver

| Entity | `src` table | Bronze table | Silver table | Quarantine table | Primary key | Load |
| --- | --- | --- | --- | --- | --- | --- |
| transaction | `src.transaction` | `bronze.berka__trans` | `silver.transaction` | `quarantine.transaction` | `trans_id` | watermark, filtered to `trans_date <= replay_date` |
| account | `src.account` | `bronze.berka__account` | `silver.account` | `quarantine.account` | `account_id` | watermark |
| client | `src.client` | `bronze.berka__client` | `silver.client` | `quarantine.client` | `client_id` | watermark |
| disposition | `src.disposition` | `bronze.berka__disp` | `silver.disposition` | `quarantine.disposition` | `disp_id` | watermark |
| loan | `src.loan` | `bronze.berka__loan` | `silver.loan` | `quarantine.loan` | `loan_id` | watermark |
| card | `src.card` | `bronze.berka__card` | `silver.card` | `quarantine.card` | `card_id` | watermark |
| standing_order | `src.standing_order` | `bronze.berka__order` | `silver.standing_order` | `quarantine.standing_order` | `order_id` | watermark |
| district | `src.district` | `bronze.berka__district` | `silver.district` | `quarantine.district` | `district_id` | full |

**Bronze** tables are append-only. They hold the source columns as read, plus the audit
columns `_run_id`, `_ingested_at`, `_source_ref` (source table and watermark range),
`_row_hash` and `_src_updated_at`. Bronze is committed at step 3 and is never rolled back: it
is the record of what was read.

**Silver** tables hold typed, translated columns plus `_run_id`, `_ingested_at`,
`_source_ref`, `_row_hash` (SHA-256 of the business columns), `_src_updated_at` and
`is_deleted`. Every silver column, its type, class and mask is listed in the
[data dictionary](../../e1/data_dictionary.md). Notable transforms:

| Silver column | From | Transform |
| --- | --- | --- |
| `silver.transaction.direction` | `type` | `code_map(trans_direction)`: credit or debit |
| `silver.transaction.signed_amount_czk` | `amount`, `type` | `signed_amount`: negative for debits |
| `silver.transaction.category_en` | `k_symbol` | `code_map(k_symbol)`, blank becomes `unspecified` |
| `silver.transaction.counterparty_account` | `account` | `blank_or_zero_to_null`; PII |
| `silver.client.birth_date` | `birth_number` | `birth_number_to_date(shift_years=28)`; PII |
| `silver.client.gender` | `birth_number` | `birth_number_to_gender` (F when month > 50) |
| `silver.loan.maturity_date` | `granted_date`, `duration` | `add_months` |
| `silver.loan.is_problem` | `status` | `in_set(B\|D)` |
| `silver.district.unemployment_rate_95_missing` | `unemp_rate_95` | `is_question_mark` |

The raw birth number stops at bronze (`passthrough: false` on `client`).

**Quarantine** tables keep the failing row *as its source row* (the bronze columns) plus
`quarantine_id`, `rule_id`, `reason`, `failed_rules`, `status` (`open`, `resolved`,
`discarded`), `run_id`, `quarantined_at` and `resolved_run_id`. One shape per entity means
`engine reprocess` can re-check any row. The full column list is in the
[control schema reference](../control-schema-reference.md).

**Stage** tables (`stage.<entity>__src`, `stage.<entity>`, `stage.<entity>__keys`) are
working tables the engine rebuilds every run. Do not read them.

### Gold

| Table | Kind | Grain | Built from | Notes |
| --- | --- | --- | --- | --- |
| `gold.dim_date` | reference | One calendar day, 2021-01-01 to 2027-12-31 | generated | `is_ecb_working_day` from the FX table |
| `gold.dim_district` | dimension, SCD Type 1 | One district | `silver.district` | Unknown member `-1` |
| `gold.dim_client` | dimension, SCD Type 1 | One client | `silver.client`, `gold.dim_district` | Unknown member `-1`; inferred members |
| `gold.dim_account` | dimension, SCD Type 1 | One account | `silver.account`, `disposition`, `card`, `loan`, `gold.dim_client` | Owner, card type, loan flag; inferred members |
| `gold.fact_transaction` | transaction fact | One transaction | `silver.transaction`, `gold.dim_account`, `silver.fx_rate_daily` | Partitioned by month of `trans_date` (`gold.fact_transaction_YYYY_MM`) |
| `gold.fact_account_balance_daily` | periodic snapshot | One open account per day | `gold.fact_transaction` | Balances are semi-additive |
| `gold.fact_loan` | accumulating snapshot | One loan | `silver.loan`, `gold.dim_account`, `gold.fact_transaction` | Payments counted from UVER debits |
| `gold.agg_account_month` | aggregate | One account per month | snapshot and transaction fact | Credits, debits, closing and average balance in AED |
| `gold.facts_state` | control | One row per target (`p1_facts`) | the fact build | `silver_run_id`, `snapshot_through`, `last_gold_run_id`: how far the facts have caught up |

An **inferred member** is a placeholder dimension row made when a fact arrives before its
dimension (for example a transaction for an account silver has not seen yet). The real row
later completes it in place with the same surrogate key.

## FX rates: `silver.fx_rate_daily`

ECB publishes no AED rate, so P1 derives it through the euro and the US dollar peg
([`e1/p1/fx.py`](../../../e1/p1/fx.py)):

```text
AED per CZK = (USD per EUR / CZK per EUR) x 3.6725
```

| Element | What it is |
| --- | --- |
| `bronze.ecb__exr` | Raw ECB observations, appended for lineage |
| `silver.fx_rate_daily` | One row per currency (`USD`, `CZK`, `AED`) per calendar day: `per_eur`, `aed_per_unit`, `source_date`, `rate_carried_forward` |
| Weekends and ECB holidays | Carry the last published rate forward with `rate_carried_forward = true` |
| Loaded by | `engine fx bootstrap` (once, audited `ctl.run`) and the `e1_ecb_rates` DAG daily ([P2 guide](p2-orchestration-and-api-sources.md#ecb-reference-rates)) |
| Rule X01 | A rate of zero or below fails the load (`NonPositiveRateError`), no retry |

The fact build needs a CZK rate for every day it touches. No rate, no AED: the build stops
with return code 3 and writes nothing.

## Gold build

Gold is built by the gold step `p1_gold`, which [`e1/p1/engine_steps.py`](../../../e1/p1/engine_steps.py)
registers for `e1_p1_core_banking`. `engine run` calls it inside its run transaction, after
the silver MERGE and before the watermark moves. The same code is exposed on its own as
`engine gold dims` and `engine gold facts`.

### Dimensions (`e1/p1/gold_dims.py`)

1. `ddl/001_dimensions.sql` (idempotent) creates the dimensions, their functions and the
   unknown members.
2. `refresh/` runs one statement per file, in name order: `010_dim_date.sql`,
   `020_dim_district.sql`, `030_dim_client.sql`, `040_inferred_owners.sql`,
   `050_dim_account.sql`.

Each file writes one `ctl.step_log` row named `gold:<file stem>` with inserted, updated and
inferred counts.

### Facts (`e1/p1/gold_facts.py`)

The fact build is incremental. `gold.facts_state` remembers the highest silver `_run_id`
the facts have caught up to and the replay day the snapshots reach. Files in
`sql/e1/p1/gold/facts/`, in the order the build runs them:

| Order | File | Table | Does |
| --- | --- | --- | --- |
| 1 | `010_touched_transactions.sql` | `_tx_touched` (temp) | Transactions silver changed since the last build |
| 2 | `020_inferred_accounts.sql` | `gold.dim_account` | Inferred members for accounts gold has never seen |
| 3 | `050_snapshot_ranges.sql` | `_snap_range` (temp) | Account-days the snapshot must rebuild |
| 4 | `030_fact_transaction_delete.sql` | `gold.fact_transaction` | Remove soft-deleted transactions |
| 5 | `040_fact_transaction_upsert.sql` | `gold.fact_transaction` | Upsert changed transactions with AED amounts |
| 6 | `045_fact_transaction_realign.sql` | `gold.fact_transaction` | Realign owner and district keys with `dim_account` |
| 7 | `055_snapshot_drop_deleted.sql` | `gold.fact_account_balance_daily` | Drop snapshot rows of deleted accounts |
| 8 | `060_snapshot_delete.sql` | `gold.fact_account_balance_daily` | Clear the rebuild range |
| 9 | `070_snapshot_insert.sql` | `gold.fact_account_balance_daily` | Rebuild the range up to the replay clock |
| 10 | `080_fact_loan_upsert.sql` | `gold.fact_loan` | Recompute every loan |
| 11 | `085_fact_loan_delete.sql` | `gold.fact_loan` | Remove deleted loans |
| 12 | `090_agg_month_delete.sql` | `gold.agg_account_month` | Clear touched months |
| 13 | `092_agg_month_drop_deleted.sql` | `gold.agg_account_month` | Drop months of deleted accounts |
| 14 | `095_agg_month_insert.sql` | `gold.agg_account_month` | Rebuild touched months |

Before step 5 the build checks every needed day has a CZK rate. After step 14 it reconciles
gold against silver: transaction count and CZK total, and the snapshot's closing balances on
the replay day against `silver.account.current_balance_czk`. A mismatch stops the build with
return code 3 and writes nothing. Then `gold.facts_state` moves forward and the facts are
analysed.

## The run lifecycle (`engine run`)

```mermaid
flowchart TD
    A["1. Lock and open<br/>advisory lock on the pipeline id;<br/>apply config; open or resume ctl.run"] -->|lock held| S["skipped run, code 2"]
    A --> B["2. Schema drift<br/>live src vs contract.yaml"]
    B -->|dropped or retyped column| F4["code 4, nothing loads"]
    B --> C["3. Extract to bronze<br/>one snapshot, committed"]
    C --> D["4. Validate<br/>quality.yaml rules, quarantine"]
    D --> E["5. Transform and MERGE into silver"]
    E --> G["6. Gold step p1_gold<br/>dims then facts"]
    G --> W["7. Watermark<br/>moves only if every step returned 0, 1 or 2"]
    W --> H["8. Close run, write observations"]
    D -.->|"quarantine share > 1%"| Q3["code 3: gold skipped, watermark stays"]
    G -.->|"missing FX rate or no reconciliation"| Q3
```

| Step | `ctl.step_log.step` names | Writes |
| --- | --- | --- |
| 1 | `lock` | `ctl.run` (status `running`), `ctl.pipeline`, `ctl.pipeline_entity`, `ctl.column_map`, `ctl.quality_rule` |
| 2 | `schema_drift` | Bronze columns added for new nullable source columns |
| 3 | `extract_bronze` (one per entity) | `bronze.berka__*`, `ctl.reconciliation` layers `src` and `bronze` |
| 4 | `rule:<pipeline>.<rule id>[@entity]`, `validate` | `quarantine.*` |
| 5 | `silver_merge` | `silver.*`, `silver.code_map`, `ctl.reconciliation` layers `silver` and `quarantine` |
| 6 | `gold:<file stem>`, `gold:check` | `gold.*` |
| 7 | `watermark` | `ctl.watermark` |
| 8 | `observe` | `ctl.observation`; `ctl.run` closed with its return code |

**Return codes** (the same 0 to 4 every pipeline in this repo uses; see the
[control schema reference](../control-schema-reference.md)):

| Code | Meaning in P1 |
| --- | --- |
| 0 | Success |
| 1 | Success, some rows quarantined (under the 1% threshold) |
| 2 | No new data, or skipped because another run holds the lock |
| 3 | Quality threshold breached: quarantine above 1%, missing FX rate, or gold not matching silver. Silver may be loaded, gold and the watermark are not |
| 4 | Failure: schema drift, an error, retries exhausted |

**Resume.** A run that failed after step 3 is resumed by the next `engine run`: same run id,
its bronze rows, steps 4 to 8 again, `params.attempts` + 1. `--no-resume` starts a new run
instead. A run whose last attempt ended with code 3 because validation breached
(`params.breach = "validation"`) is not resumed: its bronze would breach again, so it stays
closed and the next run extracts the window afresh. A code 3 from gold (`params.breach = "gold"`,
for example a missing FX rate) still resumes.

**Retries.** Step 3 and steps 4 to 7 are retried on transient errors (connection drops,
serialization failures) with exponential backoff; counts go to `params.retries`.

## Run it locally (worked example)

This sequence was run in this repo against a scratch Postgres 16 database, using the fixture
bank. The outputs below are real. For a full local setup (Docker Postgres, `.env`) see
[getting started](../getting-started.md).

**1. Point at a database and migrate.**

```bash
export E1BANK_DSN=postgresql://e1bank:change-me@localhost:5432/e1bank
engine db upgrade
```

**2. Stage the bank and check the clock.** Use `--data-dir data/berka` for the full dataset.

```console
$ engine replay init --data-dir tests/e1/replay/fixtures
replay staged: {'district': 2, 'account': 3, 'client': 4, 'disposition': 4, 'standing_order': 2, 'transaction': 11, 'loan': 2, 'card': 1}
$ engine replay status
district                2
account                 3
client                  4
disposition             4
standing_order          2
transaction            11
loan                    2
card                    1
replay date      2020-12-31
staged range     2021-01-01 to 2021-03-05
days remaining   64
transactions     0 of 11
```

**3. Replay 30 days.**

```console
$ engine replay advance --days 30
replayed 2021-01-01 to 2021-01-30
replayed 30 day(s): 2021-01-01 to 2021-01-30
```

**4. Check the config and the source contract.**

```console
$ engine config validate specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
e1_p1_core_banking: 8 entities, hash be1578b0b5c462554d71ff7f5f3ba826379c0d8c6dbcd86f1e7966dc8e8d942e
$ engine drift-check -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
src.transaction: no change
src.account: no change
...
src.district: no change
```

**5. Run the pipeline before any FX rates exist.** This shows the FX gate:

```console
$ engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
rule e1_p1_core_banking.D01a: fixed 1 rows of district (MISSING_VALUE)
rule e1_p1_core_banking.D01b: fixed 1 rows of district (MISSING_VALUE)
run 1 (incremental): return code 3
extract transaction      read         8
...
silver  transaction      staged         8
...
gold    6 steps, 2,565 rows
$ echo $?
3
```

`ctl.step_log` for run 1 shows why (abridged):

```text
 step_no |       step        | status    | rc | message
      57 | gold:check        | failed    |  3 | no CZK rate in silver.fx_rate_daily for 2021-01-01, 2021-01-02, ...
      58 | watermark         | skipped   |  3 | a step returned 3 or 4: the watermark stays
      59 | observe           | succeeded |  0 | 38 observations, 0 breached
```

**6. Load FX rates.** Offline, from an ECB-format CSV. With no `--csv` the command calls the
ECB Data Portal. For the fixture bank, a synthetic file in the real ECB layout can be written
with `e1.p1.ecb_synth.write_synthetic_ecb` (made-up rates, used by tests and the inspector
demo):

```console
$ python -c "from datetime import date; from pathlib import Path; from e1.p1.ecb_synth import write_synthetic_ecb; write_synthetic_ecb(Path('/tmp/ecb_fixture_bank.csv'), date(2020,12,15), date(2021,3,31))"
$ engine fx bootstrap -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml \
    --csv /tmp/ecb_fixture_bank.csv --start 2021-01-01 --end 2021-03-31
run 2: 154 ECB observations, 270 daily rows, inserted 270, updated 0
```

**7. Run again.** The failed run 1 is resumed (attempt 2) and now succeeds:

```console
$ engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
run 1 (incremental, resumed attempt 2): return code 0
silver  district         staged         2
...
gold    19 steps, 162 rows
```

**8. Replay the rest and run incrementally.**

```console
$ engine replay advance --days 34
replayed 2021-01-31 to 2021-03-05
replayed 34 day(s): 2021-01-31 to 2021-03-05
$ engine run specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
run 4 (incremental): return code 0
extract transaction      read        11
...
gold    19 steps, 118 rows
observe transaction:p50:amount_czk = 1700.0 outside [200.0, 600.0]
observe transaction:p95:amount_czk = 1700.0 outside [7025.0, 21075.0]
```

The `observe` lines are warnings: a distribution check left its band, the run still ends
with code 0.

**9. Build gold on its own (optional).** With nothing new it returns 2 (and exits 2) and shows
the reconciliation:

```console
$ engine gold facts -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
run 5 (no silver runs after 4, snapshot through 2021-03-05): return code 2
010_touched_transactions         _tx_touched                                 0
...
reconcile transaction      silver        11          28,552.50  gold        11          28,552.50  matches
reconcile account_balance  silver         3          20,452.50  gold         3          20,452.50  matches
$ engine gold dims -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
run 6 (as of 2021-03-05)
010_dim_date           gold.dim_date      inserted      0  updated      0  inferred    0
...
```

**10. Look at the result.**

```sql
SELECT run_id, status, return_code, params->>'mode' AS mode FROM ctl.run ORDER BY run_id;
SELECT * FROM ctl.watermark WHERE pipeline_id = 'e1_p1_core_banking';
SELECT * FROM ctl.reconciliation WHERE run_id = 4;
SELECT * FROM gold.facts_state;
```

The [Pipeline Inspector](../inspector-user-guide.md) shows the same runs, steps and rows in a
browser; `make inspect-demo` builds a demo database by running this engine over the fixture
bank.

## Run it on a schedule

Two Airflow DAGs, built from YAML by the DAG factory
([P2 guide](p2-orchestration-and-api-sources.md#the-dag-factory)):

| DAG | Schedule | Tasks | Callable |
| --- | --- | --- | --- |
| `e1_berka_daily` | `0 1 * * *` Asia/Dubai | `replay_advance` → `p1_engine` (gate on code 3) → `publish_assets` (`e1/silver/berka`) | `e1.p2.berka.advance_replay`, `e1.p2.berka.run_p1_engine` |
| `e1_gold_daily` | Assets `e1/silver/berka` and `e1/silver/fx_rate_daily` | `gold.build_dimensions` → `gold.build_facts` (gate on 3) → `reconcile` (gate on 3) → `publish_assets` (`e1/gold/daily`) | `e1.p2.gold.build_dimensions`, `build_facts`, `reconcile` |

- `advance_replay` replays exactly one Berka day per data interval. `ctl.replay_interval`
  (`interval_start`, `interval_end`, `replay_date`, `status` of `pending`, `done` or
  `exhausted`) records which day an interval produced, so a rerun returns code 2 instead of
  replaying a second day. When the staged data runs out it returns 2 with status `exhausted`.
- `run_p1_engine` runs `engine run` once. A failure inside the engine is recorded in
  `ctl.run` and re-raised, so Airflow retries the task.
- `e1_gold_daily` takes the same pipeline lock as `engine run`. If the lock is held it returns
  2 and the next asset event retries. Because `engine run` already builds gold, this DAG
  normally finds nothing new (code 2) unless FX rates arrived later than the Berka load.
- `e1_gold_daily` has a deadline: an alert if a run has not finished 2 hours after it was
  queued (Airflow 3.1+).

Backfills of these DAGs follow the [backfill runbook](../../e1/runbooks/backfill.md).

## Other P1 commands

Every option is in the [CLI reference](../cli-reference.md). The ones that matter for P1:

| Command | Use it to |
| --- | --- |
| `engine extract <pipeline.yaml> [-e ENTITY] [--advance-watermark]` | Land bronze only (steps 3) |
| `engine validate -p <pipeline.yaml> [--run-id N]` | Run the quality profile over a run's bronze batch |
| `engine silver -p <pipeline.yaml> [--run-id N] [--from-stage]` | Validate, transform and MERGE a run's bronze rows into silver |
| `engine reprocess -p <pipeline.yaml> -e ENTITY [-r RULE] [--discard]` | Re-check open quarantine rows; passing rows are resolved and re-staged; `--discard` closes rows that still fail |
| `engine reconcile-keys -p <pipeline.yaml> [--allow-empty]` | Weekly hard-delete detection: flag silver rows whose key left the source |
| `engine run <pipeline.yaml> --from ISO --to ISO` | Backfill a window of `updated_at`; never moves the watermark |
| `engine run <pipeline.yaml> --rebuild-layer gold` | Empty the gold facts and rebuild them from silver |
| `engine run <pipeline.yaml> --rebuild-layer silver` | Empty silver, replay every bronze run in order, then rebuild gold |
| `engine replay prune-outbox --older-than-days 7` | Delete outbox events Debezium has already published |

`engine reconcile-keys` output on the fixture bank (no deletes):

```console
$ engine reconcile-keys -p specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml
run 21
transaction     source keys        11  silver        11  missing      0  deleted      0  revived      0  (soft)
account         source keys         3  silver         3  missing      0  deleted      0  revived      0  (soft)
...
```

An empty source key set while silver has rows is refused (it looks like an outage, not a
mass delete) unless `--allow-empty` is passed.

## Checks

| Check | Where it runs | Recorded in | Effect |
| --- | --- | --- | --- |
| Schema drift | Step 2 | `ctl.step_log` `schema_drift` | Code 4 on a dropped or retyped column |
| Quality rules (table above) | Step 4 | `ctl.step_log` `rule:*`, `quarantine.*` | Fix, warn, quarantine or fail (R01) |
| Target rules | Step 5 | `quarantine.*` | Not-null for required columns, `on_missing: quarantine` references, inline `rules:` |
| Layer reconciliation | Steps 3 and 5 | `ctl.reconciliation` (`src`, `bronze`, `silver`, `quarantine`) | `matches_source` false when silver + quarantine + duplicates differ from bronze |
| FX coverage | Step 6 | `ctl.step_log` `gold:check` | Code 3, nothing written |
| Gold against silver | Step 6 | `ctl.step_log` `gold:check` | Code 3 on a count, total or closing-balance mismatch |
| Observations | Step 8 | `ctl.observation` | Freshness (`freshness_s`, max 15 minutes), volume band (±50%), null rate of key columns, `p50`/`p95` of `amount_czk`; breaches are warnings |

Real `ctl.reconciliation` rows for one transaction run:

```text
 run_id |   entity    |   layer    | row_count | matches_source
     25 | transaction | src        |        11 | t
     25 | transaction | bronze     |        11 | t
     25 | transaction | silver     |        11 | t
     25 | transaction | quarantine |         0 | t
```

## Tests

| Test file | Covers | DB needed |
| --- | --- | --- |
| `tests/e1/replay/test_parse.py`, `test_replay.py`, `test_cli.py`, `test_outbox.py` | File parsing, date shift, day-by-day replay, outbox events | Parse: no; others: yes |
| `tests/e1/p1/test_fx.py` | ECB parsing, AED derivation, carry-forward, fail-fast on 404 | Partly |
| `tests/e1/p1/test_gold_dims.py`, `test_gold_facts.py` | Dimensions, inferred members, facts, reconciliation, FX gate | Yes |
| `tests/e1/p1/test_engine_run.py` | The whole `engine run` on the fixture bank: lock, failure and reprocess, missing FX rate, reconcile-keys, observations, backfill, rebuilds, CLI | Yes |
| `tests/de_core/silver/*`, `tests/de_core/validate/*`, `tests/de_core/engine/*` | Silver MERGE, quality rules, engine units, backfill | Mostly |
| `tests/e1/p1/test_full_data.py`, `test_engine_full_data.py`, `tests/e1/replay/test_full_data.py` | The full Berka dataset | Yes; marked `slow`, need `--run-slow` and `BERKA_DATA_DIR` |

Database tests get a fresh database per test: a temporary Postgres 16 cluster started with
`initdb`, or the server in `E1_TEST_DSN`.

```console
$ pytest tests/e1/p1 tests/e1/p2 tests/e1/orchestration tests/e1/replay
160 passed, 4 skipped in 215.88s (0:03:35)
```

The 4 skips are the slow full-data tests. They were not run here (the Berka files are not in
this sandbox).

## What can go wrong

| Symptom | Cause | What to do |
| --- | --- | --- |
| `engine run` exits 3, `gold:check` says `no CZK rate in silver.fx_rate_daily for ...` | FX rates missing for days the facts need | Run `engine fx bootstrap` (or the `e1_ecb_rates` DAG) for those days, then `engine run` again: the failed run resumes |
| Exit 3 with `validate` failed and `R01@<entity>` `breached: true` | More than 1% of an entity's batch quarantined | Look at `quarantine.<entity>` (`rule_id`, `reason`). Fix the source (or the rule). Then `engine run` again: it prints `run N ended with return code 3 because validation breached: not resumed ...` and starts a new run that re-reads the window from the unmoved watermark. Close the old run's open quarantine rows with `engine reprocess -p ... -e <entity> --discard` |
| The next `engine run` after a breach returns 3 again, as a new run | The source row is still bad: the new run extracted it again | Fix the row at the source (a newer `updated_at`), or change the rule, and run again |
| `engine reprocess` reports `resolved 0 ... still open 1` after you fixed the source | Reprocess re-checks the quarantined row as it was stored, not the new source row | Expected. The corrected row arrives through the next run; discard the old row |
| Exit 4, `SchemaDriftError` | A source column was dropped or retyped against `contract.yaml` | Agree the change, update `contract.yaml` and the column mapping, then rerun |
| `another run holds the pipeline lock: skipped (return code 2)` | Another `engine run`, `engine gold ...` or the gold DAG holds the advisory lock | Wait; nothing was written |
| `observe ... outside [...]` lines | A volume or distribution observation left its band | Warning only. Common on the tiny fixture bank or after a large replay jump |
| `engine replay init` fails with `src and replay schemas missing` | Migrations not applied | `engine db upgrade` first |
| `engine db upgrade` fails with `DatabaseEncodingError: database '...' uses encoding SQL_ASCII; the warehouse needs UTF8` (exit 4) | The database uses `SQL_ASCII` encoding (an `initdb` without `-E UTF8` under a `C` locale); psycopg would return text as bytes | Recreate the database with `createdb -E UTF8 -T template0 --locale=C.UTF-8 <name>`, or the cluster with `initdb -E UTF8 --locale=C.UTF-8` |

More symptoms are in [troubleshooting](../troubleshooting.md); day-to-day operation
(quarantine handling, backfills, rollback) is in the [operations manual](../operations-manual.md).

## Known limits

- The `gold:` block of `pipeline.yaml` is documentation for P1. Gold is built by the
  registered gold step; the `build:` path it lists for `gold.dim_date`
  (`sql/gold/dim_date.sql`) does not exist. The real file is
  `sql/e1/p1/gold/refresh/010_dim_date.sql`.
- `engine reconcile-keys` is meant to run weekly but no DAG schedules it yet. Run it by hand.
- T06 (balance chain) is a warning, not a quarantine rule, by design.
- `gold.dim_date` covers 2021-01-01 to 2027-12-31 only.
- The full-data tests need the Berka files and are skipped by default.
