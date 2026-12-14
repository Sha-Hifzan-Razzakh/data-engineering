# P2: orchestration and the API and file sources

P2 has two halves. The first is the **orchestration layer**: an Airflow 3 platform where every
DAG is a small YAML file turned into a DAG by one factory, with a quality gate on return codes,
asset-based scheduling, pools per external API and alert hooks. The second is **four external
sources** loaded through the generic `de_core` API and file pipeline: CFPB consumer complaints,
FDIC bank data, Dubai Land Department (DLD) property records and ECB reference rates. Each
source lands raw records in `bronze`, MERGEs typed rows into `silver` and refreshes its own
`gold` tables. This guide describes the factory, every DAG, every source with its tables and
checks, how to run each one locally, and what can go wrong.

## Contents

- [At a glance](#at-a-glance)
- [How the pieces connect](#how-the-pieces-connect)
- [The DAG factory](#the-dag-factory)
- [The DAGs](#the-dags)
- [The generic API and file pipeline](#the-generic-api-and-file-pipeline)
- [CFPB consumer complaints](#cfpb-consumer-complaints)
- [FDIC BankFind](#fdic-bankfind)
- [Dubai Land Department (DLD)](#dubai-land-department-dld)
- [ECB reference rates](#ecb-reference-rates)
- [Running the Airflow platform](#running-the-airflow-platform)
- [Tests](#tests)
- [What can go wrong](#what-can-go-wrong)
- [Known limits](#known-limits)

## At a glance

| Source | Pipeline id | Config | Callables | DAG | Gold |
| --- | --- | --- | --- | --- | --- |
| CFPB | `e1_p2_cfpb` | [`cfpb/pipeline.yaml`](../../../specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml) | [`e1/p2/cfpb.py`](../../../e1/p2/cfpb.py) | `e1_cfpb_daily` | `gold.fact_complaint`, `gold.agg_complaint_month` |
| FDIC | `e1_p2_fdic` | [`fdic/pipeline.yaml`](../../../specs/E1-uae-bank/P2-orchestration/fdic/pipeline.yaml) | [`e1/p2/fdic.py`](../../../e1/p2/fdic.py) | `e1_fdic_weekly` | `gold.bank_quarter` |
| DLD | `e1_p2_dld` | [`dld/pipeline.yaml`](../../../specs/E1-uae-bank/P2-orchestration/dld/pipeline.yaml) | [`e1/p2/dld.py`](../../../e1/p2/dld.py), [`dld_landing.py`](../../../e1/p2/dld_landing.py) | `e1_dld_daily` | `gold.fact_property_transaction`, `gold.agg_dubai_mortgage_month`, `silver.dld_developer` |
| ECB | `e1_p1_core_banking` (P1 owns the FX table) | P1 `pipeline.yaml` | [`e1/p2/ecb.py`](../../../e1/p2/ecb.py) | `e1_ecb_rates` | feeds `silver.fx_rate_daily` |
| Berka (P1) | `e1_p1_core_banking` | P1 `pipeline.yaml` | [`e1/p2/berka.py`](../../../e1/p2/berka.py), [`e1/p2/gold.py`](../../../e1/p2/gold.py) | `e1_berka_daily`, `e1_gold_daily` | P1 gold ([P1 guide](p1-core-banking-batch.md)) |

Words such as *DAG*, *asset*, *pool*, *data interval* and *short-circuit* are in the
[glossary](../glossary.md).

## How the pieces connect

```mermaid
flowchart LR
    yaml["airflow/config/dags/*.yaml"] -->|load_dag_specs| spec["DagSpec (pydantic)"]
    spec -->|build_dag| dag["Airflow DAG"]
    dag -->|"PythonOperator → registry.invoke"| fn["task callable<br/>e1.p2.*  returns 0-4"]
    fn --> gate{"quality gate<br/>code in short_circuit list?"}
    gate -->|yes| skip["downstream skipped<br/>alert quality_threshold"]
    gate -->|no| next["next task"] --> pub["publish_assets<br/>(Asset outlets)"]
    pub -->|e1/silver/berka + e1/silver/fx_rate_daily| gold["e1_gold_daily"]

    cfpb["CFPB search API / CSV zip"] --> cfpbfn["e1.p2.cfpb"]
    fdic["api.fdic.gov/banks"] --> fdicfn["e1.p2.fdic"]
    dld["data/landing/dld/&lt;dataset&gt;/*.csv"] --> dldfn["e1.p2.dld"]
    ecb["ECB Data Portal CSV"] --> ecbfn["e1.p2.ecb"]
    cfpbfn & fdicfn & dldfn --> eng["de_core.pipeline.run_entity<br/>bronze (payload) → silver"]
    eng --> bg["de_core.pipeline.build_gold<br/>gold SQL files"]
    ecbfn --> fx["silver.fx_rate_daily"]
```

## The DAG factory

**What it is.** One DAG file, [`airflow/dags/factory.py`](../../../airflow/dags/factory.py),
loads every `*.yaml` in the DAG config folder and builds one DAG per file with
[`e1/orchestration/airflow_factory.py`](../../../e1/orchestration/airflow_factory.py). The
YAML model is [`e1/orchestration/dag_spec.py`](../../../e1/orchestration/dag_spec.py); it is
pure Python, so the main CI validates every file without Airflow. Adding a source means adding
a YAML file and a callable, not code in the factory.

**Config folder.** `E1_DAG_CONFIG_DIR` if set, else `airflow/config/dags` in the repo, else
`/opt/airflow/e1config/dags` (the compose mount).

**What a YAML file holds.** `dag_id` (must equal the file name), `description`, `schedule`
(5-field cron) or `schedule_assets` (never both), `timezone` (default `Asia/Dubai`),
`start_date`, `catchup` (default false), `max_active_runs`, `default_args`, `pool`,
`priority_weight`, `tags`, `tasks`, `publishes`, `on_failure` (default `[log, alert]`) and
`deadline`. Each task has `task_id`, `callable` (dotted path), `params`, `depends_on`,
`group`, `pool`, `priority_weight`, `execution_timeout`, `expand`,
`short_circuit_on_return_code`, `inlets` and `outlets`. Every key with its type and default
is in the [configuration reference](../configuration-reference.md).

**Task defaults** (`DefaultArgs`): owner `hifzan`, 3 retries, 2-minute retry delay doubling
each time (`retry_exponential_backoff: 2.0`) up to 30 minutes, 30-minute execution timeout.

**What the factory builds per task.**

| YAML | Airflow object |
| --- | --- |
| A task | `PythonOperator` running `e1.orchestration.registry.invoke(dotted, params)` |
| `expand: {param, values}` | Dynamic task mapping: one mapped instance per value, passed as `param` |
| `short_circuit_on_return_code: [3]` | A `ShortCircuitOperator` named `<task_id>_quality_gate` after the task; if any result is in the list, downstream tasks are skipped and a `quality_threshold` alert is sent |
| `group` | A `TaskGroup` |
| `publishes` | An `EmptyOperator` named `publish_assets` after the leaf tasks, with those `Asset` outlets |
| `schedule` | `CronDataIntervalTimetable` in the DAG's time zone, so backfills bind each run to its interval |
| `schedule_assets` | The DAG runs when all listed assets have been updated |
| `deadline` | A `DeadlineAlert` (Airflow 3.1+) calling `e1.orchestration.alerts.deadline_missed` |

**Return codes.** `registry.invoke` checks every callable returns an int from 0 to 4.
Code 4 raises, so Airflow retries the task. Codes 0 to 3 succeed as tasks; the quality gate
decides what happens next.

**Alerts** ([`e1/orchestration/alerts.py`](../../../e1/orchestration/alerts.py)). Every alert
is logged at ERROR. If `E1_ALERT_WEBHOOK` is set it is also posted there as JSON (a Slack or
Teams incoming webhook). `on_failure` hooks: `log`, `alert`, `ctl_run_failed`.

**Pools** ([`airflow/config/pools.json`](../../../airflow/config/pools.json)), imported by
`airflow-init`:

| Pool | Slots | Used by |
| --- | --- | --- |
| `cfpb_api` | 2 | `e1_cfpb_daily` |
| `fdic_api` | 2 | `e1_fdic_weekly` |
| `ecb_api` | 1 | `e1_ecb_rates` |
| `dubai_pulse_api` | 1 | `e1_dld_daily` |

Check the YAML files without Airflow (real output):

```console
$ python -c "from pathlib import Path; from e1.orchestration.dag_spec import load_dag_specs; [print(s.dag_id, s.schedule or s.schedule_assets, [t.task_id for t in s.tasks]) for s in load_dag_specs(Path('airflow/config/dags'))]"
e1_berka_daily 0 1 * * * ['replay_advance', 'p1_engine']
e1_cfpb_daily 0 6 * * * ['load', 'build_gold']
e1_dld_daily 0 7 * * * ['load', 'build_gold']
e1_ecb_rates 30 19 * * 1-5 ['load_rates']
e1_fdic_weekly 0 3 * * 1 ['refresh', 'load_financials', 'build_gold']
e1_gold_daily ['e1/silver/berka', 'e1/silver/fx_rate_daily'] ['build_dimensions', 'build_facts', 'reconcile']
```

## The DAGs

All times are Asia/Dubai. Every DAG is paused when it is created
(`AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION`).

| DAG | Schedule | Max active runs | Tasks (gate on code 3 marked ⛔) | Publishes |
| --- | --- | --- | --- | --- |
| `e1_berka_daily` | `0 1 * * *` | 1 | `replay_advance` → `p1_engine` ⛔ | `e1/silver/berka` |
| `e1_ecb_rates` | `30 19 * * 1-5` | 3 | `load_rates` ⛔ | `e1/silver/fx_rate_daily` |
| `e1_gold_daily` | assets `e1/silver/berka`, `e1/silver/fx_rate_daily` | 1 | group `gold`: `build_dimensions` → `build_facts` ⛔; then `reconcile` ⛔ | `e1/gold/daily` |
| `e1_cfpb_daily` | `0 6 * * *` | 3 | `load` (mode `api`) ⛔ → `build_gold` | `e1/silver/complaint` |
| `e1_fdic_weekly` | `0 3 * * 1` (Monday) | 1 | `refresh` (mapped: `institutions`, `history`) → `load_financials` ⛔ → `build_gold` | `e1/silver/bank` |
| `e1_dld_daily` | `0 7 * * *` | 1 | `load` (mapped: `transactions`, `projects`, `brokers`) ⛔ → `build_gold` | `e1/silver/property_transaction` |
| `e1_platform_smoke` | none (manual; a plain Python DAG file, not YAML) | | `touch` | Proves OpenLineage reaches Marquez: input `e1bank.src.replay_clock`, output `e1bank.ctl.run` |

The Berka and gold DAGs are described in the [P1 guide](p1-core-banking-batch.md#run-it-on-a-schedule).
Backfilling any of these DAGs follows the [backfill runbook](../../e1/runbooks/backfill.md)
(`engine backfill create|run|record|status|list|verify`, tracked in `ctl.backfill`).

## The generic API and file pipeline

CFPB, FDIC, DLD (and P5's GLEIF load) share one engine:
[`de_core/pipeline/api_pipeline.py`](../../../de_core/pipeline/api_pipeline.py). One call to
`run_entity` is one audited `ctl.run`:

1. **extract** (`ctl.step_log` step `extract`): build the source from config (`api` reads the
   `http` settings, `bulk` reads the `bulk` file), then land every record in bronze.
2. **silver** (step `silver`): project this run's bronze rows into typed columns, check them,
   quarantine failures, drop duplicate keys keeping the newest, MERGE into silver (newer
   change wins, unchanged rows skipped).

Gold is separate: `build_gold` refreshes every gold table that has a `build:` SQL file, from
silver rows whose `_run_id` is newer than the last successful gold run of the pipeline. Each
file gets `%(since_run_id)s` and `%(run_id)s`. One `ctl.step_log` row named `gold` per table.

| Element | What it is |
| --- | --- |
| Bronze (payload layout) | `bronze.<source>__<entity>`: the natural key columns as text, the whole record as `payload` (jsonb, so no field is lost), `_run_id`, `_ingested_at`, `_source_ref`, `_row_hash`, `_interval_start`, `_interval_end` |
| Silver | Typed columns from the entity's `columns:` plus `_run_id`, `_ingested_at`, `_source_ref`, `_row_hash`, `_src_updated_at`, `is_deleted` |
| Quarantine | `quarantine.<silver table name>`, for example `quarantine.property_transaction` |
| `ctl.api_extract` | One row per HTTP call: `endpoint`, `params_hash`, `page`, `http_status`, `rows_returned`, `source_reported_total`, `retry_count`, `duration_ms` |
| `ctl.schema_snapshot` | Every JSON path seen per source and entity, with its type and whether it is expected, new or missing (drift) |
| HTTP behaviour | Pagination (offset, page number or cursor), date slicing with overlap, token-bucket rate limit, retries on 429 and 5xx honouring `Retry-After`, other 4xx fail at once ([`de_core/extract/http_json.py`](../../../de_core/extract/http_json.py)) |
| Bulk files | CSV, optionally inside a ZIP, streamed to a temp file and read row by row ([`de_core/extract/file_zip.py`](../../../de_core/extract/file_zip.py)). The URL must be `http://` or `https://` |

Return codes: 0 success, 1 success with quarantined rows, 2 no new data, 3 quarantine share
above the entity's threshold (silver still loaded; callers skip gold), 4 failure (raised).

The CLI around it:

```bash
engine config apply specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml --create-tables
engine tables ensure specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml
engine pipeline entity specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml complaint --mode api \
    --start 2026-11-01T00:00:00+00:00 --end 2026-12-01T00:00:00+00:00
engine pipeline gold specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml
```

`engine pipeline entity` exits with the run's return code. `--mode bulk` reads the `bulk`
file; it refuses a non-empty silver table unless `--allow-bulk-reload` is passed.

## CFPB consumer complaints

**What it is.** Complaints sent to US financial companies, from the Consumer Financial
Protection Bureau. The first load reads the full CSV extract; the daily DAG re-pulls the last
30 days from the search API, because company responses fill in after publication. MERGE on
`complaint_id`.

**Source.**

| Mode | Where | Settings |
| --- | --- | --- |
| `bulk` | `https://files.consumerfinance.gov/ccdb/complaints.csv.zip`, member `complaints.csv` | CSV headers, snake-cased, are the canonical names |
| `api` | `https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/` | Offset paging (`frm`/`size`, 1,000 per page), `date_received_min`/`max` slices of 7 days with 1 day of overlap, rolling 30 days, 2 requests a second |

**Tables.**

| Layer | Table | Key | Notes |
| --- | --- | --- | --- |
| Bronze | `bronze.cfpb__complaint` | `complaint_id` | Payload layout |
| Silver | `silver.complaint` | `complaint_id` | Columns below |
| Gold | `gold.fact_complaint` | `complaint_id` | `date_received_sk`, `date_sent_sk`, `days_to_send`, product, issue, `company_name`, `counterparty_sk` (`-1` until P5 links it), `state`, `submitted_via`, `company_response`, `timely_response`, `consumer_disputed`, `has_narrative`, `_source_run_id`, `_run_id`, `_updated_at` |
| Gold | `gold.agg_complaint_month` | `counterparty_sk`, `product`, `month_start` | `complaint_count`, `timely_pct`, `disputed_count`, `with_narrative_count` |

`silver.complaint` columns: `complaint_id`, `date_received`, `date_sent_to_company`,
`product`, `sub_product`, `issue`, `sub_issue`, `narrative` (PII), `has_narrative`,
`company_public_response`, `company_name`, `state`, `zip_code`, `tags` (text array),
`consent_provided`, `submitted_via`, `company_response`, `timely_response`,
`consumer_disputed`. The API uses different names for three fields; `field_map` maps them
(`complaint_what_happened`, `company_response`, `timely`).

**Checks.** C01: one row per `complaint_id`, newest wins (`dedup_order`). C02:
`date_received <= interval_end`. Quarantine threshold 1%.

**Run it.**

```bash
# first load, once (full CSV, about a gigabyte zipped)
engine pipeline entity specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml complaint --mode bulk
# what the DAG runs daily
python -c "from e1.p2.cfpb import load_complaints, build_gold; print(load_complaints(mode='api', interval_end='2026-12-14T00:00:00+00:00')); print(build_gold())"
```

Not run here: both modes need the network. The offline tests
(`tests/e1/p2/test_cfpb_callable.py`, `tests/de_core/pipeline/test_cfpb_db.py`) replay
recorded API pages from `tests/de_core/extract/fixtures/cfpb_page_*.json`.

## FDIC BankFind

**What it is.** US bank institutions, their quarterly financials and their structure history
(mergers, name and charter changes) from `https://api.fdic.gov/banks` (no key needed).
Money fields arrive in thousands of US dollars; silver multiplies them by 1,000.

**Callables** ([`e1/p2/fdic.py`](../../../e1/p2/fdic.py)):

| Callable | Does | Codes |
| --- | --- | --- |
| `refresh(endpoint="institutions")` | Full refresh of every institution | the run's code |
| `refresh(endpoint="history")` | Events processed since the newest one loaded, minus a 7-day overlap, filtered `PROCDATE:[<since> TO *]` | the run's code |
| `load_financials(quarter=None, catch_up=True, max_quarters=24)` | The next quarter after the newest in silver (`filters=REPDTE:<YYYYMMDD>`), one `ctl.run` per quarter, until FDIC has no newer quarter | 2 when nothing newer |
| `build_gold()` | Refresh `gold.bank_quarter` | 0, or 2 when silver has not changed |

**Tables.**

| Layer | Table | Key | Columns |
| --- | --- | --- | --- |
| Silver | `silver.bank_institution` | `cert` | `name`, `address`, `city`, `state_code`, `zip`, `is_active`, `established_date`, `charter_class`, `office_count`, `website`, `fdic_updated_date` |
| Silver | `silver.bank_financials` | `cert`, `quarter_end` | `asset_usd`, `deposits_usd`, `net_income_usd` |
| Silver | `silver.bank_history` | `event_id` (SHA-256 of cert, change code, effective and processed dates) | `cert`, `institution_name`, `change_code`, `change_description`, `effective_date`, `processed_date`, `acquirer_cert`, `outgoing_cert`, `surviving_cert`, `is_merger` |
| Gold | `gold.bank_quarter` | `cert`, `quarter_end_date_sk` | `quarter` (YYYYQn), `counterparty_sk` (`-1` until P5), `bank_name`, assets, deposits and net income in USD and AED (USD x 3.6725), `deposits_to_assets`, `assets_qoq_change_pct` |

Bronze: `bronze.fdic__institution`, `bronze.fdic__financials`, `bronze.fdic__history`.

**Checks.** F01: `quarter_end` is a quarter-end date. F02: `asset_usd` is not negative.

**Run it offline.** [`e1/p2/fdic_replay.py`](../../../e1/p2/fdic_replay.py) serves recorded
responses shaped like the real API (the inspector demo uses it too). This was run here:

```console
$ python - <<'EOF'
from pathlib import Path
from e1.p2 import fdic
from e1.p2.fdic_replay import FdicReplay
t = lambda: FdicReplay(fixtures_dir=Path("tests/e1/p2/fixtures")).transport
print("institutions", fdic.refresh("institutions", transport=t()))
print("history", fdic.refresh("history", transport=t()))
print("financials", fdic.load_financials(quarter="2024-03-31", transport=t(), today="2024-08-01"))
print("gold", fdic.build_gold())
EOF
institutions 0
history 0
financials 0
gold 0
```

```text
 cert | quarter |      bank_name       | assets_usd | assets_aed | deposits_to_assets
 1001 | 2024Q1  | Gulf Trust Bank      |  500000000 | 1836250000 |             0.8200
 1002 | 2024Q1  | Desert Savings Bank  |   80000000 |  293800000 |             0.8750
 1003 | 2024Q1  | Harbor National Bank |          0 |          0 |
```

Bank 1003 has zero assets, so `deposits_to_assets` is null rather than a division by zero.

## Dubai Land Department (DLD)

**What it is.** Dubai property transactions, projects and brokers. Files are dropped as CSV
into a landing folder; each new file is one audited run, remembered by checksum and archived
after it loads. A Dubai Pulse API path exists but is off by default.

**Landing folder** ([`e1/p2/dld_landing.py`](../../../e1/p2/dld_landing.py)):

| Element | What it is |
| --- | --- |
| Root | `root` argument, else `$E1_DLD_LANDING`, else `<repo>/data/landing/dld` |
| Datasets | `<root>/transactions/`, `<root>/projects/`, `<root>/brokers/` |
| Archive | `<root>/_archive/<dataset>/<yyyymmdd>__<sha12>__<name>` (atomic rename); a file whose checksum was loaded before goes to `_archive/<dataset>/duplicates/` |
| `ctl.landing_file` | One row per file checksum: `file_sha256`, `source`, `dataset`, `file_name`, `size_bytes`, `status` (`loaded` or `failed`), `run_id`, `return_code`, `rows_landed`, `archived_path`, `error`, `first_seen_at`, `updated_at` |
| Record step | Only *adds* fields before bronze: `dld_key` / `dld_key_is_hash` (natural key, or `h:` + SHA-256 over declared columns when blank), `<field>_iso` dates (DLD `DD-MM-YYYY` to ISO), `is_off_plan` from `reg_type_en`. Maps DLD open-data portal headers onto Dubai Pulse names |

**Tables.**

| Layer | Table | Key | Notes |
| --- | --- | --- | --- |
| Bronze | `bronze.dld__transaction`, `bronze.dld__project`, `bronze.dld__broker` | | Payload layout |
| Silver | `silver.property_transaction` | `transaction_id` | `is_hash_key`, `instance_date`, `procedure_id`, `procedure_name`, `transaction_group`, `property_type`, `property_sub_type`, `property_usage`, `registration_type`, `is_off_plan`, `area_id`, `area_name`, `area_name_ar`, `building_name`, `project_number`, `project_name`, `master_project`, `rooms`, `has_parking`, `size_sqm`, `amount_aed`, `aed_per_sqm`, `party_count_role_1..3` |
| Silver | `silver.dld_project` | `project_number` | Developer, dates, type, status, `project_value_aed`, `escrow_account_number` (PII), `completed_pct`, `description` |
| Silver | `silver.dld_broker` | `broker_key` | `broker_number`, names, `office_name`, licence dates, `phone` and `email` (PII) |
| Silver (built by gold run) | `silver.dld_developer` | `developer_number` | Latest `developer_name`, `project_count`, `first_project_date` |
| Gold | `gold.fact_property_transaction` | `transaction_id` | `instance_date_sk`, group, property fields, `developer_number`, `developer_sk` (`-1` until P5), `size_sqm`, `amount_aed`, `amount_usd` (AED / 3.6725), recomputed `aed_per_sqm` |
| Gold | `gold.agg_dubai_mortgage_month` | `area_name`, `month_start` | `mortgage_count`, `mortgage_value_aed`, `avg_mortgage_value_aed`, `sales_count`, `mortgage_to_sales_ratio` (null when no sales) |

**Checks.** L01: amount and size above zero (quarantine). L02: one row per transaction,
newest wins. L03: `meter_sale_price` within 1% of amount over size (warn). L04: group is
Sales, Mortgages or Gifts (warn). L05: completed percentage 0 to 100 (quarantine). L06:
licence end not before start (warn).

**Callables:** `sense_landing()` returns 0 when any dataset has a new file, else 2.
`load_dataset(dataset, mode="files")` loads every new file of one dataset, in name order.
`build_gold()` refreshes the two gold tables and `silver.dld_developer`.

**Run it locally.** This was run here with the fixture files:

```console
$ mkdir -p /tmp/dldland/{transactions,projects,brokers}
$ cp tests/e1/p2/fixtures/dld/transactions_2024_01.csv /tmp/dldland/transactions/
$ cp tests/e1/p2/fixtures/dld/projects.csv /tmp/dldland/projects/
$ cp tests/e1/p2/fixtures/dld/brokers.csv /tmp/dldland/brokers/
$ export E1_DLD_LANDING=/tmp/dldland
$ python -c "
from e1.p2 import dld
print('sense', dld.sense_landing())
for d in ['projects', 'transactions', 'brokers']:
    print(d, dld.load_dataset(d))
print('gold', dld.build_gold())
print('sense again', dld.sense_landing())"
sense 0
projects 0
transactions 0
brokers 0
gold 0
sense again 2
$ find /tmp/dldland -type f
/tmp/dldland/_archive/projects/20261214__3a30d01a8882__projects.csv
/tmp/dldland/_archive/brokers/20261214__34b2e2293608__brokers.csv
/tmp/dldland/_archive/transactions/20261214__7ce5fce2ac13__transactions_2024_01.csv
```

```text
   dataset    |        file_name         | status | run_id | rows_landed      (ctl.landing_file)
 projects     | projects.csv             | loaded |      7 |           3
 transactions | transactions_2024_01.csv | loaded |      8 |           6
 brokers      | brokers.csv              | loaded |      9 |           2

  area_name   | month_start | mortgage_count | mortgage_value_aed | sales_count | mortgage_to_sales_ratio
 Marsa Dubai  | 2024-01-01  |              0 |               0.00 |           1 |                  0.0000
 Business Bay | 2024-01-01  |              2 |         2000000.00 |           1 |                  2.0000
 Marsa Dubai  | 2024-02-01  |              1 |         1500000.00 |           0 |
```

`build_gold` takes `developer_number` for each transaction from `silver.dld_project`, so
load projects before building gold. With `mode="api"` the load reads Dubai Pulse instead
(`DUBAI_PULSE_CLIENT_ID`, `DUBAI_PULSE_CLIENT_SECRET`, optional `DUBAI_PULSE_BASE_URL` and
`DUBAI_PULSE_TOKEN_URL`); not run here (no credentials).

## ECB reference rates

**What it is.** The `e1_ecb_rates` DAG keeps `silver.fx_rate_daily` (owned by P1) current.
`e1.p2.ecb.load_rates` reuses the P1 FX code: one ECB request for USD and CZK per data
interval with retries on 429 and 5xx, AED derived through the 3.6725 peg, and every calendar
day filled, carrying the last rate over weekends and ECB holidays. Each load is an audited
`ctl.run` of `e1_p1_core_banking`. Table details are in the
[P1 guide](p1-core-banking-batch.md#fx-rates-silverfx_rate_daily).

| Rule | Check | Code |
| --- | --- | --- |
| X01 | A rate of zero or below | 3, no retry, gate closes |
| X02 | After the load, every Dubai calendar day of the interval has a USD, CZK and AED row | 3 on a gap |

Other codes: 0 rows added or changed, 2 nothing changed (a rerun), 4 permanent source error
(which `registry.invoke` raises, so the task retries). The interval is turned into Dubai
calendar days: a Friday-to-Monday interval covers the weekend.

```bash
python -c "from e1.p2.ecb import load_rates; print(load_rates(interval_start='2026-12-10T15:30:00+00:00', interval_end='2026-12-11T15:30:00+00:00'))"
# offline: add csv_path='tests/e1/p1/fixtures/ecb_exr_2026q4.csv'
```

The offline form was exercised by `tests/e1/p2/test_ecb_callable.py`; the live form needs the
network and was not run here.

## Running the Airflow platform

The stack is described in [`airflow/README.md`](../../../airflow/README.md) and
[`docker-compose.airflow.yml`](../../../docker-compose.airflow.yml): Airflow 3 with the
LocalExecutor, OpenLineage events to Marquez.

```bash
cp .env.example .env    # set AIRFLOW_JWT_SECRET, AIRFLOW_FERNET_KEY and the passwords
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

What the callables need inside the containers:

- **Code and files.** [`airflow/Dockerfile`](../../../airflow/Dockerfile) copies `de_core`,
  `e1`, `specs/`, `sql/`, `migrations/` and `alembic.ini` to `/opt/repo` and installs the repo
  in editable mode, so the paths the code resolves next to the package
  (`Path(__file__).parents[2]`, `find_repo_root`) land on `/opt/repo/specs` and `/opt/repo/sql`.
  Rebuild the image (`docker compose ... build`) after changing a spec or SQL file.
- **Database.** The compose file sets `E1BANK_DSN` for every Airflow service to the base file's
  `postgres` service (`postgresql://${E1BANK_USER}:${E1BANK_PASSWORD}@postgres:5432/${E1BANK_DB}`);
  this wins over the `localhost` value from `.env`. Set `AIRFLOW_E1BANK_DSN` to use another
  database. Start both compose files together.
- **DLD landing folder.** `./data/landing/dld` is mounted read-write at
  `/opt/repo/data/landing/dld`, and `E1_DLD_LANDING` points there. On Linux set
  `AIRFLOW_UID=$(id -u)` in `.env` so the containers can archive the loaded files.
- **No Airflow connections.** The callables read `E1BANK_DSN` and the API URLs in their pipeline
  specs; `AIRFLOW_CONN_*` variables are not used.

| Service | URL |
| --- | --- |
| Airflow UI and REST API | http://localhost:8080 (local auth, every user is admin) |
| Marquez UI | http://localhost:3000 |
| Marquez API | http://localhost:5000 |

Not run here: the sandbox has no Docker daemon. The `airflow` workflow's `compose-and-image`
job builds the image, checks inside it that the callables find their specs, SQL and migrations,
and checks through compose that the containers get the `postgres` DSN and see the landing folder.

## Tests

| Test file | Covers | Ran here |
| --- | --- | --- |
| `tests/e1/orchestration/test_dag_spec.py` | Every committed DAG file is valid, pools exist, callables resolve, defaults, errors name the field, gate codes, cycles, the gold DAG's assets and deadline, `invoke` return codes | Yes |
| `tests/airflow/test_compose.py` | Compose file and pools; the image copies what the callables read; the containers' `E1BANK_DSN` and the DLD landing mount | Yes |
| `tests/airflow/test_dag_factory.py`, `test_dag_integrity.py` | DAGs build, import, no cycles, tags and owner set | No: skipped without Airflow (`airflow` workflow installs it) |
| `tests/e1/p2/test_berka_callable.py`, `test_cfpb_callable.py`, `test_dld_callable.py`, `test_ecb_callable.py`, `test_fdic_callable.py`, `test_gold_callable.py` | Every DAG callable with offline fixtures | Yes |
| `tests/e1/p2/test_dld_db.py`, `test_dld_landing.py`, `test_fdic_db.py` | Landing registry, archive, duplicates, FDIC quarters | Yes |
| `tests/de_core/extract/*`, `tests/de_core/pipeline/*` | HTTP source, paging, retries, bulk files, payload transforms, CFPB end to end | Yes |

```console
$ pytest tests/e1/p1 tests/e1/p2 tests/e1/orchestration tests/e1/replay
160 passed, 4 skipped in 215.88s (0:03:35)
$ pytest tests/airflow
SKIPPED [1] tests/airflow/test_dag_factory.py:11: could not import 'airflow.sdk': No module named 'airflow.sdk'
SKIPPED [1] tests/airflow/test_dag_integrity.py:14: could not import 'airflow.sdk': No module named 'airflow.sdk'
11 passed, 2 skipped in 0.42s
```

## What can go wrong

| Symptom | Cause | What to do |
| --- | --- | --- |
| Downstream tasks skipped, `ALERT {"kind": "quality_threshold", ...}` in the log | A task returned a code listed in `short_circuit_on_return_code` (3) | Look at the run in `ctl.run` / `ctl.step_log` and the quarantine table; fix and clear the task |
| Task fails with `returned code 4 (failure)` and retries | The callable returned 4 | Read the task log and `ctl.run`; permanent source errors (ECB 4xx) will not heal by retrying |
| `TypeError: ... must return a return code 0-4` | A callable returned something else | Fix the callable |
| `DagSpecError: ...: dag_id 'x' must match the file name` | YAML `dag_id` differs from the file stem | Rename one |
| Callables fail inside the Airflow container with file not found for `specs/...` or `sql/...` | The image is older than the spec or SQL change (they are copied at build time) | Rebuild the image |
| Callables in Airflow cannot reach the database | Airflow started without `docker-compose.yml` (no `postgres` service), or `AIRFLOW_E1BANK_DSN` names a host the containers can't reach | Start both compose files together, or fix `AIRFLOW_E1BANK_DSN` |
| `e1_dld_daily` can't archive files (`PermissionError`) | The containers' user (`AIRFLOW_UID`) can't write the mounted `data/landing/dld` | On Linux set `AIRFLOW_UID=$(id -u)` in `.env` |
| `engine pipeline entity ... --mode bulk` fails with `UnsupportedProtocol: Request URL is missing an 'http://'` | Bulk sources only download over HTTP(S); a local path is not accepted | Serve the file over HTTP, or use the Python source classes with a local file in tests |
| A bulk load refuses to run | Silver already has rows | Pass `--allow-bulk-reload` if a full reload is really meant |
| FDIC `load_financials` returns 2 | FDIC has no quarter newer than silver's newest | Expected; the weekly DAG catches up when FDIC publishes |

## Known limits

- The `ctl_run_failed` failure hook only logs (`ctl.run status 4 pending engine support`). Its
  docstring still says the engine does not own `ctl.run`, but it does now (`engine run`); the
  hook was never wired to it.
- `e1/orchestration/dag_spec.py` keeps its own copy of the return codes, with a note to switch
  to `de_core.errors.ReturnCode`.
- The Dubai Pulse API shape and several FDIC and DLD field names are marked "unverified:
  confirm on first pull" in the specs. The drift snapshot lists every field seen.
- The Dubai Pulse host is a placeholder until access is granted.
- `sense_landing` exists for a sensor-style DAG but no DAG uses it yet; `e1_dld_daily`
  returns 2 from each load when the folder is empty.
- `E1_DLD_LANDING`, `E1_ALERT_WEBHOOK` and the `DUBAI_PULSE_*` variables are listed in
  `.env.example` with the rest; `tests/test_env_example.py` keeps that list complete.
