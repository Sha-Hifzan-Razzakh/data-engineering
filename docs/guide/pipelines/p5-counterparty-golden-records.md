# P5: counterparty master data and golden records

P5 answers one question for the whole platform: "which real-world company is this?" The same
bank or developer shows up under different names in CFPB complaints, FDIC, GLEIF (the global
LEI register) and the DLD files. P5 loads the GLEIF records it needs, standardises every
name, finds candidate pairs, scores them, lets a reviewer decide the unclear ones, clusters
the matches under stable counterparty ids (`CP00000001`, ...), picks the best value per
attribute (survivorship) and keeps the result as SCD Type 2 dimensions in `gold`. This guide
describes the GLEIF load, the eight matching steps, every table, the reviewer commands, the
rules, how to run it and what can go wrong.

## Contents

- [At a glance](#at-a-glance)
- [Data flow](#data-flow)
- [GLEIF load](#gleif-load)
- [The matching config](#the-matching-config)
- [The matching run, step by step](#the-matching-run-step-by-step)
- [Reviewer workflow](#reviewer-workflow)
- [Golden records (SCD Type 2)](#golden-records-scd-type-2)
- [Tables](#tables)
- [Rules and return codes](#rules-and-return-codes)
- [Run it locally (worked example)](#run-it-locally-worked-example)
- [Tests](#tests)
- [What can go wrong](#what-can-go-wrong)
- [Known limits](#known-limits)

## At a glance

| Item | Value |
| --- | --- |
| Pipeline ids | `e1_p5_gleif` (GLEIF load), `e1_p5_counterparty_match` (matching) |
| Config | [`specs/E1-uae-bank/P5-counterparty-master/gleif/pipeline.yaml`](../../../specs/E1-uae-bank/P5-counterparty-master/gleif/pipeline.yaml), [`match/pipeline.yaml`](../../../specs/E1-uae-bank/P5-counterparty-master/match/pipeline.yaml) |
| Code | [`e1/p5/`](../../../e1/p5/): `gleif.py`, `standardise.py`, `blocking.py`, `scoring.py`, `review.py`, `cluster.py`, `survivorship.py`, `scd2.py`, `golden.py`, `metrics.py`, `match.py`, `cli.py` |
| SQL | [`sql/e1/p5/`](../../../sql/e1/p5/): `ddl/` (tables), `refresh/` (hierarchy, complaint link), `views/` (DLD parties) |
| Inputs | `silver.complaint` (CFPB), `silver.bank_institution` and `silver.bank_history` (FDIC), `silver.lei_entity` and `silver.lei_relationship` (GLEIF), `silver.v_p5_dld_developer`, `silver.v_p5_dld_broker` (DLD) |
| Outputs | `gold.dim_counterparty`, `gold.dim_developer`, `gold.dim_broker`, `gold.fact_complaint.counterparty_sk`, views `gold.v_counterparty_rollup`, `gold.v_complaint_counterparty` |
| Commands | `engine match run`, `engine match review list\|accept\|reject\|undo` |
| Runs locally here | Yes. The GLEIF fixtures, the FDIC and DLD fixture loads and `engine match run` were run against Postgres. |

*Blocking*, *Jaro-Winkler*, *survivorship* and *SCD Type 2* are in the
[glossary](../glossary.md).

## Data flow

```mermaid
flowchart LR
    gl["GLEIF golden copy<br/>lei2 + rr (CSV in ZIP)"] -->|"e1.p5.gleif<br/>US/AE filter, delta files"| lei["silver.lei_entity<br/>silver.lei_relationship"]
    lei --> hier["silver.lei_hierarchy"]
    cfpb["silver.complaint"] & fdic["silver.bank_institution"] & lei & dld["silver.v_p5_dld_developer<br/>silver.v_p5_dld_broker"] --> s1
    subgraph run["engine match run (one ctl.run)"]
        s1["1 standardise<br/>silver.match_name"] --> s2["2 block<br/>silver.match_candidate_pair"]
        s2 --> s3["3 score<br/>silver.match_score"]
        s3 --> s4["4 decide<br/>reviewer decisions"]
        s4 --> s5["5 cluster<br/>silver.match_cluster<br/>silver.counterparty_xref"]
        s5 --> s6["6 review queue<br/>ctl.match_review"]
        s6 --> s7["7 golden<br/>gold.dim_counterparty<br/>dim_developer, dim_broker"]
        s7 --> s8["8 metrics<br/>ctl.match_metrics"]
    end
    hier --> s7
    bh["silver.bank_history"] --> s7
    s7 --> fc["gold.fact_complaint.counterparty_sk"]
```

## GLEIF load

[`e1/p5/gleif.py`](../../../e1/p5/gleif.py) loads two golden copy files through the generic
file pipeline (bronze payload layout, then silver):

| Entity | File type | Bronze | Silver | Key |
| --- | --- | --- | --- | --- |
| `lei_entity` | `lei2` (Level 1 LEI records) | `bronze.gleif__lei_record` | `silver.lei_entity` | `lei` |
| `lei_relationship` | `rr` (Level 2 relationship records) | `bronze.gleif__relationship` | `silver.lei_relationship` | `child_lei`, `parent_lei`, `relationship_type` |

How a load works:

1. **Pick the file.** The full golden copy on the first load, else the smallest delta that
   covers the time since the last loaded publish: `IntraDay` (8 h), `LastDay` (24 h),
   `LastWeek` (7 days), `LastMonth` (31 days), else the full file again.
2. **Resolve** the Golden Copy Download API URL
   (`https://goldencopy.gleif.org/api/v2/golden-copies/publishes/{lei2|rr}/latest.csv`) to the
   published storage file without downloading it; the file name carries the publish id.
3. **Stream** the ZIP to a temporary file and read the CSV row by row.
4. **Filter while streaming.** Keep LEI records whose legal or headquarters address is in the
   US or the UAE and that changed since the last load (minus an overlap). Keep relationship
   records of a consolidation type (`direct_parent`, `ultimate_parent`) that touch a kept LEI.
5. **Land and MERGE** as one audited run; record the file in `ctl.gleif_load`
   (`file_type`, `publish_id`, `published_at`, `delta_type`, `source_url`, `run_id`,
   `rows_read`, `rows_kept`, `return_code`, `loaded_at`).

`silver.lei_entity` columns: `lei`, `legal_name`, `other_names`, legal address fields,
`legal_country`, `hq_city`, `hq_country`, registration authority ids, `legal_form_code`,
`entity_category`, `entity_status`, `entity_creation_date`, `successor_lei`,
`registration_status`, `last_update_ts`, `next_renewal_ts`, `managing_lou`, `lei_check_ok`.
MERGE uses `newer_wins_column: last_update_ts`, so an older golden copy never overwrites a
newer record.

`build_hierarchy` then walks the direct-parent chain per LEI into `silver.lei_hierarchy`
(`direct_parent_lei`, `ultimate_parent_lei`, `reported_ultimate_lei`, `depth`, `has_cycle`,
`hit_max_depth`, `chain`).

**GLEIF checks:** G01 the LEI is 20 characters with valid ISO 17442 check digits
(`lei_check_ok`); G02 entity status is `ACTIVE`, `INACTIVE` or null; G03 relationship type is a
consolidation parent; G04 an entity is not its own parent. (These ids are local to P5; P3 and
P6 reuse `G0x` ids for other checks.)

**Callables** for a scheduler: `e1.p5.gleif.load_lei_records`, `load_relationships`,
`refresh_hierarchy`. `ensure_objects` also creates the P5 views over P2's DLD tables
(`silver.v_p5_dld_developer`, `silver.v_p5_dld_broker`) once both DLD tables exist.

## The matching config

`specs/E1-uae-bank/P5-counterparty-master/match/pipeline.yaml`, validated by
[`e1/p5/match_config.py`](../../../e1/p5/match_config.py). As committed:

```yaml
sources:
  - {name: cfpb, table: silver.complaint, key: company_name, distinct: true}
  - {name: fdic, table: silver.bank_institution, key: cert}
  - {name: gleif, table: silver.lei_entity, key: lei, filter: "legal_country in ('US','AE')"}
  - {name: dld_developer, table: silver.v_p5_dld_developer, key: developer_id}
  - {name: dld_office, table: silver.v_p5_dld_broker, key: office_name, distinct: true}

blocking:
  rules: [first_token_country, shared_identifier, website_domain]
  pair_budget: 200000          # hard limit per run; over it the run stops with metrics
  split_block_over: 5000       # a first-token block with more pairs splits on the second token
  same_source_allowed: [dld_developer]

scoring:
  deterministic: [lei, fdic_cert, registry_id]
  weights: {name: 0.6, tokens: 0.3, location: 0.1}
  unknown_location: renormalise

thresholds: {auto_match: 0.92, review: 0.80}

clustering:
  max_cluster_size: 25
  review_stale_days: 14
```

`standardise` upper-cases, strips punctuation, replaces `&` with ` AND `, drops legal suffixes
from the end (`NA`, `NATIONAL ASSOCIATION`, `INC`, `LLC`, `CORP`, `COMPANY`, `LTD`, `PLC`,
`PJSC`, `PSC`, `FZE`, `FZCO`, `FZ LLC`, ...) and the stop words `THE`, `OF`. The `evaluation`
block is not in the file, so defaults apply: labelled pairs
`tests/e1/p5/fixtures/labelled_pairs.csv`, `min_precision` 0.95, `min_recall` 0.85,
`match_rate_drift` 0.10.

A source whose table does not exist yet is skipped with a warning.

## The matching run, step by step

`engine match run` takes the P5 run lock, records one `ctl.run` for
`e1_p5_counterparty_match` and one `ctl.step_log` row per step.

| Step | `ctl.step_log.step` | Does | Writes |
| --- | --- | --- | --- |
| 1 | `standardise` | One standardised name record per source name (variant 0 is the main name; GLEIF other names are variants 1+) | `silver.match_name` |
| 2 | `block` | Candidate pairs: same first token and country (split on the second token above `split_block_over` pairs), shared LEI/CERT/registry id, shared website domain. Pairs join two different sources (`dld_developer` may pair with itself). Over `pair_budget` the run stops | `silver.match_candidate_pair` |
| 3 | `score` | Deterministic match (shared identifier) scores 1.0. Otherwise `0.6 x Jaro-Winkler(name_std) + 0.3 x token_set_ratio + 0.1 x location` (location 1 same city, 0.5 same region, 0 otherwise; renormalised when unknown). Rounded to 4 decimals. Band: `auto_match` ≥ 0.92, `review` ≥ 0.80, else `no_match` | `silver.match_score` |
| 4 | `decide` | Reviewer decisions in force override the score (`forced_match`, `forced_no_match`) | `silver.match_score` |
| 5 | `cluster` | Connected components over matching pairs. Guard: a component over 25 records (M07) or with two different LEIs (M04) is not merged; its pairs go to review. Stable ids: each previous `counterparty_id` goes to the component holding most of its records; new components get a new id | `silver.match_cluster`, `silver.counterparty_xref`, `ctl.counterparty_event` |
| 6 | `review` | Queue band pairs and guard-refused pairs; expire reviews whose pair no longer qualifies; warn on reviews older than 14 days (M05) | `ctl.match_review` |
| 7 | `golden` | Survivorship and the three SCD Type 2 dimensions; successors; complaint links | `gold.dim_*`, `ctl.survivorship_audit`, `gold.fact_complaint.counterparty_sk` |
| 8 | `metrics` | Run metrics and the labelled-pair regression (M06) | `ctl.match_metrics` |

**Stable ids.** A component that receives one previous id keeps it. One that receives
several keeps the id of the larger previous cluster and retires the others (`merged`
events). Records that moved away are `split` (or `unmerged` when a reviewer's `no_match`
caused it). New ids come from `silver.counterparty_id_seq`.

## Reviewer workflow

```mermaid
stateDiagram-v2
    [*] --> open: pair scores 0.80-0.92<br/>or guard refuses a merge
    open --> decided: accept (match) / reject (no_match)
    open --> expired: pair leaves the band
    decided --> open: undo (decision closed)
    decided --> decided: new decision replaces the old one
```

| Command | Does |
| --- | --- |
| `engine match review list [--status open\|decided\|expired] [--limit 50]` | Reviews, highest score first |
| `engine match review accept <review_id> --reason TEXT [--by NAME]` | The two records are the same counterparty; forces `match` on every later run |
| `engine match review reject <review_id> --reason TEXT [--by NAME]` | Different counterparties; splits them on the next run |
| `engine match review undo <review_id> --reason TEXT [--by NAME]` | Withdraws the decision; the pair goes back to its score. Undoing an accepted match is the unmerge path |

`--reason` is required; `--by` defaults to the OS user. Decisions are stored in
`ctl.match_decision` (`valid_from` / `valid_to`, one current decision per pair) and take
effect on the next `engine match run`.

## Golden records (SCD Type 2)

**Survivorship** ([`e1/p5/survivorship.py`](../../../e1/p5/survivorship.py), ADR-035). For
each attribute the first source in a priority list that has a value wins; inside one source
the lowest `source_key` wins.

| Attribute | Priority |
| --- | --- |
| `legal_name`, `country` | GLEIF > FDIC > DLD developer > DLD office > CFPB |
| `region`, `city` | GLEIF > FDIC > DLD developer > DLD office |
| `entity_status` | FDIC (`is_active`) > GLEIF |
| `parent_lei` | GLEIF (`silver.lei_hierarchy`) |

A cosmetic change (same standardised name, same place ignoring case and spaces) is not a
change, so it never creates a version or an audit row. `ctl.survivorship_audit` records every
attribute the first time a counterparty is seen, then only changed ones.

**Versions** ([`e1/p5/scd2.py`](../../../e1/p5/scd2.py)). Tracked attributes (legal name,
address, status, parent, successor) close the current version and open the next one;
descriptive ones (aliases, sources, record count, `name_std`) update in place. Ranges are
half-open `[valid_from, valid_to)`, the current row has `valid_to = 9999-12-31`. A second
change on the same day as the current version's `valid_from` updates that version instead of
adding a zero-length one.

**Successors.** A counterparty retired by matching gets a closing `merged_into` version
pointing at the survivor. Otherwise an FDIC merger in `silver.bank_history` (cause
`fdic_merger`) or a GLEIF `successor_lei` (cause `gleif_successor`) sets
`successor_counterparty_id`, logged as a `successor_set` event. `gold.v_counterparty_rollup`
follows the successor chain (up to 10 hops); `gold.v_complaint_counterparty` rolls complaints
up along it.

**Complaint link.** [`sql/e1/p5/refresh/fact_complaint_counterparty.sql`](../../../sql/e1/p5/refresh/fact_complaint_counterparty.sql)
points `gold.fact_complaint.counterparty_sk` at the `dim_counterparty` version valid on the
complaint's received date (unknown member `-1` when unmatched). P2 owns the table; P5 owns
the column.

## Tables

| Table | Key | Main columns |
| --- | --- | --- |
| `silver.match_name` | `source`, `source_key`, `variant_no` | `name_raw`, `name_std`, `name_tokens`, `block_key`, `country`, `region`, `city`, `website_domain`, `lei`, `fdic_cert`, `registry_id` |
| `silver.match_candidate_pair` | `run_id`, `pair_id` (SHA-256 of both `source:source_key`, sorted) | `left_source`, `left_key`, `right_source`, `right_key`, `block_key`, `blocking_rule` |
| `silver.match_score` | `run_id`, `pair_id` | `deterministic_key`, `jaro_winkler_name`, `token_set_ratio`, `location_score`, `location_known`, `total_score`, `decision` (`auto_match`, `review`, `no_match`, `forced_match`, `forced_no_match`), `decision_source`, `review_id` |
| `silver.match_cluster` | `run_id`, `source`, `source_key` | `component_id`, `counterparty_id`, `id_assignment` (`carried`, `new`, `split_new`, `merge_survivor`, `merge_retired`), `cluster_size`, `guard_reason` |
| `silver.counterparty_xref` | `source`, `source_key` | `counterparty_id` (`CP` + 8 digits), `match_method` (`deterministic`, `fuzzy_auto`, `reviewer`, `singleton`), `score`, `first_matched_run_id`, `last_changed_run_id` |
| `ctl.match_review` | `review_id` | `pair_key`, `queue_reason` (`score_band`, `giant_cluster`, `multiple_lei`), both sides' source, key and name, `total_score`, `feature_scores`, `status`, `decision`, `decided_by`, `decided_at`, `reason` |
| `ctl.match_decision` | `pair_key`, `valid_from` | `decision`, `review_id`, `valid_to`, `closed_by`, `close_reason` |
| `ctl.counterparty_event` | `event_id` | `run_id`, `event_type` (`created`, `merged`, `split`, `unmerged`, `retired`, `successor_set`), `counterparty_id`, `related_counterparty_id`, `source_keys_moved`, `cause`, `review_id` |
| `ctl.survivorship_audit` | `run_id`, `counterparty_id`, `attribute` | `chosen_value`, `chosen_source`, `chosen_source_key`, `rule`, `candidates` |
| `ctl.match_metrics` | `run_id`, `metric` | `value`, `previous_value`, `breached` |
| `gold.dim_counterparty` | `counterparty_sk`; one current row per `counterparty_id` | `version`, `legal_name`, `name_std`, `aliases`, `country`, `region`, `city`, `lei`, `fdic_cert`, `is_bank`, `entity_status`, `parent_counterparty_id`, `ultimate_parent_counterparty_id`, `successor_counterparty_id`, `sources`, `source_record_count`, `valid_from`, `valid_to`, `is_current`, `change_reason` |
| `gold.dim_developer` | `developer_sk`; one current row per `developer_id` | `name_en`, `name_ar`, licence fields, `licence_status`, `counterparty_id`, `website_domain`, `phone`, SCD columns |
| `gold.dim_broker` | `broker_sk`; one current row per `broker_key` | `broker_id`, names, `office_id`, `office_name`, `office_counterparty_id`, licence dates and status, `phone`, `website`, SCD columns |

Each dimension has an unknown member with surrogate key `-1` (`CP00000000` for
counterparties).

**Metrics** in `ctl.match_metrics`: `candidate_pairs`, `match_rate:<source>` (band: drift
≤ 0.10), `auto_match_share`, `review_open`, `review_oldest_days` (≤ stale days),
`cluster_size_p50`, `cluster_size_max` (≤ guard size), `ids_changed`, `precision` (≥ 0.95),
`recall` (≥ 0.85). The labelled set is synthetic: a regression check of the scoring config,
not a measure of production precision.

## Rules and return codes

| Rule | Check | Effect |
| --- | --- | --- |
| M01 | Every source record of this run maps to exactly one `counterparty_id` | Run fails (`MappingRuleError`) |
| M02 | One current version per key, and it is the latest | Step 7 rolled back, code 4 |
| M03 | Versions do not overlap, leave gaps or skip a number | Step 7 rolled back, code 4 |
| M04 | A cluster never holds two different LEIs | Not merged; pairs go to review |
| M05 | Open reviews older than `review_stale_days` | Warning |
| M06 | Precision on the labelled pairs ≥ `min_precision` | Code 3 |
| M07 | A cluster has at most `max_cluster_size` records | Not merged; pairs go to review |

| Code | When |
| --- | --- |
| 0 | Run finished |
| 2 | Another run holds the lock, or every source was skipped |
| 3 | M06 precision below its band |
| 4 | Pair budget exceeded (nothing past the names written), M02/M03 failure, any error |

## Run it locally (worked example)

Run here against a scratch Postgres that already had the DLD fixture files loaded
([P2 guide](p2-orchestration-and-api-sources.md#dubai-land-department-dld)). The GLEIF
fixture CSVs were wrapped in ZIPs named like a published golden copy (as the tests do) and
loaded without the network:

```python
from datetime import datetime, UTC
from pathlib import Path
from de_core.db import connect
from e1.p5 import gleif
from e1.p5.common import load_pipeline
from tests.e1.p5.gleif_fixtures import golden_zip

loaded = load_pipeline("gleif")
published = datetime(2025, 11, 3, 8, 0, tzinfo=UTC)
with connect(DSN, autocommit=True) as conn:
    gleif.ensure_objects(conn, loaded)
    for entity, csv in [("lei_entity", "lei_records.csv"), ("lei_relationship", "rr_records.csv")]:
        z = golden_zip(Path("/tmp/gleif"), csv, f"20251103-0800-{csv}.zip")
        pub = gleif.Publish(gleif.FILE_TYPES[entity], str(z), "20251103-0800", published, None)
        gleif.load_entity(conn, loaded, entity, publish=pub, now=published)
    gleif.build_hierarchy(conn, run_id=0)
```

`ctl.gleif_load` after the LEI load: `lei2 | 20251103-0800 | rows_read 8 | rows_kept 6 |
return_code 0`; the relationship load read 8, landed 6, merged 6; the hierarchy wrote 6 rows.
With FDIC loaded from its recorded responses too, the matching run:

```console
$ engine match run
match source cfpb skipped: silver.complaint does not exist
run 20: return code 0
$ engine match review list
no open reviews
```

```text
 step_no |    step     |  status   | rc | rows | message (abridged)
       1 | standardise | succeeded |  0 |   14 | {'cfpb': -1, 'fdic': 3, 'gleif': 7, 'dld_developer': 2, 'dld_office': 2}
       2 | block       | succeeded |  0 |    3 | {'entities': 12, 'blocks': 4, ...}
       3 | score       | succeeded |  0 |    3 | {'no_match': 3}
       4 | decide      | succeeded |  0 |    0 |
       5 | cluster     | succeeded |  0 |   12 | {"components": 12, "records": 12, "new_ids": 3, ...}
       6 | review      | succeeded |  0 |    0 | {"queued": 0, "refreshed": 0, "expired": 0, "open_total": 0, "stale": 0}
       7 | golden      | succeeded |  0 |   12 | {"golden": 12, "audited": 18, "successors": {"fdic_merger": 1, ...}}
       8 | metrics     | succeeded |  0 |   13 | {"metrics": {"auto_match_share": 0.0, "candidate_pairs": 3.0, ...}}
```

`-1` in step 1 means the source was skipped. The fixture names of the three registries are
different institutions, so every record is a singleton; FDIC's history fixture holds one
merger, which shows up as a successor:

```text
  event_type   | counterparty_id | related_counterparty_id |    cause
 created       | CP00000001      |                         | new_record
 ...
 successor_set | CP00000011      | CP00000010              | fdic_merger

 counterparty_id |   attribute   |  chosen_value   | chosen_source | rule
 CP00000010      | legal_name    | Gulf Trust Bank | fdic          | priority:gleif>fdic>dld_developer>dld_office>cfpb
 CP00000010      | entity_status | active          | fdic          | priority:fdic>gleif
```

Metrics include `precision 0.9515` and `recall 0.9703` on the labelled pairs (both inside
their bands). A match run should follow the daily gold build, so complaints and FDIC banks are
current; the spec says `schedule: after e1/gold/daily`.

## Tests

| Test file | Covers | DB |
| --- | --- | --- |
| `tests/e1/p5/test_gleif_helpers.py`, `test_gleif_stream.py`, `test_gleif_db.py` | Delta choice, publish parsing, LEI check digits, filters, streaming, loads, hierarchy | partly |
| `tests/e1/p5/test_match_standardise.py`, `test_match_blocking.py`, `test_match_scoring.py`, `test_match_metrics.py` | Name rules, blocks and budget, scores and bands, metrics | no |
| `tests/e1/p5/test_match_db.py` | Names, pairs, scores, identical reruns, budget breach | yes |
| `tests/e1/p5/test_cluster_logic.py`, `test_cluster_db.py` | Components, guard, stable ids, review queue, decisions, undo, expiry, stale warning, lock | partly |
| `tests/e1/p5/test_golden_logic.py`, `test_golden_db.py` | Survivorship, versions, renames, FDIC merger successor, match merges, M02/M03, DLD dimensions, M06 | partly |

```console
$ pytest tests/e1/p5
110 passed in 7.59s
```

`tests/e1/p5/fixtures/build_labelled_pairs.py` rebuilds `labelled_pairs.csv` from the
fixture names.

## What can go wrong

| Symptom | Cause | What to do |
| --- | --- | --- |
| `match source <name> skipped: <table> does not exist` | That source's silver table (or the DLD view) is not there yet | Load the source; the DLD views appear after a GLEIF `ensure_objects` once both DLD tables exist |
| `run N: return code 4` with `PairBudgetExceeded` | Blocking produced more than `pair_budget` pairs | Tighten blocking (`split_block_over`) or raise the budget deliberately; nothing past the names was written |
| Code 3 | M06: precision on the labelled pairs fell below 0.95 after a config change | Revert or retune `weights` / `thresholds` |
| Code 4 with `GoldenRuleError` | M02 or M03 broken history in a dimension | Step 7 was rolled back; inspect versions of the named keys |
| A cluster you expected did not merge | M04 (two LEIs) or M07 (over 25 records) guard | Look in `ctl.match_review` with `queue_reason` `multiple_lei` or `giant_cluster` |
| A reviewer decision seems ignored | Decisions take effect on the next run | Run `engine match run` |
| `engine match review accept` refuses | Missing `--reason`, unknown review id | Give both |

## Known limits

- No Airflow DAG schedules the GLEIF load or the matching run yet. `e1.p5.gleif.load_lei_records`,
  `load_relationships`, `refresh_hierarchy` and `e1.p5.match.match_counterparties` are ready
  as DAG callables, but there is no YAML in `airflow/config/dags/` for them.
- P5 fills `gold.fact_complaint.counterparty_sk` only. `gold.bank_quarter.counterparty_sk`
  and `gold.fact_property_transaction.developer_sk` stay `-1`, although their DDL comments say
  "until P5 matches".
- Several GLEIF CSV header spellings are marked "to confirm on the first pull".
- `e1/p5/lock.py` is a local advisory lock "until E1-PR-11 lands the engine-wide run lock";
  the engine lock (`de_core.engine.lock`) exists now.
- The match spec header says survivorship and SCD Type 2 "come in E1-PR-34"; they are built.
- The `standardise` step message in `ctl.step_log` is a Python dict repr (single quotes),
  not JSON like the other steps.
