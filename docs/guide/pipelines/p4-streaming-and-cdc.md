# P4: streaming and change data capture

P4 is the real-time line. Debezium reads the replayed core-banking database (`src`, the same
one P1 reads in batch) through Postgres logical replication and publishes every change and
every business event to Kafka. Three Spark Structured Streaming jobs consume them: one keeps
`silver_stream` Delta tables in step with `src`, one keeps live balances and raises alerts
(published to RabbitMQ), and one builds 1-minute price bars from a Coinbase trade feed. A set
of operations tools guard the replication slots and measure lag, latency and reconciliation.
This guide describes every service, topic, connector, job, table and tool, how to run them,
and what can go wrong.

## Contents

- [At a glance](#at-a-glance)
- [Data flow](#data-flow)
- [The platform](#the-platform)
- [Topics](#topics)
- [Change data capture and the outbox](#change-data-capture-and-the-outbox)
- [Event contracts (Avro)](#event-contracts-avro)
- [Coinbase producer](#coinbase-producer)
- [Job: `cdc_to_silver`](#job-cdc_to_silver)
- [Job: `balance_and_alerts`](#job-balance_and_alerts)
- [Job: `price_minute`](#job-price_minute)
- [Operations tools](#operations-tools)
- [Tables](#tables)
- [Rules](#rules)
- [Run it](#run-it)
- [Tests](#tests)
- [What can go wrong](#what-can-go-wrong)
- [Known limits](#known-limits)

## At a glance

| Item | Value |
| --- | --- |
| Code | [`streaming/`](../../../streaming/) (see also [`streaming/README.md`](../../../streaming/README.md), [`streaming/spark/README.md`](../../../streaming/spark/README.md), [`streaming/coinbase/README.md`](../../../streaming/coinbase/README.md)) |
| Platform | [`docker-compose.stream.yml`](../../../docker-compose.stream.yml) on top of [`docker-compose.yml`](../../../docker-compose.yml) |
| Sources | `src.transaction`, `src.account`, `src.loan`, `src.outbox` (Postgres, via Debezium); Coinbase Advanced Trade websocket |
| Sinks | Delta tables `silver_stream.transaction`, `.account`, `.loan`; Postgres `gold.*` stream tables; RabbitMQ `alerts` exchange |
| Control | Postgres `ctl.replication_slot`, `ctl.consumer_lag`, `ctl.stream_reconciliation`, `ctl.stream_watermark`, `ctl.coinbase_sequence_gap`, `ctl.stream_latency_check` |
| Install | `pip install -e ".[stream,spark,dev]"` |
| Runs locally here | Partly. The outbox (written by the replay), the slot guard and the latency and reconcile checks ran against Postgres. Kafka, Connect, RabbitMQ and the Spark jobs need Docker and Maven and were not run here. |

*CDC*, *outbox*, *LSN*, *watermark*, *dead letter*, *checkpoint* and *exactly-once effect*
are in the [glossary](../glossary.md).

## Data flow

```mermaid
flowchart LR
    subgraph pg["Postgres (base compose)"]
        src["src.transaction / account / loan"]
        ob["src.outbox"]
    end
    src -->|"e1bank-src-cdc<br/>slot e1bank_slot"| t1["e1bank.src.transaction<br/>e1bank.src.account<br/>e1bank.src.loan<br/>(Avro)"]
    ob -->|"e1bank-outbox<br/>event router, slot e1bank_outbox_slot"| t2["e1bank.events.account<br/>(JSON, key account_id)"]
    cb["Coinbase websocket<br/>market_trades + heartbeats"] -->|streaming.coinbase.producer| t3["market.coinbase.trades<br/>(Avro, key product_id)"]
    t1 -->|cdc_to_silver| s1["Delta silver_stream.*"]
    t2 -->|balance_and_alerts| g1["gold.account_ref<br/>gold.account_balance_live<br/>gold.alert ..."]
    g1 -->|publisher confirms| rmq["RabbitMQ exchange alerts<br/>→ alerts.notify → alerts.dead"]
    t3 -->|price_minute| g2["gold.price_minute_live<br/>gold.late_price_event"]
    t1 & t2 & t3 -.->|"K01/K02/K04"| dlq["e1bank.dlq"]
```

## The platform

| Service | Image | Host port | Use |
| --- | --- | --- | --- |
| `postgres` (base file) | `postgres:16` | 5432 | `wal_level=logical`, `max_slot_wal_keep_size=2GB` |
| `kafka` | `apache/kafka:4.1.0` | 9092 | Single KRaft broker; containers use `kafka:29092`; automatic topic creation is off |
| `schema-registry` | `confluentinc/cp-schema-registry:8.0.0` | 8081 | Avro schemas, BACKWARD compatibility by default |
| `connect` | built from [`streaming/connect/Dockerfile`](../../../streaming/connect/Dockerfile) | 8083 | Kafka Connect with the Debezium Postgres connector and Avro converter |
| `rabbitmq` | `rabbitmq:4.1-management` | 5672, 15672 | AMQP and the management UI |
| `kafka-ui` (profile `ui`) | `ghcr.io/kafbat/kafka-ui` | 8080 | Browse topics, schemas, connectors |

Default local credentials: RabbitMQ `e1bank`/`e1bank`, Postgres CDC role `debezium`/`debezium`
(override with `RABBITMQ_USER`, `RABBITMQ_PASSWORD`, `DEBEZIUM_PASSWORD` in `.env`).
[`streaming/postgres/init_replication.sh`](../../../streaming/postgres/init_replication.sh)
creates the `debezium` role, read grants on `src` and the publication `e1bank_pub FOR TABLES
IN SCHEMA src`, on the first start of a fresh volume only.

## Topics

Declared in [`streaming/topics.yaml`](../../../streaming/topics.yaml) and applied by
`python -m streaming.create_topics` (idempotent: creates missing topics, converges configs,
only ever grows partitions).

| Topic | Partitions | Retention | Carries | Key |
| --- | --- | --- | --- | --- |
| `e1bank.src.transaction` | 3 | 7 days | Debezium change events for `src.transaction` | `trans_id` |
| `e1bank.src.account` | 3 | 7 days | Change events for `src.account` | `account_id` |
| `e1bank.src.loan` | 1 | 7 days | Change events for `src.loan` | `loan_id` |
| `e1bank.events.account` | 3 | 7 days | Outbox business events | `account_id` |
| `market.coinbase.trades` | 3 | 7 days | One Avro record per Coinbase trade | `product_id` |
| `e1bank.dlq` | 1 | 30 days | Poison messages with the error and original topic, partition and offset | `dlq_id` |

Replication factor 1 everywhere (single broker, ADR-025).

## Change data capture and the outbox

Two connectors, each with its own replication slot, both reading publication `e1bank_pub`
([`streaming/connectors/`](../../../streaming/connectors/)):

| Connector | Reads | Writes | Slot | Snapshot | Format |
| --- | --- | --- | --- | --- | --- |
| `e1bank-src-cdc` | `src.transaction`, `src.account`, `src.loan` | `e1bank.src.<table>` | `e1bank_slot` | `initial` | Avro change events (`before`, `after`, `source`, `op`) |
| `e1bank-outbox` | `src.outbox` | `e1bank.events.account` (event router, route by `aggregate_type`, keyed by account id) | `e1bank_outbox_slot` | `no_data` | JSON payload; headers `id`, `eventType`, `eventVersion` |

Both send a heartbeat every 10 seconds by writing `src.debezium_heartbeat`, so their slots
keep advancing on quiet days. The captured tables use `REPLICA IDENTITY FULL`, so change
events carry the whole `before` row. Connector files hold `${NAME}` placeholders (for
passwords) filled from the environment by `python -m streaming.register_connectors`
(`--connect-url`, `--only`, `--wait-timeout`), which waits until each connector is RUNNING.

**`src.outbox`** (migration `0004_outbox`): `event_id` (uuid), `aggregate_type`,
`aggregate_id`, `event_type` (`AccountOpened`, `TransactionPosted`, `LoanStatusChanged`),
`event_version`, `payload` (jsonb), `created_at`. The replay writes these rows in the same
transaction as the change, so an event exists only if its change committed. After replaying
the fixture bank in this sandbox:

```text
    event_type     | count
 AccountOpened     |     3
 TransactionPosted |    11

{"type": "PRIJEM", "amount": "1000.00", "k_symbol": "", "trans_id": 100, "account_id": 1,
 "trans_date": "2021-01-01", "replay_date": "2021-01-01", "balance_after": "1000.00"}
```

Debezium has published an event once it is committed, so old rows can go:

```console
$ engine replay prune-outbox --older-than-days 7
pruned 13 outbox row(s)
```

## Event contracts (Avro)

[`streaming/schemas/`](../../../streaming/schemas/) holds `AccountOpened.avsc`,
`TransactionPosted.avsc`, `LoanStatusChanged.avsc` (namespace `e1bank.events`) and
`coinbase_trade.avsc`. `python -m streaming.register_schemas` registers the three event
schemas with BACKWARD compatibility under topic-record-name subjects
(`e1bank.events.account-e1bank.events.<EventType>`); `--verify-incompatible` proves the
registry refuses a breaking change. On the wire the outbox router emits the expanded JSON
payload, so the contracts are enforced on both sides instead: the replay's payloads and
every consumed event are validated against the registered schema in tests, in the CDC smoke
test and in `balance_and_alerts` (rule K02 reads required fields from the `.avsc` files).

## Coinbase producer

`python -m streaming.coinbase.producer [--config streaming/coinbase/config.yaml]` streams
public trades from `wss://advanced-trade-ws.coinbase.com` (channels `market_trades` and
`heartbeats`, products `BTC-USD`, `ETH-USD`, `SOL-USD`) into `market.coinbase.trades`.

| Behaviour | How |
| --- | --- |
| Records | `events[].trades[]` flattened to `coinbase_trade.avsc`; prices `decimal(18,8)`, sizes `decimal(28,10)`, times `timestamp-micros` UTC |
| Producer | `enable.idempotence=true`, `acks=all`, `linger.ms=20`, `compression.type=zstd` |
| Bad data | Unparseable frames (K01) and trades with a missing field, bad side or non-positive price or size (K04) go to `e1bank.dlq` as JSON with the raw payload in base64 |
| Gaps | `sequence_num` must rise by one per message on a connection; a jump is logged as a `sequence gap` |
| Reconnect | Any error, or no frame for `stale_after_seconds` (15), reconnects with exponential backoff and jitter (0.5 s first, max 30 s) under a new `connection_id` |
| Shutdown | SIGTERM or SIGINT closes the socket and flushes Kafka (`flush_timeout_seconds`: 10) |

`python -m streaming.ops.gaps` runs the same producer and also writes every gap to
`ctl.coinbase_sequence_gap`. Snapshots repeat recent trades after every reconnect, so
consumers dedup on `product_id` + `trade_id`.

## Job: `cdc_to_silver`

[`streaming/spark/cdc_to_silver.py`](../../../streaming/spark/cdc_to_silver.py). Reads the three
`e1bank.src.*` topics and keeps Delta tables `silver_stream.transaction`, `.account` and
`.loan`.

```bash
python -m streaming.spark.cdc_to_silver --available-now        # drain and stop
python -m streaming.spark.cdc_to_silver                        # continuous, --processing-time "10 seconds"
```

Each micro-batch (`foreachBatch`):

1. Reads the schema ids in the batch and fetches those writer schemas once (Confluent wire
   format: magic byte, 4-byte schema id, Avro body). Each message is decoded with its own
   writer schema, so new Debezium schema versions need no restart.
2. Undecodable bytes become K01 dead letters; a missing key field, LSN or unsupported op
   becomes K02. Both go to `e1bank.dlq` with the original bytes and source
   topic/partition/offset, keyed by a stable `dlq_id`.
3. Keeps the newest event per key (highest LSN, then offset) and MERGEs it:
   `WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *` (K03). Replays never roll a row back.
4. `op = d` is a soft delete (`_is_deleted = true`, values from `before`); tombstones are
   ignored.

Columns ([`streaming/spark/config.py`](../../../streaming/spark/config.py)):

| Table | Columns |
| --- | --- |
| `silver_stream.transaction` | `trans_id`, `account_id`, `trans_date`, `type_code`, `operation_code`, `k_symbol_code`, `amount_czk`, `balance_czk`, `counterparty_bank`, `counterparty_account` |
| `silver_stream.account` | `account_id`, `district_id`, `frequency_code`, `opened_date`, `current_balance_czk` |
| `silver_stream.loan` | `loan_id`, `account_id`, `granted_date`, `amount_czk`, `duration_months`, `payment_czk`, `status_code` |
| Every table | `_op`, `_lsn`, `_commit_ts`, `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_is_deleted`, `_ingested_at` |

Unlike P1 silver, codes stay Czech (`type_code`, not `direction`): this is the raw stream
copy, kept in step with `src`.

Settings (environment): `KAFKA_BOOTSTRAP` (`localhost:9092`), `SCHEMA_REGISTRY_URL`
(`http://localhost:8081`), `E1_CHECKPOINT_ROOT` (`checkpoints`), `E1_CHECKPOINT_VERSION`
(`v1`), `E1_MAX_OFFSETS_PER_TRIGGER` (20000), `E1_SILVER_STREAM_ROOT` (unset: managed
tables), `E1_SILVER_STREAM_SCHEMA` (`silver_stream`). Checkpoints live under
`<root>/cdc_to_silver/<version>`; `failOnDataLoss` is on.

## Job: `balance_and_alerts`

[`streaming/spark/balance_and_alerts.py`](../../../streaming/spark/balance_and_alerts.py). Reads
`e1bank.events.account` and writes Postgres.

```bash
python -m streaming.spark.balance_and_alerts --available-now
python -m streaming.spark.balance_and_alerts --processing-time "5 seconds" --alerts-config streaming/alerts.yaml
```

Each micro-batch:

1. Parses the JSON events by their `eventType` header; bad messages (K01, K02) go to
   `e1bank.dlq`.
2. In ONE Postgres transaction ([`streaming/spark/pg_sink.py`](../../../streaming/spark/pg_sink.py)):
   - `AccountOpened` upserts `gold.account_ref`; an event for an unknown account creates an
     *inferred* row, which the `AccountOpened` later completes in place (warning after 24 h);
   - the newest `TransactionPosted` per account upserts `gold.account_balance_live` (an older
     event never overwrites a newer one);
   - rules from `streaming/alerts.yaml` fire. Each hit lands in `gold.alert` keyed by SHA-256
     of rule, account and window start; each event counts once (`gold.alert_event`), so
     repeats raise `occurrences` instead of making new alerts;
   - commit-to-sink latency goes to `gold.stream_latency` (kept 7 days).
3. After the commit every `pending` alert is published to the `alerts` exchange with
   publisher confirms; confirmed alerts become `sent`. Set `E1_ALERTS_PUBLISH=0` to keep
   them pending (no RabbitMQ).

Amounts are converted from CZK to AED with the latest CZK rate in `silver.fx_rate_daily`
(from P1), or `fx.czk_to_aed_fallback` when the table has no rate.

**Alert rules** ([`streaming/alerts.yaml`](../../../streaming/alerts.yaml); thresholds are
config, not code; one alert per rule, account and 60-minute window):

| Rule | Severity | Event | Fires when |
| --- | --- | --- | --- |
| `LARGE_DEBIT` | high | TransactionPosted | One debit (VYDAJ or VYBER) of at least 5,000 AED |
| `LOW_BALANCE` | medium | TransactionPosted | Balance after the transaction between 0 and 500 AED |
| `NEGATIVE_BALANCE` | high | TransactionPosted | Balance below 0 |
| `LOAN_IN_DEBT` | high | LoanStatusChanged | A loan moved to status D |
| `DEBIT_BURST` | medium | TransactionPosted | At least 6 debits on one transaction date (counted across batches in `gold.account_debit_event`) |

Routing key: `alert.{rule}.{severity}`, bound to the quorum queue `alerts.notify` by
`alert.#`. After 3 deliveries a message dead-letters through `alerts.dlx` to `alerts.dead`
([`streaming/rabbitmq/definitions.json`](../../../streaming/rabbitmq/definitions.json), applied
by `python -m streaming.rabbit_setup`).

Settings: `KAFKA_BOOTSTRAP`, `E1BANK_DSN`, `RABBITMQ_AMQP_URL`, `E1_CHECKPOINT_ROOT`,
`E1_ALERTS_CHECKPOINT_VERSION`, `E1_MAX_OFFSETS_PER_TRIGGER`, `E1_ALERTS_PUBLISH`,
`E1_ALERTS_CONFIG`.

**Reference consumer.** `python -m streaming.alerts_consumer [--url] [--dsn] [--dead]
[--max-messages N] [--idle-timeout] [--fail-alert ID]` handles each `alert_id` once, retries a
failing handler up to 3 times, then rejects it to `alerts.dead`. With a DSN it stamps
`gold.alert.delivered_at`; `--dead` drains `alerts.dead` and marks those alerts
`dead_lettered`.

## Job: `price_minute`

[`streaming/spark/price_minute.py`](../../../streaming/spark/price_minute.py). Reads
`market.coinbase.trades`, builds tumbling 1-minute bars with a 2-minute watermark.

```bash
python -m streaming.spark.price_minute --available-now
python -m streaming.spark.price_minute --processing-time "2 seconds" --timeout-s 120
```

The watermark (max event time seen minus 2 minutes) is kept in Postgres
(`ctl.stream_watermark`), not with Spark's `withWatermark`, because Spark would silently drop
late rows and this job must capture them. Each micro-batch decodes the Avro records (K01, K02,
K04 to `e1bank.dlq`), splits trades against the watermark at batch start, and in one
Postgres transaction:

- new on-time trades land in `gold.price_trade_seen` (dedup on `product_id` + `trade_id`);
- every minute those trades touch is rebuilt from `price_trade_seen`: open and close by
  `trade_ts` then `trade_id`, high, low, volume, VWAP, trade count, close in AED at the 3.6725
  peg;
- late trades land in `gold.late_price_event` and are never counted;
- the watermark advances; bars whose window ended before it become `is_final`;
- latency (producer receive time to sink) goes to `gold.stream_latency`;
- one `ctl.stream_reconciliation` row per topic partition: messages in = applied + late +
  duplicate + dead letters, else `balanced` is false.

Settings: `KAFKA_BOOTSTRAP`, `SCHEMA_REGISTRY_URL`, `E1BANK_DSN`, `E1_CHECKPOINT_ROOT`,
`E1_PRICE_CHECKPOINT_VERSION`, `E1_MAX_OFFSETS_PER_TRIGGER`.

## Operations tools

| Command | Does | Exit code |
| --- | --- | --- |
| `python -m streaming.slot_guard [--dsn] [--warn-mb 512] [--critical-mb 1536] [--no-record]` | Samples every logical slot into `ctl.replication_slot`; a slot with no consumer is a warning | 2 when any slot is critical |
| `python -m streaming.ops.consumer_lag --job price_minute\|balance_and_alerts [--checkpoint] [--dsn] [--bootstrap]` | Lag from the job's checkpoint (`offsets/`, `commits/`) against Kafka end offsets → `ctl.consumer_lag` | |
| `python -m streaming.ops.latency --stream <name> [--window-minutes 5] [--target-ms] [--dsn]` | p50 and p95 from `gold.stream_latency`; rule L01 → `ctl.stream_latency_check`. Creates the stream tables if missing | always 0 (L01 is a warning) |
| `python -m streaming.ops.reconcile --job price_minute [--checkpoint] [--dsn]` | Reads `ctl.stream_reconciliation` back: unbalanced batches, offset gaps, overlaps, ledger behind the checkpoint, sink counts. Creates the stream tables if missing | 1 when anything but overlaps is found; 2 when the job has no batches yet ("run the stream jobs first") |
| `python -m streaming.ops.scheduler [--once] [--tick-s] [--dsn] [--bootstrap] [--job ...]` | Runs all four checks on their own intervals: slot guard 60 s, consumer lag 30 s, latency 60 s, reconciliation 300 s | |
| `python -m streaming.spark.dlq_replay [--dlq-id] [--rule] [--source-topic] [--job-name] [--min-offset] [--max-offset] [--target-topic] [--execute]` | Re-publishes dead letters to their source topic after a fix; dry run unless `--execute`; adds headers `dlq_id`, `dlq_replayed_at` | |

Real output from this sandbox, with one demo logical slot and no consumer:

```console
$ python -m streaming.slot_guard --dsn "$E1BANK_DSN"
WARNING slot doc_demo_slot warn: no connected consumer
$ echo $?
0
$ psql "$E1BANK_DSN" -c "select slot_name, active, retained_wal_bytes, level from ctl.replication_slot"
   slot_name   | active | retained_wal_bytes | level
 doc_demo_slot | f      |                 56 | warn
```

And the latency check on a database where no stream job has run yet (it creates the stream
tables, reports no events and says so):

```console
$ python -m streaming.ops.latency --stream price_minute --dsn "$E1BANK_DSN"
{"check": "latency", "rule": "L01", "stream": "price_minute", "events": 0, "p50_ms": null, "p95_ms": null, "target_ms": 10000, "breached": false, "sustained": false}
no latency events for price_minute in the last 5 minutes; if the stream has never run, run the stream jobs first
$ python -m streaming.ops.reconcile --job price_minute --dsn "$E1BANK_DSN"
no batches in ctl.stream_reconciliation for job price_minute: run the stream jobs first
$ echo $?
2
```

## Tables

The Postgres stream tables are created by the jobs themselves (idempotent DDL, not Alembic):
[`streaming/sql/ctl_stream.sql`](../../../streaming/sql/ctl_stream.sql),
[`gold_stream.sql`](../../../streaming/sql/gold_stream.sql) and
[`price_stream.sql`](../../../streaming/sql/price_stream.sql), through
`streaming.ops.ddl.ensure_tables` and `streaming.spark.pg_sink.ensure_tables`.

| Table | Grain / key | Written by | Main columns |
| --- | --- | --- | --- |
| `gold.account_ref` | `account_id` | balance_and_alerts | `district_id`, `owner_client_id`, `opened_date`, `is_inferred`, `inferred_at` |
| `gold.account_balance_live` | `account_id` | balance_and_alerts | `balance_czk`, `balance_aed`, `last_trans_id`, `last_trans_date`, `last_event_id`, `last_event_ts` |
| `gold.alert` | `alert_id` (SHA-256 of rule, account, window) | balance_and_alerts | `rule`, `severity`, `account_id`, `window_start`, `first_trans_id`, `amount_aed`, `balance_aed`, `threshold_aed`, `first_event_ts`, `last_event_ts`, `occurrences`, `detected_ts`, `delivery_status` (`pending`, `sent`, `dead_lettered`), `delivered_at` |
| `gold.alert_event` | `alert_id`, `event_id` | balance_and_alerts | `event_ts`, `trans_id`, `amount_aed`, `balance_aed` |
| `gold.account_debit_event` | `trans_id` | balance_and_alerts | `account_id`, `trans_date`, `event_id`, `event_ts`, `amount_aed` |
| `gold.stream_latency` | `stream`, `event_ref` | both Postgres jobs | `commit_ts`, `kafka_ts`, `sink_ts`, `latency_ms` (kept 7 days) |
| `gold.price_minute_live` | `product_id`, `minute_ts` | price_minute | `open`, `high`, `low`, `close`, `volume`, `vwap`, `trade_count`, `close_aed`, `first_trade_ts`, `last_trade_ts`, `is_final` |
| `gold.late_price_event` | `product_id`, `trade_id` | price_minute | `trade_ts`, `arrived_ts`, `lateness_s`, `price`, `size`, `watermark_ts`, `kafka_partition`, `kafka_offset` |
| `gold.price_trade_seen` | `product_id`, `trade_id` | price_minute | `trade_ts`, `price`, `size`, offsets; pruned 24 h past the watermark |
| `ctl.stream_watermark` | `job_name` | price_minute | `max_event_ts`, `watermark_ts`, `delay_s` |
| `ctl.stream_reconciliation` | `job_name`, `batch_id`, `topic`, `partition` | price_minute | offsets, `messages_in`, `rows_applied`, `rows_skipped_older`, `rows_duplicate`, `rows_dlq`, `balanced` |
| `ctl.replication_slot` | `sampled_at`, `slot_name` | slot_guard | `active`, `retained_wal_bytes`, `confirmed_flush_lsn`, `level` (`ok`, `warn`, `critical`) |
| `ctl.consumer_lag` | `sampled_at`, `job_name`, `topic`, `partition` | consumer_lag | `processed_offset`, `end_offset`, `lag` |
| `ctl.coinbase_sequence_gap` | `connection_id`, `expected` | ops.gaps | `received`, `missing`, `detected_at` |
| `ctl.stream_latency_check` | `checked_at`, `stream` | ops.latency | `window_minutes`, `events`, `p50_ms`, `p95_ms`, `target_ms`, `breached`, `sustained` |

## Rules

| Rule | Where | Check | Action |
| --- | --- | --- | --- |
| K01 | all consumers, producer | Message cannot be decoded or parsed (or unknown `eventType`) | Dead letter |
| K02 | all consumers | Required field, LSN or op missing or malformed | Dead letter |
| K03 | cdc_to_silver | Newest LSN wins; an older event never overwrites a newer row | MERGE condition |
| K04 | producer, price_minute | Price or size not above zero, bad side, missing field | Dead letter |
| A01 | balance_and_alerts | Alert delivery: at-least-once with `alert_id` as message id, 3 attempts then `alerts.dead` | RabbitMQ |
| L01 | ops.latency | Commit-to-sink p95 under 10 s; warn when over in each of the last 5 one-minute buckets | Warning |

## Run it

Needs Docker. Not run here (no Docker daemon, and the Spark jobs need Maven for their
packages). The order the `stream` GitHub workflow uses:

```bash
pip install -e ".[stream,spark,dev]"
docker compose -f docker-compose.yml -f docker-compose.stream.yml up -d --build --wait
python -m streaming.create_topics                    # topics from topics.yaml
python -m streaming.rabbit_setup                     # alerts exchange and queues
python -m streaming.smoke                            # topics, Avro round trip, Connect plugin, RabbitMQ, CDC role
engine db upgrade
python -m streaming.register_schemas --verify-incompatible
python -m streaming.register_connectors              # waits for RUNNING
engine replay init --data-dir data/berka && engine replay advance --days 1
python -m streaming.cdc_smoke                        # replay → Debezium → Kafka check
python -m streaming.spark.cdc_to_silver --available-now
python -m streaming.spark.balance_and_alerts --available-now
python -m streaming.coinbase.producer &              # live feed
python -m streaming.spark.price_minute --processing-time "2 seconds"
python -m streaming.ops.scheduler                    # guards and checks, forever
```

Optional UI: `docker compose -f docker-compose.yml -f docker-compose.stream.yml --profile ui up -d kafka-ui`.
Stop with `down` (keep data) or `down -v` (wipe volumes).

End-to-end checks, each run in CI after `cdc_smoke`: `python -m streaming.spark.cdc_e2e`,
`python -m streaming.spark.balance_e2e`, `python -m streaming.ops.balance_drill [--prepare]`
(kill -9 mid-stream, then no missing or duplicate alert) and `python -m streaming.ops.price_e2e`
(bars against a reference, late data, latency, crash drill, reconciliation).

## Tests

| Tests | Covers | Needs | Ran here |
| --- | --- | --- | --- |
| `tests/streaming/test_topics.py`, `test_connectors.py`, `test_schemas.py`, `test_platform_files.py` | Topic plan, connector files and placeholders, schema compatibility, compose and definitions | nothing | Yes |
| `tests/streaming/test_slot_guard.py`, `test_pg_sink.py`, `test_stream_ops.py`, `test_alert_config.py`, `test_alerts_consumer.py`, `test_rabbit_publish.py` | Slot classification, idempotent sink writes, lag, latency, reconciliation, alert rules, consumer retries | Postgres for some | Yes |
| `tests/streaming/coinbase/*` | Message parsing, K01/K04, producer loop, sequence gaps, backoff, config | nothing | Yes |
| `tests/streaming/spark/*` | Decoding, validation, ordering, soft deletes, DLQ shape, balance rules, price bars, late split | local Spark | No (Spark could not start: Maven blocked) |

```console
$ pytest tests/streaming --ignore=tests/streaming/spark
127 passed in 2.44s
```

## What can go wrong

| Symptom | Cause | What to do |
| --- | --- | --- |
| Postgres disk fills, `slot_guard` exits 2 | A connector stopped, its slot pins WAL | Restart the connector. Past `max_slot_wal_keep_size` (2 GB) Postgres invalidates the slot and Debezium must re-snapshot |
| `slot_guard` warns `no connected consumer` | The slot exists but nothing reads it | Check the connector status at `http://localhost:8083/connectors/<name>/status` |
| `cdc_to_silver` stops on data loss | Kafka retention removed offsets the checkpoint still needs (`failOnDataLoss`) | Re-snapshot the connector, then start with a new `E1_CHECKPOINT_VERSION` |
| Lost or corrupt checkpoint | | Start with a new checkpoint version; the idempotent MERGE leaves existing rows unchanged |
| Messages in `e1bank.dlq` | K01, K02 or K04 | Fix the cause (register the schema, fix the job), then `python -m streaming.spark.dlq_replay --rule K01 ...` (dry run), then `--execute` |
| Alerts stay `pending` | RabbitMQ down, or `E1_ALERTS_PUBLISH=0` | The next batch re-sends pending alerts; consumers dedup on `alert_id` |
| Alerts land in `alerts.dead` | The consumer handler failed 3 times | Fix it, drain with `python -m streaming.alerts_consumer --dead` |
| `ops.reconcile` exits 2 with `no batches in ctl.stream_reconciliation for job ...: run the stream jobs first` | The job has not written a micro-batch yet (fresh database, or the wrong `--job`) | Start the stream job; the tools create the tables they read |
| A trade is in `gold.late_price_event`, not in a bar | It arrived more than 2 minutes behind the newest event time | By design |

## Known limits

- The outbox router emits JSON, not Avro; contracts are enforced by validation instead of by
  the registry on the wire.
- `cdc_to_silver` is not in `streaming.ops.consumer_lag.JOBS` (only `price_minute` and
  `balance_and_alerts`), so the scheduler does not sample its lag.
- `price_minute` converts to AED at the 3.6725 peg only (USD products).
- `streaming/coinbase/logs.py` says it will switch to `de_core.observe` once E1-PR-02 lands; it
  has not been switched.
- The CDC block in [`streaming/README.md`](../../../streaming/README.md) writes
  `replay init --data-dir data/berka && replay advance --days 1` and
  `replay prune-outbox --older-than-days 7`. There is no `replay` command on the path; use
  `engine replay init|advance|prune-outbox`.
