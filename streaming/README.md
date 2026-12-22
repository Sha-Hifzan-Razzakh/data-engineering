# Streaming platform (Epic 1, P4)

Kafka in KRaft mode (single broker, no ZooKeeper), Confluent Schema Registry, Kafka Connect
with the Debezium PostgreSQL connector, RabbitMQ and an optional Kafka UI. It runs next to the
base Postgres from `docker-compose.yml`.

## Start and stop

```bash
docker compose -f docker-compose.yml -f docker-compose.stream.yml up -d --build --wait
python -m streaming.create_topics     # topics from streaming/topics.yaml (idempotent)
python -m streaming.rabbit_setup      # alert exchange and queues (idempotent)
python -m streaming.smoke             # end-to-end check

# optional UI
docker compose -f docker-compose.yml -f docker-compose.stream.yml --profile ui up -d kafka-ui

docker compose -f docker-compose.yml -f docker-compose.stream.yml down      # keep data
docker compose -f docker-compose.yml -f docker-compose.stream.yml down -v   # wipe volumes
```

The Python helpers need the stream extra: `pip install -e ".[stream,dev]"`.

## Services and ports

| Service | Image | Host port | Use |
| --- | --- | --- | --- |
| `kafka` | `apache/kafka:4.1.0` | 9092 | Broker for host clients; containers use `kafka:29092` |
| `schema-registry` | `confluentinc/cp-schema-registry:8.0.0` | 8081 | Avro schemas, backward compatibility by default (ADR-024) |
| `connect` | built from `streaming/connect/Dockerfile` | 8083 | Kafka Connect REST; Debezium Postgres connector plus Avro converter |
| `rabbitmq` | `rabbitmq:4.1-management` | 5672, 15672 | AMQP and management UI (`http://localhost:15672`) |
| `kafka-ui` (profile `ui`) | `ghcr.io/kafbat/kafka-ui` | 8080 | Browse topics, schemas, connectors |
| `postgres` (base file) | `postgres:16` | 5432 | `wal_level=logical`, `max_slot_wal_keep_size=2GB` |

Default local credentials: RabbitMQ `e1bank`/`e1bank`, Postgres CDC role `debezium`/`debezium`
(override with `RABBITMQ_USER`, `RABBITMQ_PASSWORD`, `DEBEZIUM_PASSWORD` in `.env`).

## What is set up

- **Topics** (`topics.yaml`): `e1bank.src.transaction`, `e1bank.src.account`, `e1bank.src.loan`,
  `e1bank.events.account`, `market.coinbase.trades` keep 7 days; `e1bank.dlq` keeps 30.
  Automatic topic creation is off on the broker so every topic is declared. Re-running the script
  converges configs and grows partitions; it never shrinks them.
- **RabbitMQ** (`rabbitmq/definitions.json`): topic exchange `alerts` → quorum queue
  `alerts.notify` (routing key `alert.#`); after 3 deliveries a message goes to `alerts.dlx` →
  `alerts.dead` (ADR-029). The definitions carry no users, so applying them never touches
  credentials.
- **Postgres CDC** (`postgres/init_replication.sh`, first start of a fresh volume only): role
  `debezium` with `REPLICATION`, schema `src`, read grants including future tables, and
  publication `e1bank_pub FOR TABLES IN SCHEMA src`. Connectors are registered in PR-26.
- **Control tables** (`sql/ctl_stream.sql`): `ctl.replication_slot`, `ctl.consumer_lag`,
  `ctl.stream_reconciliation`, created idempotently by the jobs that write them.

## Replication slot guard

```bash
python -m streaming.slot_guard --warn-mb 512 --critical-mb 1536
```

Samples every logical slot, records it in `ctl.replication_slot` and exits 2 when a slot is
critical. An idle slot (no connected consumer) is a warning. `max_slot_wal_keep_size` on the
server is the hard backstop: Postgres invalidates a slot that passes it, which protects the disk
but forces a new Debezium snapshot, so the guard should fire first.

## CDC and the transactional outbox (E1-PR-26)

Two Debezium connectors read the replayed core-banking system through the `e1bank_pub`
publication, each with its own replication slot:

| Connector | Reads | Writes | Format |
| --- | --- | --- | --- |
| `e1bank-src-cdc` | `src.transaction`, `src.account`, `src.loan` | `e1bank.src.<table>` | Avro change events (envelope `before`/`after`/`source`/`op`), registry subjects per topic |
| `e1bank-outbox` | `src.outbox` | `e1bank.events.account` (event router, keyed by account id) | JSON payload, headers `id`, `eventType`, `eventVersion` |

The replay writes `src.outbox` rows (AccountOpened, TransactionPosted, LoanStatusChanged) in
the same transaction as the day's changes, so an event exists only if its change committed.
The router takes the message timestamp from the change's commit time: `src.outbox.created_at` is `timestamptz`, which Debezium emits as a string, while the router's timestamp field must be INT64. The captured tables use `REPLICA IDENTITY FULL`; both connectors send heartbeats through
`src.debezium_heartbeat` so their slots keep advancing.

**Event contracts.** The three event payloads are Avro schemas in `streaming/schemas/`,
registered with BACKWARD compatibility under topic-record-name subjects
(`e1bank.events.account-e1bank.events.<EventType>`). On the wire the router emits the
expanded JSON payload: Debezium infers a schema from each expanded payload, and three
different shapes on one Avro subject would fail compatibility, so the contracts are enforced
on both sides instead (the replay's payloads and every consumed event are validated against
the registered schema in tests and in the CDC smoke test).

```bash
engine db upgrade                                  # or: python -m de_core.state.cli upgrade
python -m streaming.register_schemas --verify-incompatible
python -m streaming.register_connectors           # idempotent; waits for RUNNING
engine replay init --data-dir data/berka && engine replay advance --days 1
engine replay prune-outbox --older-than-days 7           # nightly; the router ignores deletes
python -m streaming.cdc_smoke                     # end-to-end check used in CI
```
