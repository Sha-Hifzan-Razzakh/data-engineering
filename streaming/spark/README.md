# cdc_to_silver

Spark Structured Streaming job that turns the Debezium change topics
(`e1bank.src.transaction`, `.account`, `.loan`) into Delta tables `silver_stream.*`.

```bash
pip install -e ".[stream,spark]"
docker compose -f docker-compose.yml -f docker-compose.stream.yml up -d
python -m streaming.spark.cdc_to_silver --available-now      # drain and stop
python -m streaming.spark.cdc_to_silver                      # run continuously (10 s trigger)
```

| Setting | Env var | Default |
| --- | --- | --- |
| Kafka bootstrap | `KAFKA_BOOTSTRAP` | `localhost:9092` |
| Schema registry | `SCHEMA_REGISTRY_URL` | `http://localhost:8081` |
| Checkpoint root | `E1_CHECKPOINT_ROOT` | `checkpoints` |
| Checkpoint version | `E1_CHECKPOINT_VERSION` | `v1` |
| Back-pressure | `E1_MAX_OFFSETS_PER_TRIGGER` | `20000` |
| Delta location root | `E1_SILVER_STREAM_ROOT` | unset (managed tables) |

## What each micro-batch does

1. Reads the schema ids in the batch and fetches those writer schemas once (Confluent wire
   format: magic byte, 4-byte schema id, Avro body; each message is decoded with its own
   writer schema, so new Debezium schema versions need no restart).
2. Undecodable bytes become **K01** dead letters; a missing key field, LSN or unsupported op
   becomes **K02**. Both go to `e1bank.dlq` with the original bytes and source
   topic/partition/offset, keyed by a stable `dlq_id`.
3. Keeps the newest event per key (highest LSN, then offset) and MERGEs it:
   `WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *` (**K03**). Replays never roll a row back.
4. `op = d` is a soft delete (`_is_deleted = true`, values from `before`); tombstones are ignored.

## Checkpoints and recovery

- Checkpoints live under `<root>/cdc_to_silver/<version>`. Restarting with the same version
  resumes exactly where the last committed batch ended.
- A lost or corrupt checkpoint: start with a new version (`E1_CHECKPOINT_VERSION=v2`). The
  job reads from `startingOffsets` (earliest) and the idempotent MERGE leaves existing rows
  unchanged, so no data is lost or duplicated.
- `failOnDataLoss=true`: if Kafka retention removed offsets the checkpoint still needs, the
  job stops instead of silently skipping. Recover by re-snapshotting the connector, then a
  new checkpoint version.

## Replaying dead letters

```bash
python -m streaming.spark.dlq_replay --rule K01 --source-topic e1bank.src.transaction   # dry run
python -m streaming.spark.dlq_replay --dlq-id <id> --execute
```

The replayed message carries headers `dlq_id` and `dlq_replayed_at`.

## Tests

- `tests/streaming/spark/`: decoding, validation, ordering, soft deletes, DLQ shape and the
  batch body on static DataFrames with a local Spark (no Kafka or Delta jars needed).
- `python -m streaming.spark.cdc_e2e` (stream workflow, `cdc-to-silver` job): full replay of the
  fixture through Debezium, counts and balances against `src`, an offset-reset replay that
  changes nothing, a soft delete and a malformed message landing in the DLQ.
