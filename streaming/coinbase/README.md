# Coinbase market-trades producer (E1-PR-27)

Streams public trades from the Coinbase Advanced Trade websocket
(`wss://advanced-trade-ws.coinbase.com`, channels `market_trades` and `heartbeats`) into
`market.coinbase.trades`, one Avro record per trade, keyed by `product_id`.

```bash
pip install -e ".[stream,dev]"
docker compose -f docker-compose.yml -f docker-compose.stream.yml up -d --wait
python -m streaming.create_topics
python -m streaming.coinbase.producer            # Ctrl+C or SIGTERM stops it cleanly
```

| Behaviour | How |
| --- | --- |
| Subscribe | One `subscribe` frame per channel for the products in `config.yaml`; `heartbeats` keeps idle channels open |
| Records | `events[].trades[]` flattened to `streaming/schemas/coinbase_trade.avsc`; prices `decimal(18,8)`, sizes `decimal(28,10)`, times `timestamp-micros` UTC |
| Exactly-once on the producer side | `enable.idempotence=true`, `acks=all`; a full local queue waits for delivery reports instead of dropping |
| Bad data | Unparseable frames (K01) and trades with a missing field, bad side or a price or size not above zero (K04) go to `e1bank.dlq` as JSON with the raw payload in base64; the rest of the message still flows |
| Gaps | `sequence_num` must rise by one per message on a connection; a jump is logged as a `sequence gap` with expected, received and missing counts; repeats count as out of order |
| Reconnect | Any connection error, or no frame for `stale_after_seconds`, reconnects with exponential backoff and jitter (first wait about 0.5 s) under a new `connection_id`, then resubscribes |
| Shutdown | SIGTERM or SIGINT stops reading, closes the socket and flushes Kafka (`flush_timeout_seconds`) |
| Logs | One JSON object per line (`streaming/coinbase/logs.py`) |

Snapshots repeat recent trades after every (re)connect, so consumers dedup on
`product_id` + `trade_id` (PR-30).
