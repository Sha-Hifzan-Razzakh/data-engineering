"""Coinbase Advanced Trade market-trades producer (Epic 1, P4, E1-PR-27).

Parsing, sequence tracking and backoff are pure Python; websockets and confluent-kafka are
imported lazily so the logic is testable without them.

    python -m streaming.coinbase.producer [--config streaming/coinbase/config.yaml]
"""
