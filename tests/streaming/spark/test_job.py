"""cdc_to_silver job wiring: settings, MERGE text, foreachBatch body with fakes."""

from __future__ import annotations

from typing import Any

import pytest

from tests.streaming.spark.conftest import SCHEMAS, row

pytest.importorskip("pyspark")
pytest.importorskip("fastavro")

from streaming.spark import cdc_to_silver
from streaming.spark.config import TRANSACTION, JobSettings


def test_merge_sql_only_applies_newer_lsn() -> None:
    sql = cdc_to_silver.merge_sql(TRANSACTION, "silver_stream.transaction", "v")
    assert "ON t.`trans_id` = s.`trans_id`" in sql
    assert "WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql
    assert "DELETE" not in sql  # deletes are soft (ADR-031)


def test_settings_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("E1_CHECKPOINT_ROOT", "/ck")
    monkeypatch.setenv("E1_CHECKPOINT_VERSION", "v2")
    monkeypatch.setenv("E1_MAX_OFFSETS_PER_TRIGGER", "500")
    monkeypatch.setenv("E1_SILVER_STREAM_ROOT", "/lake")
    s = JobSettings.from_env()
    assert s.checkpoint_dir == "/ck/cdc_to_silver/v2"
    assert s.max_offsets_per_trigger == 500
    assert s.table_location(TRANSACTION) == "/lake/silver_stream/transaction"
    assert JobSettings().table_location(TRANSACTION) is None
    assert JobSettings().checkpoint_dir == "checkpoints/cdc_to_silver/v1"


@pytest.mark.spark
def test_process_batch_routes_and_merges(raw_batch: Any, encode: Any) -> None:
    k1, v1 = encode(1, "c", 10, after=row(1))
    k1b, v1b = encode(1, "u", 20, after=row(1, balance="2.00"))
    _, tomb = encode(1, None, None)
    raw = raw_batch(
        [
            (TRANSACTION.topic, 0, 0, k1, v1),
            (TRANSACTION.topic, 0, 1, k1b, v1b),
            (TRANSACTION.topic, 0, 2, k1, tomb),
            (TRANSACTION.topic, 0, 3, b"x", b"garbage"),
        ]
    )
    dead: list[int] = []
    merged: dict[str, list[Any]] = {}

    def fake_dlq(letters: Any, settings: JobSettings) -> int:
        n = int(letters.count())
        dead.append(n)
        return n

    def fake_merge(latest: Any, spec: Any, settings: JobSettings, batch_id: int) -> None:
        merged[spec.table] = latest.collect()

    result = cdc_to_silver.process_batch(
        raw, 7, JobSettings(), SCHEMAS.get, dlq_writer=fake_dlq, merger=fake_merge
    )
    assert (result.read, result.dead_letters, result.tombstones) == (4, 1, 1)
    assert result.merged == {"transaction": 1, "account": 0, "loan": 0}
    assert dead == [1]
    (r,) = merged["transaction"]
    assert r["_lsn"] == 20
    assert '"batch_id": 7' in result.as_json()


@pytest.mark.spark
def test_process_batch_empty(raw_batch: Any) -> None:
    result = cdc_to_silver.process_batch(raw_batch([]), 0, JobSettings(), SCHEMAS.get)
    assert result.read == 0 and result.merged == {}
