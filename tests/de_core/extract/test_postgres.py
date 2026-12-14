"""Postgres source: query shape, watermark windows, snapshot consistency under concurrent writes."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest

from de_core.config import load_config
from de_core.config.models import Extraction
from de_core.errors import ConfigError, SchemaDriftError
from de_core.extract import (
    PostgresSource,
    SourceSnapshot,
    build_page_query,
    compute_window,
    create_source,
    source_types,
)
from de_core.extract.postgres import SRC_UPDATED_AT
from de_core.sqlgen import render
from de_core.state import migrate
from e1.replay import engine

REPO = Path(__file__).resolve().parents[3]
P1_PIPELINE = REPO / "specs" / "E1-uae-bank" / "P1-core-banking-batch" / "pipeline.yaml"
FIXTURES = REPO / "tests" / "e1" / "replay" / "fixtures"


def _p1(dsn: str = "postgresql://u@h/db"):  # type: ignore[no-untyped-def]
    return load_config(P1_PIPELINE, env={"E1BANK_DSN": dsn}).config


# ---------------------------------------------------------------- pure: SQL and windows


def test_source_filter_is_pushed_into_generated_sql() -> None:
    cfg = _p1()
    ent = cfg.entity("transaction")
    stmt = build_page_query(
        schema="src",
        table="transaction",
        columns=["trans_id", "amount", "updated_at"],
        key_columns=["updated_at", "trans_id"],
        watermark_column="updated_at",
        source_filter=ent.entity.source_filter,
        has_low=True,
        after=True,
    )
    text = render(stmt)
    assert "(trans_date <= (SELECT replay_date FROM src.replay_clock))" in text
    assert '"updated_at" > %(low)s' in text and '"updated_at" <= %(high)s' in text
    assert '("updated_at", "trans_id") > (%(k0)s, %(k1)s)' in text
    assert text.endswith('ORDER BY "updated_at", "trans_id" LIMIT %(limit)s')
    assert 'SELECT "trans_id", "amount", "updated_at" FROM "src"."transaction"' in text


def test_first_page_has_no_keyset_predicate_and_full_load_no_window() -> None:
    text = render(
        build_page_query(
            schema="src",
            table="district",
            columns=["district_id"],
            key_columns=["district_id"],
            watermark_column=None,
            source_filter=None,
            has_low=False,
            after=False,
        )
    )
    assert text == (
        'SELECT "district_id" FROM "src"."district" ORDER BY "district_id" LIMIT %(limit)s'
    )


def test_watermark_window_subtracts_overlap() -> None:
    cutoff = datetime(2026, 12, 11, 10, 0, tzinfo=UTC)
    first = compute_window("updated_at", None, timedelta(minutes=5), cutoff)
    assert first.low is None and first.high == cutoff
    w = compute_window("updated_at", "2026-12-11T09:00:00+00:00", timedelta(minutes=5), cutoff)
    assert w.low == datetime(2026, 12, 11, 8, 55, tzinfo=UTC)
    assert w.high == cutoff
    with pytest.raises(ConfigError, match="no time zone"):
        compute_window("updated_at", "2026-12-11T09:00:00", timedelta(0), cutoff)


def test_postgres_is_registered_in_the_source_factory() -> None:
    assert "postgres" in source_types()


# ---------------------------------------------------------------- database


@pytest.fixture
def bank(pg_dsn: str) -> Iterator[str]:
    """Migrated database with the fixture bank staged and the first 4 days replayed."""
    migrate.upgrade(pg_dsn)
    engine.init(pg_dsn, FIXTURES)
    engine.advance(pg_dsn, 4)
    yield pg_dsn


def _ids(dsn: str, query: str) -> list[int]:
    with psycopg.connect(dsn) as conn:
        return [int(r[0]) for r in conn.execute(query).fetchall()]


@pytest.mark.db
def test_pages_never_repeat_or_skip_under_concurrent_replay(bank: str) -> None:
    """Pages read while the replay writes new rows and updates old ones see one snapshot."""
    cfg = _p1(bank)
    tiny = Extraction(page_size=1)
    expected_trans = _ids(bank, "SELECT trans_id FROM src.transaction ORDER BY trans_id")
    with psycopg.connect(bank) as conn:
        balances = dict(
            conn.execute("SELECT account_id, current_balance FROM src.account").fetchall()
        )
    with SourceSnapshot(bank) as snap:
        trans = PostgresSource(
            snapshot=snap, schema="src", entity=cfg.entity("transaction"), extraction=tiny
        )
        accounts = PostgresSource(
            snapshot=snap, schema="src", entity=cfg.entity("account"), extraction=tiny
        )
        trans_pages, account_pages = trans.read_batches(), accounts.read_batches()
        seen_trans = [r["trans_id"] for r in next(trans_pages)]
        seen_acc = {r["account_id"]: r["current_balance"] for r in next(account_pages)}
        # the replay commits more days: new transactions and updated account balances
        assert engine.advance(bank, 40)
        for page in trans_pages:
            seen_trans += [r["trans_id"] for r in page]
        for page in account_pages:
            for r in page:
                assert r["account_id"] not in seen_acc, "an account was read twice"
                seen_acc[r["account_id"]] = r["current_balance"]
    assert sorted(seen_trans) == expected_trans
    assert len(seen_trans) == len(set(seen_trans))
    assert seen_acc == balances  # values as of the snapshot, not the later replay
    assert len(_ids(bank, "SELECT trans_id FROM src.transaction")) > len(expected_trans)
    assert trans.stats.pages == len(expected_trans) >= 3


@pytest.mark.db
def test_records_carry_projected_columns_and_src_updated_at(bank: str) -> None:
    cfg = _p1(bank)
    with SourceSnapshot(bank) as snap:
        source = create_source("postgres", snapshot=snap, schema="src", entity=cfg.entity("client"))
        assert isinstance(source, PostgresSource)
        rows = list(source.read())
        cutoff = snap.cutoff
    assert rows
    assert set(rows[0]) == {"client_id", "birth_number", "district_id", SRC_UPDATED_AT}
    assert all(r[SRC_UPDATED_AT] <= cutoff for r in rows)


@pytest.mark.db
def test_window_excludes_old_rows_and_overlap_rereads_recent_ones(bank: str) -> None:
    cfg = _p1(bank)
    ent = cfg.entity("transaction")
    with psycopg.connect(bank) as conn:
        # back-date updated_at (the src trigger would stamp now() on a normal update)
        conn.execute("ALTER TABLE src.transaction DISABLE TRIGGER USER")
        conn.execute(
            "UPDATE src.transaction SET updated_at = now() - interval '1 hour'"
            " WHERE trans_id <> 103"
        )
        conn.execute(
            "UPDATE src.transaction SET updated_at = now() - interval '2 minutes'"
            " WHERE trans_id = 103"
        )
        conn.execute("ALTER TABLE src.transaction ENABLE TRIGGER USER")
    watermark = (datetime.now(UTC) - timedelta(seconds=30)).isoformat()
    with SourceSnapshot(bank) as snap:
        source = PostgresSource(snapshot=snap, schema="src", entity=ent, last_watermark=watermark)
        assert source.window is not None and source.window.low is not None
        ids = [r["trans_id"] for r in source.read()]
    # 103 was stamped 2 minutes ago, before the last watermark: only the 5-minute overlap finds it
    assert ids == [103]


@pytest.mark.db
def test_missing_mapped_column_is_schema_drift(bank: str) -> None:
    with psycopg.connect(bank) as conn:
        conn.execute("ALTER TABLE src.card DROP COLUMN issued_date")
    cfg = _p1(bank)
    with SourceSnapshot(bank) as snap, pytest.raises(SchemaDriftError, match="issued_date"):
        PostgresSource(snapshot=snap, schema="src", entity=cfg.entity("card"))


@pytest.mark.db
def test_snapshot_is_read_only(bank: str) -> None:
    with SourceSnapshot(bank) as snap, pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        snap.conn.execute("DELETE FROM src.card")
