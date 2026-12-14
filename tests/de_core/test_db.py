from __future__ import annotations

import pytest

from de_core.db import connect, transaction

pytestmark = pytest.mark.db


def test_transaction_rolls_back_on_exception(pg_dsn: str) -> None:
    with connect(pg_dsn) as conn:
        with transaction(conn):
            conn.execute("CREATE TABLE t (id int)")
        with pytest.raises(RuntimeError), transaction(conn):
            conn.execute("INSERT INTO t VALUES (1)")
            raise RuntimeError("fail mid-load")
        row = conn.execute("SELECT count(*) FROM t").fetchone()
        assert row == (0,)


def test_transaction_commits_on_success(pg_dsn: str) -> None:
    with connect(pg_dsn) as conn, transaction(conn):
        conn.execute("CREATE TABLE t (id int)")
        conn.execute("INSERT INTO t VALUES (1), (2)")
    with connect(pg_dsn) as conn:
        assert conn.execute("SELECT count(*) FROM t").fetchone() == (2,)


def test_connect_closes_and_rolls_back_uncommitted_work(pg_dsn: str) -> None:
    with connect(pg_dsn) as conn:
        conn.execute("CREATE TABLE t (id int)")
        conn.commit()
    with pytest.raises(ValueError), connect(pg_dsn) as conn:
        conn.execute("INSERT INTO t VALUES (1)")
        raise ValueError
    assert conn.closed
    with connect(pg_dsn) as conn:
        assert conn.execute("SELECT count(*) FROM t").fetchone() == (0,)
