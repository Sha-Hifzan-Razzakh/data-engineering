"""The SQL safety check the query tests share: one read-only SELECT, nothing else."""

from __future__ import annotations

import re

_WORDS = """INSERT UPDATE DELETE MERGE UPSERT CREATE ALTER DROP TRUNCATE GRANT REVOKE COPY CALL DO
    EXECUTE PREPARE DEALLOCATE LOCK SHARE VACUUM ANALYZE CLUSTER REINDEX REFRESH SET RESET
    COMMIT ROLLBACK BEGIN START SAVEPOINT RELEASE LISTEN NOTIFY UNLISTEN COMMENT SECURITY
    DISCARD IMPORT LOAD INTO RETURNING NEXTVAL SETVAL SET_CONFIG PG_SLEEP DBLINK LO_IMPORT
    LO_EXPORT PG_READ_FILE PG_TERMINATE_BACKEND PG_CANCEL_BACKEND"""
FORBIDDEN = frozenset(_WORDS.split())


def _strip(text: str) -> str:
    """The SQL with comments, string literals and quoted identifiers blanked out."""
    text = re.sub(r"--[^\n]*", " ", text)
    text = re.sub(r"/\*.*?\*/", " ", text, flags=re.S)
    text = re.sub(r"'(?:[^']|'')*'", " '' ", text)
    return re.sub(r'"(?:[^"]|"")*"', ' "" ', text)


def assert_read_only_select(text: str, *, fragment: bool = False) -> None:
    """One SELECT/WITH statement, no semicolon, no DDL/DML/session keyword."""
    bare = _strip(text)
    assert ";" not in bare, "semicolon in query"
    if not fragment:
        assert re.match(r"\s*(SELECT|WITH)\b", bare, flags=re.I), bare[:60]
    words = {w.upper() for w in re.findall(r"[A-Za-z_][A-Za-z0-9_$]*", bare)}
    assert not words & FORBIDDEN, sorted(words & FORBIDDEN)
