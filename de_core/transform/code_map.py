"""``silver.code_map``: source codes and their English values, one place to correct a translation.

The seed is a YAML file next to the pipeline (``code_map.yaml``)::

    domains:
      k_symbol:
        POJISTNE: insurance
        UROK: interest credited

Applying it is idempotent: rows are upserted on ``(domain, code)``, and codes dropped from a
seeded domain are removed, so each domain always equals the file. Domains the seed doesn't name
(another pipeline's) are left alone.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import psycopg
import yaml

from de_core.errors import ConfigError

DDL = """
CREATE SCHEMA IF NOT EXISTS silver;
CREATE TABLE IF NOT EXISTS silver.code_map (
    domain     text NOT NULL,
    code       text NOT NULL,
    english    text NOT NULL,
    notes      text,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (domain, code)
)
"""


def load_seed(path: Path) -> dict[str, dict[str, str]]:
    """Read ``domains: {domain: {code: english}}`` from YAML."""
    try:
        data: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigError(f"cannot read code map {path}: {exc}") from exc
    domains = (data or {}).get("domains")
    if not isinstance(domains, dict) or not domains:
        raise ConfigError(f"{path}: expected a non-empty 'domains' mapping")
    out: dict[str, dict[str, str]] = {}
    for domain, codes in domains.items():
        if not isinstance(codes, dict) or not codes:
            raise ConfigError(f"{path}: domain {domain!r} needs code: english pairs")
        out[str(domain)] = {str(k).strip(): str(v) for k, v in codes.items()}
    return out


def apply_seed(conn: psycopg.Connection[Any], seed: dict[str, dict[str, str]]) -> int:
    """Make ``silver.code_map`` equal the seed; returns the number of rows in the table."""
    conn.execute(DDL)
    rows = [(d, c, e) for d, codes in seed.items() for c, e in codes.items()]
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO silver.code_map (domain, code, english) VALUES (%s, %s, %s)"
            " ON CONFLICT (domain, code) DO UPDATE SET english = EXCLUDED.english,"
            " updated_at = now() WHERE silver.code_map.english IS DISTINCT FROM EXCLUDED.english",
            rows,
        )
    conn.execute(
        "DELETE FROM silver.code_map m WHERE m.domain = ANY(%s) AND NOT EXISTS (SELECT 1 FROM"
        " unnest(%s::text[], %s::text[]) AS k(domain, code)"
        " WHERE k.domain = m.domain AND k.code = m.code)",
        (list(seed), [r[0] for r in rows], [r[1] for r in rows]),
    )
    row = conn.execute("SELECT count(*) FROM silver.code_map").fetchone()
    assert row is not None
    return int(row[0])
