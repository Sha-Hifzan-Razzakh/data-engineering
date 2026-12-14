"""Run observations: freshness, volume, null rates and distributions -> ``ctl.observation``.

Each metric is written with the band it was judged against (``expected_low``,
``expected_high``) and a ``breached`` flag; a breach logs a warning and never fails the run.

* ``freshness_s``: seconds since the newest ``_src_updated_at`` in silver. Band ``[0,
  freshness_max]`` from ``defaults.observability.freshness_max``.
* ``volume``: bronze rows this run landed for the entity. Band: the median of the last 7
  successful runs of the pipeline, ``± volume_band`` (0.5 means ±50%). No history, no band.
* ``null_rate:<column>``: share of null values among the silver rows this run wrote. Key
  columns (primary key, ``key_columns`` mode) must be 0; other columns are recorded only.
* ``p50:<column>`` and ``p95:<column>`` for every ``distribution`` column: quantiles of the
  rows this run wrote, judged against the median of the last 7 runs' values ``± volume_band``.
"""

from __future__ import annotations

import logging
import statistics
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql

from de_core.config import LoadedConfig, ResolvedEntity

log = logging.getLogger(__name__)

HISTORY = 7
DEFAULT_BAND = 0.5


@dataclass(frozen=True)
class Observation:
    entity: str
    metric: str
    value: float | None
    expected_low: float | None = None
    expected_high: float | None = None

    @property
    def breached(self) -> bool:
        if self.value is None:
            return False
        if self.expected_low is not None and self.value < self.expected_low:
            return True
        return self.expected_high is not None and self.value > self.expected_high


def band_around(center: float, fraction: float) -> tuple[float, float]:
    """``center ± fraction``, as a relative band (``fraction`` 0.5 means ±50%)."""
    lo, hi = center * (1 - fraction), center * (1 + fraction)
    return (min(lo, hi), max(lo, hi))


def history_band(history: Sequence[float], fraction: float) -> tuple[float | None, float | None]:
    """Median of up to ``HISTORY`` previous values ± ``fraction``; no history, no band."""
    values = [float(v) for v in history[:HISTORY] if v is not None]
    if not values:
        return (None, None)
    return band_around(statistics.median(values), fraction)


def _table(name: str) -> sql.Composed:
    return sql.SQL(".").join(sql.Identifier(p) for p in name.split("."))


def _columns(conn: psycopg.Connection[Any], table: str) -> set[str]:
    schema, _, name = table.partition(".")
    rows = conn.execute(
        "SELECT column_name FROM information_schema.columns"
        " WHERE table_schema = %s AND table_name = %s",
        (schema, name),
    ).fetchall()
    return {r[0] for r in rows}


def _num(value: Any) -> float | None:
    if value is None:
        return None
    return float(value)


def _metric_history(
    conn: psycopg.Connection[Any], pipeline_id: str, run_id: int, entity: str, metric: str
) -> list[float]:
    rows = conn.execute(
        "SELECT o.value FROM ctl.observation o JOIN ctl.run r USING (run_id)"
        " WHERE r.pipeline_id = %s AND o.run_id < %s AND o.entity = %s AND o.metric = %s"
        " AND o.value IS NOT NULL ORDER BY o.run_id DESC LIMIT %s",
        (pipeline_id, run_id, entity, metric, HISTORY),
    ).fetchall()
    return [float(r[0]) for r in rows]


def _volume_history(
    conn: psycopg.Connection[Any], pipeline_id: str, run_id: int, entity: str
) -> list[float]:
    rows = conn.execute(
        "SELECT c.row_count FROM ctl.reconciliation c JOIN ctl.run r USING (run_id)"
        " WHERE r.pipeline_id = %s AND c.run_id < %s AND c.entity = %s AND c.layer = 'bronze'"
        " AND r.status = 'succeeded' ORDER BY c.run_id DESC LIMIT %s",
        (pipeline_id, run_id, entity, HISTORY),
    ).fetchall()
    return [float(r[0]) for r in rows]


def null_rate_columns(ent: ResolvedEntity) -> list[tuple[str, bool]]:
    """(column, is_key) pairs to measure, per ``observability.null_rate``."""
    setting = ent.observability.null_rate
    pk = list(ent.entity.primary_key)
    if setting == "none":
        return []
    if setting == "key_columns":
        refs = [c.target for c in ent.entity.columns if c.references and c.target not in pk]
        return [(c, True) for c in pk] + [(c, False) for c in refs]
    if setting == "all":
        return [(c, c in pk) for c in ent.target_columns]
    return [(c, c in pk) for c in setting]


def measure_entity(
    conn: psycopg.Connection[Any], pipeline_id: str, run_id: int, ent: ResolvedEntity
) -> list[Observation]:
    """Every metric for one entity's silver table and this run."""
    silver = ent.entity.silver
    if silver is None:
        return []
    cols = _columns(conn, silver)
    if not cols:
        return []
    obs: list[Observation] = []
    band = ent.observability.volume_band or DEFAULT_BAND
    t = _table(silver)
    live = sql.SQL("WHERE NOT is_deleted") if "is_deleted" in cols else sql.SQL("")

    if "_src_updated_at" in cols:
        row = conn.execute(
            sql.SQL("SELECT extract(epoch FROM now() - max(_src_updated_at)) FROM {} {}").format(
                t, live
            )
        ).fetchone()
        fmax = ent.observability.freshness_max
        obs.append(
            Observation(
                ent.name,
                "freshness_s",
                _num(row[0]) if row else None,
                0.0 if fmax is not None else None,
                fmax.total_seconds() if fmax is not None else None,
            )
        )

    vol = conn.execute(
        "SELECT row_count FROM ctl.reconciliation"
        " WHERE run_id = %s AND entity = %s AND layer = 'bronze'",
        (run_id, ent.name),
    ).fetchone()
    if vol is not None:
        low, high = history_band(_volume_history(conn, pipeline_id, run_id, ent.name), band)
        obs.append(Observation(ent.name, "volume", float(vol[0]), low, high))

    if "_run_id" not in cols:
        return obs
    run_rows = conn.execute(
        sql.SQL("SELECT count(*) FROM {} WHERE _run_id = %s").format(t), (run_id,)
    ).fetchone()
    if not run_rows or not run_rows[0]:
        return obs
    for col, is_key in null_rate_columns(ent):
        if col not in cols:
            continue
        row = conn.execute(
            sql.SQL(
                "SELECT avg(CASE WHEN {c} IS NULL THEN 1.0 ELSE 0.0 END)"
                " FROM {t} WHERE _run_id = %s"
            ).format(c=sql.Identifier(col), t=t),
            (run_id,),
        ).fetchone()
        value = _num(row[0]) if row else None
        bounds = (0.0, 0.0) if is_key else (None, None)
        obs.append(Observation(ent.name, f"null_rate:{col}", value, *bounds))

    for col in ent.observability.distribution:
        if col not in cols:
            continue
        row = conn.execute(
            sql.SQL(
                "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY {c}),"
                " percentile_cont(0.95) WITHIN GROUP (ORDER BY {c})"
                " FROM {t} WHERE _run_id = %s AND {c} IS NOT NULL"
            ).format(c=sql.Identifier(col), t=t),
            (run_id,),
        ).fetchone()
        if row is None or row[0] is None:
            continue
        for label, value in (("p50", row[0]), ("p95", row[1])):
            metric = f"{label}:{col}"
            low, high = history_band(
                _metric_history(conn, pipeline_id, run_id, ent.name, metric), band
            )
            obs.append(Observation(ent.name, metric, _num(value), low, high))
    return obs


def write_observations(
    conn: psycopg.Connection[Any], run_id: int, observations: Sequence[Observation]
) -> None:
    for o in observations:
        conn.execute(
            "INSERT INTO ctl.observation (run_id, entity, metric, value, expected_low,"
            " expected_high, breached) VALUES (%s, %s, %s, %s, %s, %s, %s)"
            " ON CONFLICT (run_id, entity, metric) DO UPDATE SET value = EXCLUDED.value,"
            " expected_low = EXCLUDED.expected_low, expected_high = EXCLUDED.expected_high,"
            " breached = EXCLUDED.breached, observed_at = now()",
            (run_id, o.entity, o.metric, o.value, o.expected_low, o.expected_high, o.breached),
        )
        if o.breached:
            log.warning(
                "observation outside its band",
                extra={
                    "entity": o.entity,
                    "metric": o.metric,
                    "value": o.value,
                    "expected_low": o.expected_low,
                    "expected_high": o.expected_high,
                },
            )


def observe_run(
    conn: psycopg.Connection[Any],
    loaded: LoadedConfig,
    run_id: int,
    *,
    entities: Sequence[str] | None = None,
) -> list[Observation]:
    """Measure and record every metric for the run's entities; returns what was written."""
    pid = loaded.config.pipeline.id
    out: list[Observation] = []
    with conn.transaction():
        for ent in loaded.config.resolved_entities():
            if not ent.entity.enabled or (entities and ent.name not in entities):
                continue
            out.extend(measure_entity(conn, pid, run_id, ent))
        write_observations(conn, run_id, out)
    return out
