"""Write the Pipeline Inspector fixtures: ``inspector/src/fixtures/*.json``, one file per endpoint.

Run from anywhere: ``python3 inspector/scripts/make_fixtures.py``. Everything comes from this one
module plus the real configs (``specs/E1-uae-bank/**/pipeline.yaml``, P1 ``quality.yaml`` and
``airflow/config/dags/*.yaml``), so entity names, tables, keys, rules and DAGs match the repo.

The runs are simulated the way the engine writes ``ctl``: step names from ``de_core.engine.run``
(lock, schema_drift, extract_bronze, rule:<id>, validate, silver_merge, gold:<stem>, watermark,
observe, failed:<step>) and ``de_core.pipeline.api_pipeline`` (extract, silver, error, gold).
Every total is summed from the simulated rows, so tiles, lists and reports agree.

Detail endpoints are keyed objects (``{"<id>": <response>}``); lists keep the paged shape and
the app filters and pages them in fixture mode (``src/fixtures/index.ts``).

``--assist`` writes ``inspector/src/fixtures/assist/*.json`` instead, captured from a live
Inspector with ``ASSIST_ENABLED=true`` (the offline profile on the demo database), so the
fixtures are what the API returns today. With ``--dsn`` (a demo database, ``de-inspect demo``)
the script starts that Inspector itself: it indexes the two documents the tests use into an
on-disk Qdrant, serves the API on a free port (with model-written SQL on: ASSIST_FREE_SQL=true),
asks the questions, runs a recipe twice (the second is reused), writes and runs one SQL query,
captures every GET the pages make and stops the server. ``--base`` uses an
Inspector that is already running instead::

    de-inspect demo --create --dsn postgresql://postgres@localhost:5432/e1_inspect_demo
    python3 inspector/scripts/make_fixtures.py --assist \
        --dsn postgresql://postgres@localhost:5432/e1_inspect_demo

Run it on a fresh demo database: the questions and runs it makes are added to the store.
"""

from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import os
import random
import socket
import statistics
import subprocess
import sys
import tempfile
import time as _time
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "inspector" / "src" / "fixtures"
DXB = timezone(timedelta(hours=4))
NOW = datetime(2026, 12, 12, 9, 30, tzinfo=DXB)
FIRST_DAY = date(2026, 11, 1)
FIRST_RUN_ID = 2841
REPLAY_START = date(2026, 9, 1)  # e1_berka_daily start_date: replay day 1 = 1996-01-01
ROWS_PAGE = 25  # the app asks for page_size=25 on row tabs
rng = random.Random(20261212)

SPECS = {
    "e1_p1_core_banking": "specs/E1-uae-bank/P1-core-banking-batch/pipeline.yaml",
    "e1_p2_cfpb": "specs/E1-uae-bank/P2-orchestration/cfpb/pipeline.yaml",
    "e1_p2_dld": "specs/E1-uae-bank/P2-orchestration/dld/pipeline.yaml",
    "e1_p2_fdic": "specs/E1-uae-bank/P2-orchestration/fdic/pipeline.yaml",
}
PIPELINE_DAGS = {
    "e1_p1_core_banking": "e1_berka_daily",
    "e1_p2_cfpb": "e1_cfpb_daily",
    "e1_p2_dld": "e1_dld_daily",
    "e1_p2_fdic": "e1_fdic_weekly",
}
P1, CFPB, DLD, FDIC = SPECS


def iso(t: datetime | None, precise: bool = False) -> str | None:
    if t is None:
        return None
    return t.astimezone(DXB).isoformat(timespec="milliseconds" if precise else "seconds")


def at(d: date, hh: int, mm: int, ss: int = 0) -> datetime:
    return datetime.combine(d, time(hh, mm, ss), DXB)


def h64(*parts: object) -> str:
    return hashlib.sha256("|".join(str(p) for p in parts).encode()).hexdigest()


def ms(a: datetime | None, b: datetime | None) -> int | None:
    return None if a is None or b is None else int((b - a).total_seconds() * 1000)


def days(start: date, end: date) -> list[date]:
    return [start + timedelta(n) for n in range((end - start).days + 1)]


# ------------------------------------------------------------------------------------ config
def load_yaml(rel: str) -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load((ROOT / rel).read_text(encoding="utf-8"))
    return data


def _minutes(text: str | None) -> int | None:
    if not text:
        return None
    unit = {"m": 1, "h": 60, "d": 1440}[text[-1]]
    return int(text[:-1]) * unit


def _interval(text: str | None) -> str:
    m = _minutes(text) or 0
    return f"{m // 60:02d}:{m % 60:02d}:00"


def _short_rule(text: str) -> tuple[str, str, str]:
    """Inline column rule -> (name, kind, expression template)."""
    name, _, args = text.partition("(")
    args = args.rstrip(")")
    if name == "allowed":
        vals = ", ".join(f"'{v}'" for v in args.split("|"))
        return name, "allowed", "{c} IN (" + vals + ")"
    if name == "non_negative":
        return name, "range", "{c} >= 0"
    if name == "positive":
        return name, "range", "{c} > 0"
    return name, "null", "{c} IS NOT NULL"


def _profile_expression(r: dict[str, Any]) -> str:
    if r.get("check"):
        return " ".join(str(r["check"]).split())
    col = r.get("column")
    if r["kind"] == "range":
        return f"{col} >= {r.get('min', 0)}"
    if r["kind"] == "allowed":
        return f"{col} IN (" + ", ".join(f"'{v}'" for v in r.get("values", [])) + ")"
    if r["kind"] == "unique":
        return "unique(" + ", ".join(r.get("columns", [])) + ")"
    if r["kind"] == "reference":
        return f"{col} -> {r.get('references')}"
    return " ".join(str(r.get("description", "")).split())


class Pipeline:
    def __init__(self, pid: str) -> None:
        self.pid = pid
        self.path = SPECS[pid]
        self.yaml_text = (ROOT / self.path).read_text(encoding="utf-8")
        self.cfg = load_yaml(self.path)
        d = self.cfg.get("defaults", {})
        self.threshold = float(d.get("quarantine", {}).get("threshold", 0.01))
        obs = d.get("observability") or {}
        self.observability = {
            "freshness_max_minutes": _minutes(obs.get("freshness_max")),
            "volume_band": obs.get("volume_band"),
            "null_rate": obs.get("null_rate"),
            "distribution": obs.get("distribution", []),
        }
        self.entities: list[dict[str, Any]] = []
        self.colmaps: dict[str, list[dict[str, Any]]] = {}
        self.rules: list[dict[str, Any]] = []
        profile = []
        if pid == P1:
            q = load_yaml("specs/E1-uae-bank/P1-core-banking-batch/quality.yaml")
            profile = [r for r in q["rules"] if r["entity"] != "*"]
            for r in profile:
                self.rules.append(
                    {
                        "rule_id": f"{pid}.{r['id']}",
                        "entity": r["entity"],
                        "kind": r["kind"],
                        "expression": _profile_expression(r),
                        "severity": r.get("severity", "warn" if r["action"] == "warn" else "error"),
                        "action": r["action"],
                        "enabled": True,
                        "reason": r.get("reason"),
                        "column": r.get("column"),
                    }
                )
        for e in self.cfg["entities"]:
            name = e["name"]
            load_type = e.get("load_type", d.get("load_type", "full"))
            wm = d.get("watermark", {}) if load_type == "watermark" else {}
            silver = e.get("silver")
            qt = (e.get("route") or {}).get("quarantine") or f"quarantine.{silver.split('.')[1]}"
            cols = []
            for i, c in enumerate(e["columns"], start=1):
                src = c["source"] if isinstance(c["source"], list) else [c["source"]]
                rule_ids = []
                for rule in c.get("rules", []):
                    rname, kind, expr = _short_rule(rule)
                    rid = f"{pid}.{name}.{c['target']}.{rname}"
                    rule_ids.append(rid)
                    self.rules.append(
                        {
                            "rule_id": rid,
                            "entity": name,
                            "kind": kind,
                            "expression": expr.format(c=c["target"]),
                            "severity": "error",
                            "action": "quarantine",
                            "enabled": True,
                            "reason": rname.upper(),
                            "column": c["target"],
                        }
                    )
                rule_ids += [
                    f"{pid}.{r['id']}"
                    for r in profile
                    if r["entity"] == name and r.get("column") in src
                ]
                cols.append(
                    {
                        "ordinal": i,
                        "source_columns": src,
                        "target_column": c["target"],
                        "target_type": c.get("type"),
                        "transform": c.get("transform"),
                        "default_value": None if c.get("default") is None else str(c["default"]),
                        "is_pii": bool(c.get("pii", False)),
                        "references": c.get("references"),
                        "on_missing": c.get("on_missing"),
                        "rule_ids": rule_ids,
                    }
                )
            for chk in e.get("checks", []):
                action = chk.get("action", "quarantine")
                self.rules.append(
                    {
                        "rule_id": f"{pid}.{chk['id']}",
                        "entity": name,
                        "kind": "cross_column",
                        "expression": " ".join(chk["expression"].split()),
                        "severity": "warn" if action == "warn" else "error",
                        "action": action,
                        "enabled": True,
                        "reason": chk.get("reason"),
                        "column": None,
                    }
                )
            self.colmaps[name] = cols
            self.entities.append(
                {
                    "entity": name,
                    "source_table": e["source_table"],
                    "bronze": e["bronze"],
                    "silver": silver,
                    "load_type": load_type,
                    "primary_key": e["primary_key"],
                    "watermark_column": wm.get("column"),
                    "overlap": _interval(wm.get("overlap")) if wm else None,
                    "source_filter": e.get("source_filter"),
                    "quarantine_table": qt,
                    "enabled": e.get("enabled", True),
                }
            )
        self.names = [e["entity"] for e in self.entities]
        self.gold_tables = [g["table"] for g in self.cfg.get("gold", [])]

    def ent(self, name: str) -> dict[str, Any]:
        return next(e for e in self.entities if e["entity"] == name)

    def rules_of(self, entity: str) -> list[dict[str, Any]]:
        return [r for r in self.rules if r["entity"] == entity]

    def source_columns(self, entity: str) -> list[str]:
        out: list[str] = []
        for c in self.colmaps[entity]:
            for s in c["source_columns"]:
                if s not in out:
                    out.append(s)
        if self.pid == P1 and self.ent(entity)["watermark_column"]:
            out.append("updated_at")
        return out

    def pii_sources(self, entity: str) -> set[str]:
        return {s for c in self.colmaps[entity] if c["is_pii"] for s in c["source_columns"]}


PIPES = {pid: Pipeline(pid) for pid in SPECS}

# config hashes: P1 changed on 3 Dec (version applied 00:40), the others are unchanged in the window
P1_OLD_HASH = h64(P1, "v2-before-2026-12-03")
CONFIG_HASH = {pid: h64(pid, "current", p.yaml_text) for pid, p in PIPES.items()}
APPLIED_AT = {
    P1: at(date(2026, 12, 3), 0, 40, 12),
    CFPB: at(date(2026, 10, 21), 11, 5, 40),
    DLD: at(date(2026, 10, 27), 16, 12, 3),
    FDIC: at(date(2026, 10, 19), 9, 48, 51),
}


# ------------------------------------------------------------------------------------ runs
def new_run(pid: str, start: datetime, **kw: Any) -> dict[str, Any]:
    r: dict[str, Any] = {
        "pipeline_id": pid,
        "start": start,
        "end": None,
        "status": "succeeded",
        "rc": 0,
        "mode": "incremental",
        "params": {},
        "attempts": None,
        "retries": None,
        "rows_read": 0,
        "rows_written": 0,
        "rows_quarantined": 0,
        "config_hash": CONFIG_HASH[pid],
        "failed_step": None,
        "steps": [],
        "entities": [],
        "quality": [],
        "obs": [],
        "quarantine": [],
        "bronze": {},
        "kind": "engine",
    }
    r.update(kw)
    return r


RUNS: list[dict[str, Any]] = []
END_DAY = NOW.date()
WINDOW_DAYS = days(FIRST_DAY, END_DAY)

# P1: e1_berka_daily at 01:00 Dubai; specials: rebuild 3 Dec, rc 3 on 8 Dec, backfill + skip on
# 10 Dec, failed-then-resumed run on 12 Dec.
for d in WINDOW_DAYS:
    start = at(d, 1, 0, rng.randint(2, 9))
    if d == date(2026, 12, 10):
        RUNS.append(
            new_run(
                P1,
                at(d, 0, 48, 31),
                kind="p1_backfill",
                mode="backfill",
                backfill=(at(date(2026, 11, 20), 0, 0), at(date(2026, 11, 27), 0, 0)),
            )
        )
        RUNS.append(new_run(P1, start, kind="p1_skipped"))
        continue
    kind = {
        date(2026, 12, 8): "p1_breach",
        date(2026, 12, 12): "p1_resumed",
    }.get(d, "p1_daily")
    RUNS.append(new_run(P1, start, kind=kind))
    if d == date(2026, 12, 3):
        RUNS.append(new_run(P1, at(d, 14, 20, 7), kind="p1_rebuild", mode="rebuild"))

# CFPB: e1_cfpb_daily at 06:00 (load, then build_gold)
for d in WINDOW_DAYS:
    s = at(d, 6, 0, rng.randint(3, 20))
    RUNS.append(new_run(CFPB, s, kind="api_load", entity="complaint", day=d))
    RUNS.append(new_run(CFPB, s, kind="api_gold", day=d, after=True))

# CFPB backfill #3 (requested this morning): 28 daily intervals, 3 at a time
BACKFILL3_FROM, BACKFILL3_TO = date(2026, 11, 2), date(2026, 11, 29)
BF3_START = at(END_DAY, 8, 0, 4)
BF3_INTERVALS: list[dict[str, Any]] = []
slot_free = [BF3_START, BF3_START + timedelta(seconds=7), BF3_START + timedelta(seconds=13)]
for i, d in enumerate(days(BACKFILL3_FROM, BACKFILL3_TO)):
    if i >= 26:  # not started yet: max_parallel 3, two still running
        BF3_INTERVALS.append({"day": d, "status": "pending", "start": None})
        continue
    slot = min(range(3), key=lambda k: slot_free[k])
    s = (
        min(slot_free[slot], NOW - timedelta(minutes=4 + 3 * (25 - i)))
        if i >= 24
        else slot_free[slot]
    )
    outcome = (
        "running"
        if i >= 24
        else "failed"
        if d in (date(2026, 11, 13), date(2026, 11, 21))
        else "no_new_data"
        if d in (date(2026, 11, 8), date(2026, 11, 15))
        else "succeeded"
    )
    load_min = rng.uniform(6.5, 9.5)
    gold_min = rng.uniform(1.2, 2.4) if outcome in ("succeeded", "no_new_data") else 0
    BF3_INTERVALS.append(
        {"day": d, "status": outcome, "start": s, "load_min": load_min, "gold_min": gold_min}
    )
    RUNS.append(
        new_run(
            CFPB,
            s,
            kind="api_load",
            entity="complaint",
            day=d,
            mode="backfill",
            interval=True,
            outcome=outcome,
            dur_min=load_min,
        )
    )
    if gold_min:
        RUNS.append(
            new_run(
                CFPB,
                s + timedelta(minutes=load_min, seconds=4),
                kind="api_gold",
                day=d,
                mode="backfill",
                dur_min=gold_min,
                interval=True,
            )
        )
    slot_free[slot] = s + timedelta(minutes=load_min + gold_min, seconds=9)

# DLD: e1_dld_daily at 07:00 (3 mapped loads, then build_gold). Files land for the previous
# business day (Mon-Fri), projects on Tuesdays, brokers on the 1st. 11 Dec: the transactions
# file has a broken line (code 4) and gold does not run.
for d in WINDOW_DAYS:
    s = at(d, 7, 0, rng.randint(4, 30))
    prev_business = (d - timedelta(1)).weekday() < 5
    for ent, has in (
        ("transaction", prev_business or d == date(2026, 12, 12)),
        ("project", d.weekday() == 1),
        ("broker", d.day == 1),
    ):
        RUNS.append(
            new_run(
                DLD,
                s + timedelta(seconds={"transaction": 0, "project": 2, "broker": 3}[ent]),
                kind="api_load",
                entity=ent,
                day=d,
                has_file=has,
                outcome="failed" if (d == date(2026, 12, 11) and ent == "transaction") else None,
            )
        )
    if d != date(2026, 12, 11):
        RUNS.append(new_run(DLD, s, kind="api_gold", day=d, after=True))

# FDIC: e1_fdic_weekly on Mondays at 03:00 (refresh x2, load_financials, build_gold)
for d in WINDOW_DAYS:
    if d.weekday() != 0:
        continue
    s = at(d, 3, 0, rng.randint(3, 12))
    RUNS.append(new_run(FDIC, s, kind="api_load", entity="institution", day=d))
    RUNS.append(new_run(FDIC, s + timedelta(seconds=1), kind="api_load", entity="history", day=d))
    RUNS.append(new_run(FDIC, s, kind="api_load", entity="financials", day=d, after_refresh=True))
    RUNS.append(new_run(FDIC, s, kind="api_gold", day=d, after=True))

RUNS.sort(key=lambda r: (r["start"], r["pipeline_id"], r["kind"] == "api_gold"))
for n, r in enumerate(RUNS):
    r["run_id"] = FIRST_RUN_ID + n
BY_ID = {r["run_id"]: r for r in RUNS}


# ------------------------------------------------------------------------------------ steps
class Clock:
    def __init__(self, run: dict[str, Any], start: datetime) -> None:
        self.run = run
        self.t = start

    def step(
        self,
        step: str,
        dur_ms: float,
        *,
        entity: str | None = None,
        status: str = "succeeded",
        rc: int | None = 0,
        rows: int | None = None,
        message: str | None = None,
        gap_ms: float = 4,
    ) -> None:
        s = self.t + timedelta(milliseconds=gap_ms)
        e = s + timedelta(milliseconds=dur_ms)
        steps = self.run["steps"]
        steps.append(
            {
                "step_no": (steps[-1]["step_no"] + 1) if steps else 1,
                "step": step,
                "entity": entity,
                "status": status,
                "return_code": rc,
                "rows": rows,
                "message": message,
                "started_at": iso(s, precise=True),
                "ended_at": iso(e, precise=True),
                "duration_ms": int(dur_ms),
                "_s": s,
                "_e": e,
            }
        )
        self.t = e

    def wait(self, seconds: float) -> None:
        self.t += timedelta(seconds=seconds)


def finish_attempts(steps: list[dict[str, Any]]) -> None:
    seen: dict[tuple[str, str | None], int] = defaultdict(int)
    for s in steps:
        seen[(s["step"], s["entity"])] += 1
        s["attempt"] = seen[(s["step"], s["entity"])]


# ------------------------------------------------------------------------------------ P1
P1P = PIPES[P1]
P1_EXTRACT_ORDER = P1P.names
P1_REF_ORDER = [
    "district",
    "account",
    "client",
    "disposition",
    "loan",
    "card",
    "standing_order",
    "transaction",
]
P1_SILVER0 = {
    "transaction": 412_880,
    "account": 3_104,
    "client": 3_766,
    "disposition": 3_766,
    "loan": 311,
    "card": 402,
    "standing_order": 4_312,
    "district": 77,
}
P1_BRONZE0 = {k: int(v * 1.11) + 77 for k, v in P1_SILVER0.items()}
P1_BRONZE0["district"] = 77 * 70
GOLD_FACTS = [
    ("010_touched_transactions", "_tx_touched"),
    ("020_inferred_accounts", "gold.dim_account"),
    ("050_snapshot_ranges", "_snap_range"),
    ("030_fact_transaction_delete", "gold.fact_transaction"),
    ("040_fact_transaction_upsert", "gold.fact_transaction"),
    ("045_fact_transaction_realign", "gold.fact_transaction"),
    ("055_snapshot_drop_deleted", "gold.fact_account_balance_daily"),
    ("060_snapshot_delete", "gold.fact_account_balance_daily"),
    ("070_snapshot_insert", "gold.fact_account_balance_daily"),
    ("080_fact_loan_upsert", "gold.fact_loan"),
    ("085_fact_loan_delete", "gold.fact_loan"),
    ("090_agg_month_delete", "gold.agg_account_month"),
    ("092_agg_month_drop_deleted", "gold.agg_account_month"),
    ("095_agg_month_insert", "gold.agg_account_month"),
]
GOLD_DIMS = [
    ("010_dim_date", "gold.dim_date"),
    ("020_dim_district", "gold.dim_district"),
    ("030_dim_client", "gold.dim_client"),
    ("040_inferred_owners", "gold.dim_client"),
    ("050_dim_account", "gold.dim_account"),
]
QREASONS = {
    "T02": "NEGATIVE_AMOUNT",
    "T03": "UNKNOWN_TYPE",
    "T05": "FUTURE_DATE",
    "L01": "UNKNOWN_STATUS",
}


def replay_day(d: date) -> date:
    return date(1996, 1, 1) + timedelta((d - REPLAY_START).days)


def p1_counts(rd: date) -> dict[str, int]:
    month_end = (rd + timedelta(1)).day == 1
    return {
        "transaction": rng.randint(470, 640) + (3_620 + rng.randint(0, 90) if month_end else 0),
        # small entities: steady daily counts (the replay feeds one Berka day at a time)
        "account": rng.choice([2, 3, 3, 3, 4]),
        "client": rng.choice([3, 3, 4, 4, 5]),
        "disposition": rng.choice([3, 3, 4, 4, 5]),
        "loan": 1,
        "card": 1,
        "standing_order": rng.choice([2, 3, 3, 3, 4]),
        "district": 77,
    }


def band(history: list[float], frac: float) -> tuple[float | None, float | None]:
    vals = [v for v in history[:7] if v is not None]  # de_core.observe.checks.HISTORY
    if not vals:
        return None, None
    m = statistics.median(vals)
    return round(m * (1 - frac), 4), round(m * (1 + frac), 4)


QSEQ: dict[str, int] = defaultdict(lambda: 0)
P1_QUARANTINE_TABLES = {e["quarantine_table"] for e in PIPES["e1_p1_core_banking"].entities}
QSEQ_START = {"quarantine.transaction": 1_180, "quarantine.loan": 6, "quarantine.complaint": 22_410}


def next_qid(table: str) -> int | None:
    if table not in P1_QUARANTINE_TABLES:
        return None  # P2 quarantine tables have no id column (the API returns null)
    QSEQ[table] += 1
    return QSEQ_START.get(table, 40) + QSEQ[table]


p1_state: dict[str, Any] = {
    "wm": {
        e["entity"]: {
            "last_value": at(FIRST_DAY - timedelta(1), 1, 6, 41),
            "last_run_id": FIRST_RUN_ID - 1,
            "updated_at": at(FIRST_DAY - timedelta(1), 1, 7, 2),
        }
        for e in P1P.entities
        if e["load_type"] == "watermark"
    },
    "silver": dict(P1_SILVER0),
    "bronze": dict(P1_BRONZE0),
    "vol": defaultdict(list),  # bronze counts of succeeded runs, newest first
    "metric": defaultdict(list),  # (entity, metric) -> [(run_id, value)] oldest first
    "pending_days": [],
    "dims": {"client": 5_370, "account": 4_501},
}
WM_HISTORY: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)


def p1_observe(
    r: dict[str, Any], counts: dict[str, int], merged: dict[str, int], silver_rows: bool
) -> None:
    """ctl.observation rows the way de_core.observe.checks writes them."""
    obs = []
    for ent in P1P.names:
        hist = p1_state["vol"][ent]
        fresh = round(rng.uniform(140, 610), 1)
        obs.append((ent, "freshness_s", fresh, 0.0, 900.0))
        if ent in counts and r["kind"] != "p1_rebuild":
            lo, hi = band(hist, 0.5)
            obs.append((ent, "volume", float(counts[ent]), lo, hi))
        if silver_rows and merged.get(ent):
            cm = P1P.colmaps[ent]
            pk = P1P.ent(ent)["primary_key"]
            refs = [c["target_column"] for c in cm if c["references"]]
            for c in pk:
                obs.append((ent, f"null_rate:{c}", 0.0, 0.0, 0.0))
            for c in refs:
                obs.append((ent, f"null_rate:{c}", 0.0, None, None))
            if any(c["target_column"] == "amount_czk" for c in cm):
                month_end = counts.get("transaction", 0) > 3000 and ent == "transaction"
                base = {"transaction": (2_150, 21_400), "loan": (139_000, 412_000)}.get(
                    ent, (3_010, 8_920)
                )
                for label, v in zip(("p50", "p95"), base, strict=True):
                    val = v * rng.uniform(0.9, 1.1)
                    if month_end:
                        val = v * (0.04 if label == "p50" else 0.62)
                    metric = f"{label}:amount_czk"
                    prior = [x for _, x in p1_state["metric"][(ent, metric)]][::-1]
                    lo, hi = band(prior, 0.5)
                    obs.append((ent, metric, round(val, 2), lo, hi))
    out = []
    for ent, metric, value, lo, hi in obs:
        breached = value is not None and (
            (lo is not None and value < lo) or (hi is not None and value > hi)
        )
        hist = p1_state["metric"][(ent, metric)]
        out.append(
            {
                "entity": ent,
                "metric": metric,
                "value": value,
                "expected_low": lo,
                "expected_high": hi,
                "breached": breached,
                "history": [{"run_id": rid, "value": v} for rid, v in hist[-10:]],
            }
        )
        hist.append((r["run_id"], value))
    r["obs"] = out


def p1_quarantine_for(r: dict[str, Any], counts: dict[str, int]) -> dict[str, list[str]]:
    """Which rows of this run's batch fail a quarantine rule: entity -> [rule short id]."""
    q: dict[str, list[str]] = defaultdict(list)
    n = counts.get("transaction", 0)
    if n:
        for _ in range(rng.choice([0, 1, 1, 2, 2, 3, 4])):
            q["transaction"].append(rng.choice(["T02", "T03", "T05", "T05"]))
    if r["kind"] == "p1_breach":
        q["loan"] = ["L01"]
    return q


def p1_run(r: dict[str, Any]) -> None:
    pid = P1
    kind = r["kind"]
    r["config_hash"] = P1_OLD_HASH if r["start"] < APPLIED_AT[P1] else CONFIG_HASH[P1]
    r["attempts"] = 1
    r["retries"] = 0
    clock = Clock(r, r["start"])
    params: dict[str, Any] = {
        "engine": True,
        "mode": r["mode"],
        "attempts": 1,
        "rebuild_layer": None,
        "backfill": None,
    }
    r["params"] = params
    if kind == "p1_skipped":
        params.clear()
        params.update({"engine": True, "mode": "skipped"})
        clock.step(
            "lock",
            9,
            status="skipped",
            rc=2,
            message="another run holds the pipeline lock",
        )
        r.update(status="skipped", rc=2, end=clock.t + timedelta(milliseconds=30))
        p1_state["pending_days"].append(replay_day(r["start"].date()))
        r["attempts"] = None
        r["retries"] = None
        return
    clock.step("lock", 11, message="pipeline lock taken")
    counts: dict[str, int] = {}
    windows: dict[str, str | None] = {}
    win_pairs: dict[str, tuple[datetime | None, datetime]] = {}
    if kind == "p1_rebuild":
        params["rebuild_layer"] = "gold"
    else:
        clock.step("schema_drift", rng.uniform(640, 1100), message="8 entities checked, 0 added")
        cutoff = clock.t + timedelta(milliseconds=380)
        if kind == "p1_backfill":
            bf_from, bf_to = r["backfill"]
            params["backfill"] = [iso(bf_from), iso(bf_to)]
            per_day = [p1_counts(replay_day(dd)) for dd in days(bf_from.date(), bf_to.date())]
            counts = {e: sum(c[e] for c in per_day) for e in P1P.names}
            counts["district"] = 77
        else:
            rdays = [*p1_state["pending_days"], replay_day(r["start"].date())]
            per_day = [p1_counts(rd) for rd in rdays]
            counts = {e: sum(c[e] for c in per_day) for e in P1P.names}
            counts["district"] = 77
        for ent in P1_EXTRACT_ORDER:
            e = P1P.ent(ent)
            n = counts[ent]
            if kind == "p1_backfill" and e["load_type"] == "watermark":
                low: datetime | None = r["backfill"][0]
                high = r["backfill"][1]
            elif e["load_type"] == "watermark":
                low = p1_state["wm"][ent]["last_value"]
                high = cutoff
            else:
                low, high = None, cutoff
            ref = f"src.{e['source_table']}[{iso(low) if low else '-inf'},{iso(high)}]"
            dur = 260 + n * 3.4 if ent == "transaction" else rng.uniform(70, 260)
            clock.step("extract_bronze", dur, entity=ent, rc=0 if n else 2, rows=n, message=ref)
            if e["load_type"] == "watermark":
                if kind != "p1_backfill":
                    windows[ent] = iso(high)
                win_pairs[ent] = (low, high)
            elif kind != "p1_backfill":
                windows[ent] = None  # the engine records full loads with no window high
        r["rows_read"] = sum(counts.values())
        r["rows_written"] = sum(counts.values())
        params["extracted"] = True
        params["windows"] = windows
    r["bronze"] = counts
    if kind == "p1_resumed":
        clock.wait(rng.uniform(0.4, 0.9))
        clock.step(
            "failed:transform",
            48_700,
            status="failed",
            rc=4,
            message=(
                "consuming input failed: server closed the connection unexpectedly\n\tThis"
                " probably means the server terminated abnormally before or while processing"
                " the request. (after 3 attempts)"
            ),
        )
        params["failed_step"] = "transform"
        clock.wait(301)
        params["attempts"] = 2
        params["resumed_at"] = iso(clock.t)
        r["attempts"] = 2
        clock.step("lock", 10, message="resumed, attempt 2")
        clock.wait(14.2)  # one transient retry inside the transform transaction
    q = p1_quarantine_for(r, counts) if counts else {}
    worst = 0
    merged: dict[str, int] = {}
    if kind != "p1_rebuild":
        for ent in P1_REF_ORDER:
            n = counts[ent]
            qs = q.get(ent, [])
            qn = len(qs)
            dups = rng.randint(0, 2) if ent == "transaction" and n else 0
            for rule in P1P.rules_of(ent):
                short = rule["rule_id"].split(".")[-1]
                rows = qs.count(short) if short in QREASONS else 0
                if short == "T01":
                    rows = dups
                elif short == "T06":
                    rows = round(n * rng.uniform(0.038, 0.052))
                elif short == "T07":
                    rows = round(n * rng.uniform(0.41, 0.47))
                elif short in ("D01a", "D01b"):
                    rows = 1
                elif short == "T04":
                    rows = rng.choice([0, 0, 0, 1])
                status = "succeeded"
                msg = {"action": rule["action"], "reason": rule.get("reason") or short}
                clock.step(
                    f"rule:{rule['rule_id']}",
                    rng.uniform(3, 30) + (n * 0.05 if ent == "transaction" else 0),
                    entity=ent,
                    status=status,
                    rc=None,
                    rows=rows,
                    message=json.dumps(msg),
                    gap_ms=1,
                )
                if rows:
                    r["quality"].append(
                        {
                            "entity": ent,
                            "rule_id": rule["rule_id"],
                            "kind": rule["kind"],
                            "severity": rule["severity"],
                            "action": rule["action"],
                            "rows": rows,
                        }
                    )
            share = qn / n if n else 0.0
            rc = 2 if not n else 3 if share > P1P.threshold else 1 if qn else 0
            worst = max(worst, rc if rc != 2 else 0)
            out_rows = n - qn - dups
            summary = {
                "rows_in": n,
                "fixed": dups,
                "deduplicated": dups,
                "quarantined": qn,
                "rows_out": out_rows,
                "quarantine_share": round(share, 6),
                "threshold": P1P.threshold,
            }
            clock.step(
                "validate",
                rng.uniform(15, 60),
                entity=ent,
                status="failed" if rc == 3 else "succeeded",
                rc=rc,
                rows=out_rows,
                message=json.dumps(summary),
            )
            if kind == "p1_backfill":
                inserted, updated = 0, round(out_rows * 0.31) if ent == "transaction" else 0
            elif ent == "district":
                inserted, updated = 0, 0
            else:
                inserted, updated = out_rows, 0 if ent != "account" else rng.randint(30, 90)
            if rc == 3:
                inserted = updated = 0
            merged[ent] = inserted + updated
            res = {
                "quarantined_target": 0,
                "staged": out_rows,
                "inserted": inserted,
                "updated": updated,
                "unchanged": max(0, out_rows - inserted - updated),
                "warnings": 0,
                "quarantine_share": round(share, 6),
                "reconciled": rc != 3,
            }
            clock.step(
                "silver_merge",
                rng.uniform(30, 90) + out_rows * 0.9,
                entity=ent,
                status="failed" if rc == 3 else "succeeded",
                rc=rc,
                rows=inserted + updated,
                message=json.dumps(res),
            )
            r["rows_quarantined"] += qn
            # quarantine rows and reconciliation
            for short in qs:
                table = P1P.ent(ent)["quarantine_table"]
                r["quarantine"].append(
                    {
                        "pipeline_id": pid,
                        "entity": ent,
                        "table": table,
                        "quarantine_id": next_qid(table),
                        "rule_id": f"{pid}.{short}",
                        "failed_rules": [f"{pid}.{short}"],
                        "status": "open",
                        "run_id": r["run_id"],
                        "quarantined_at": iso(clock.t),
                        "resolved_run_id": None,
                        "reason": QREASONS[short],
                    }
                )
            p1_state["silver"][ent] += inserted
            p1_state["bronze"][ent] += n
            avg = {"transaction": 5_812.4, "loan": 151_204.0, "standing_order": 3_280.5}.get(ent)
            amount_src = round(n * avg * rng.uniform(0.95, 1.05), 2) if avg and n else None
            amount_q = round(amount_src * qn / n, 2) if amount_src is not None and qn else 0.0
            recon = [
                {"layer": "src", "row_count": n, "amount_total": _money(amount_src)},
                {
                    "layer": "bronze",
                    "row_count": n,
                    "amount_total": _money(amount_src),
                    "matches_source": True,
                },
                {
                    "layer": "quarantine",
                    "row_count": qn,
                    "amount_total": _money(amount_q if avg and n else None),
                    "matches_source": None,
                },
                {
                    "layer": "silver",
                    "row_count": out_rows if rc != 3 else 0,
                    "amount_total": _money(
                        amount_src - amount_q if amount_src is not None and rc != 3 else None
                    ),
                    "matches_source": rc != 3,
                },
            ]
            recon[0]["matches_source"] = None
            if ent == "transaction" and rc != 3 and worst < 3:
                recon.append(
                    {
                        "layer": "gold",
                        "row_count": out_rows,
                        "amount_total": recon[3]["amount_total"],
                        "matches_source": True,
                    }
                )
            wp = win_pairs.get(ent)
            entity_row = {
                "entity": ent,
                "bronze_rows": n,
                "quarantined": qn,
                "reconciliation": recon,
                "window": {"from": iso(wp[0]), "to": iso(wp[1])}
                if wp and kind != "p1_backfill"
                else None,
                "watermark_after": None,
            }
            if entity_row["window"] is None:
                entity_row["window_note"] = "not_recorded"
            r["entities"].append(entity_row)
        r["entities"].sort(key=lambda e: P1_EXTRACT_ORDER.index(e["entity"]))
    if worst == 3:
        clock.step(
            "gold",
            2,
            status="skipped",
            rc=3,
            message="silver breached its quality threshold: gold not written",
        )
        clock.step(
            "watermark",
            1,
            status="skipped",
            rc=3,
            message="a step returned 3 or 4: the watermark stays",
        )
        # the transaction gold reconciliation row is absent: gold did not run
        for e in r["entities"]:
            e["reconciliation"] = [x for x in e["reconciliation"] if x["layer"] != "gold"]
    else:
        new_tx = merged.get("transaction", 0) if kind != "p1_rebuild" else 0
        nc, na = merged.get("client", 0), merged.get("account", 0)
        rebuild = kind == "p1_rebuild"
        p1_state["dims"]["client"] += nc
        p1_state["dims"]["account"] += na
        for stem, table in GOLD_DIMS:
            ins = {"030_dim_client": nc, "050_dim_account": na}.get(stem, 0)
            if rebuild:
                ins = {
                    "030_dim_client": p1_state["dims"]["client"],
                    "050_dim_account": p1_state["dims"]["account"],
                    "020_dim_district": 78,
                    "010_dim_date": 4_018,
                }.get(stem, 0)
            inf = 1 if stem == "040_inferred_owners" and rng.random() < 0.1 else 0
            clock.step(
                f"gold:{stem}",
                rng.uniform(25, 180) + ins * 0.4,
                entity=table,
                rows=ins + inf,
                message=f"inserted {ins}, updated 0, inferred {inf}",
            )
        silver_tx = p1_state["silver"]["transaction"]
        for stem, table in GOLD_FACTS:
            if rebuild:
                rows = {
                    "010_touched_transactions": silver_tx,
                    "040_fact_transaction_upsert": silver_tx,
                    "050_snapshot_ranges": p1_state["dims"]["account"],
                    "070_snapshot_insert": silver_tx * 3,
                    "080_fact_loan_upsert": p1_state["silver"]["loan"],
                    "095_agg_month_insert": p1_state["dims"]["account"] * 31,
                }.get(stem, 0)
            else:
                rows = {
                    "010_touched_transactions": new_tx,
                    "040_fact_transaction_upsert": new_tx,
                    "045_fact_transaction_realign": rng.randint(0, 3),
                    "050_snapshot_ranges": min(new_tx, rng.randint(380, 470)),
                    "060_snapshot_delete": min(new_tx, rng.randint(380, 470)),
                    "070_snapshot_insert": min(new_tx, rng.randint(380, 470)),
                    "080_fact_loan_upsert": merged.get("loan", 0),
                    "090_agg_month_delete": rng.randint(350, 460),
                    "095_agg_month_insert": rng.randint(350, 460),
                }.get(stem, 0)
            clock.step(
                f"gold:{stem}",
                rng.uniform(20, 120) + rows * (0.02 if rebuild else 0.35),
                entity=table,
                rows=rows,
                message=f"rows {rows}",
            )
        if r["mode"] == "incremental":
            moved = sum(1 for v in windows.values() if v is not None)
            clock.step("watermark", 6, rows=moved, message=f"{moved} entities advanced")
            for ent, high in windows.items():
                if high is None:
                    continue
                prev = p1_state["wm"][ent]
                WM_HISTORY[(pid, ent)].append(
                    {
                        "run_id": r["run_id"],
                        "from": iso(prev["last_value"]),
                        "to": high,
                        "ended_at": None,
                    }
                )
                p1_state["wm"][ent] = {
                    "last_value": datetime.fromisoformat(high or ""),
                    "last_run_id": r["run_id"],
                    "updated_at": clock.t,
                }
                for e in r["entities"]:
                    if e["entity"] == ent:
                        e["watermark_after"] = high
            p1_state["pending_days"] = []
    if worst == 3 and r["mode"] == "incremental":
        p1_state["pending_days"].append(replay_day(r["start"].date()))
    p1_observe(r, counts, merged, worst != 3)
    breached = sum(1 for o in r["obs"] if o["breached"])
    clock.step(
        "observe",
        rng.uniform(180, 420),
        rows=len(r["obs"]),
        message=f"{len(r['obs'])} observations, {breached} breached",
    )
    params["retries"] = {"transform": 1} if kind == "p1_resumed" else {}
    r["retries"] = sum(params["retries"].values())
    if worst == 3:
        r.update(status="failed", rc=3, failed_step="validate")
    else:
        r.update(status="succeeded", rc=1 if r["rows_quarantined"] else 0)
        if kind == "p1_resumed":
            r["failed_step"] = "transform"
        for ent, c in counts.items():
            p1_state["vol"][ent].insert(0, float(c))
    r["end"] = clock.t + timedelta(milliseconds=40)
    for h in WM_HISTORY.values():
        for x in h:
            if x["run_id"] == r["run_id"]:
                x["ended_at"] = iso(r["end"])


def _money(v: float | None) -> str | None:
    return None if v is None else f"{v:.2f}"


# ------------------------------------------------------------------------------------ P2
P2_SILVER0 = {
    (CFPB, "complaint"): 9_214_883,
    (DLD, "transaction"): 1_482_906,
    (DLD, "project"): 2_941,
    (DLD, "broker"): 9_872,
    (FDIC, "institution"): 27_859,
    (FDIC, "financials"): 120_906,
    (FDIC, "history"): 41_233,
}
p2_silver = dict(P2_SILVER0)
p2_bronze = {k: int(v * (1.9 if k[0] == CFPB else 1.3)) for k, v in P2_SILVER0.items()}
DLD_QREASON = {
    "L01": "amount or size is not above zero",
    "L05": "completed percentage outside 0 to 100",
}


def p2_load(r: dict[str, Any]) -> None:
    pid, ent = r["pipeline_id"], r["entity"]
    p = PIPES[pid]
    d: date = r["day"]
    clock = Clock(r, r["start"])
    mode = {CFPB: "api", DLD: "files", FDIC: "api"}[pid]
    params: dict[str, Any] = {"entity": ent, "mode": mode, "step": "load"}
    if pid in (CFPB, DLD):
        start_day = d - timedelta(1)
        params["interval_start"] = iso(at(start_day, 0, 0))
        params["interval_end"] = iso(at(d, 0, 0))
    r["params"] = params
    outcome = r.get("outcome")
    n = 0
    q_rules: list[str] = []
    warn: dict[str, int] = {}
    if pid == CFPB:
        if r.get("interval"):
            n = 0 if outcome in ("no_new_data", "failed", "running") else rng.randint(6_900, 8_300)
        else:
            n = rng.randint(204_000, 231_000)
        q_rules = ["C02"] * (rng.randint(4, 38) if n and not r.get("interval") else 0)
        calls = (n // 1000) + 6 if n else 4
        extract_ms = (r.get("dur_min", 4.2) * 60_000 * 0.62) if n else rng.uniform(4_000, 9_000)
        msg = f"{mode}: {calls} http calls"
    elif pid == DLD:
        has = r["has_file"]
        n = (
            {
                "transaction": rng.randint(560, 1_120) * (2 if d == date(2026, 12, 12) else 1),
                "project": rng.randint(2_930, 2_960),
                "broker": rng.randint(9_860, 9_900),
            }[ent]
            if has
            else 0
        )
        if ent == "transaction" and n:
            q_rules = ["L01"] * rng.randint(1, 6)
            warn = {"L03": rng.randint(2, 14), "L04": rng.randint(30, 80)}
        if ent == "project" and n and rng.random() < 0.5:
            q_rules = ["L05"]
        if ent == "broker" and n:
            warn = {"L06": rng.randint(0, 3)}
        extract_ms = rng.uniform(900, 2_400) + n * 2.2
        files = 2 if d == date(2026, 12, 12) and ent == "transaction" else 1 if n else 0
        msg = f"{mode}: 0 http calls ({files} file{'s' if files != 1 else ''})"
    else:
        if ent == "institution":
            n = 27_859 + (d - FIRST_DAY).days // 7
        elif ent == "history":
            n = rng.randint(80, 290)
        else:
            n = 4_412 if d == date(2026, 11, 30) else 0
        if ent == "financials" and n:
            q_rules = ["F02"]
        extract_ms = rng.uniform(1_500, 3_000) + n * 1.1
        msg = f"{mode}: {max(1, n // 10_000 + 1) if n else 1} http calls"
    if outcome == "running":
        r.update(status="running", rc=None, end=None)
        r["attempts"] = None
        r["entities"] = [
            {
                "entity": ent,
                "bronze_rows": None,
                "quarantined": None,
                "reconciliation": [],
                "window": {"from": params.get("interval_start"), "to": params.get("interval_end")},
                "watermark_after": None,
            }
        ]
        return
    if outcome == "failed":
        if r.get("dur_min"):  # a backfill interval: the run lasts as long as its interval row says
            clock.wait(r["dur_min"] * 60 - 0.05)
        else:
            clock.wait(extract_ms / 1000 if pid == DLD else rng.uniform(95, 180))
        err = (
            "ParserError: Error tokenizing data. C error: Expected 26 fields in line 18233,"
            " saw 27 (data/landing/dld/transactions/transactions_2026-12-10.csv)"
            if pid == DLD
            else "HTTPStatusError: Server error '504 Gateway Timeout' for url"
            " 'https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/'"
            " (after 5 attempts)"
        )
        r["steps"].append(
            {
                "step_no": 2,
                "step": "error",
                "entity": ent,
                "status": "failed",
                "return_code": 4,
                "rows": None,
                "message": err,
                "started_at": iso(clock.t, precise=True),
                "ended_at": iso(clock.t + timedelta(milliseconds=3), precise=True),
                "duration_ms": 3,
                "_s": clock.t,
                "_e": clock.t,
            }
        )
        r.update(status="failed", rc=4, end=clock.t + timedelta(milliseconds=20))
        r["failed_step"] = "error"
        r["entities"] = [
            {
                "entity": ent,
                "bronze_rows": None,
                "quarantined": None,
                "reconciliation": [],
                "window": {"from": params.get("interval_start"), "to": params.get("interval_end")}
                if "interval_start" in params
                else None,
                "watermark_after": None,
            }
        ]
        if "interval_start" not in params:
            r["entities"][0]["window_note"] = "not_recorded"
        return
    clock.step("extract", extract_ms, entity=ent, rc=0 if n else 2, rows=n, message=msg, gap_ms=60)
    p2_bronze[(pid, ent)] += n
    r["rows_read"] = n
    r["bronze"] = {ent: n}
    if not n:
        r.update(status="succeeded", rc=2, end=clock.t + timedelta(milliseconds=25))
        first = "file" if pid == DLD else "api"
        r["entities"] = [
            {
                "entity": ent,
                "bronze_rows": 0,
                "quarantined": 0,
                "reconciliation": [
                    {"layer": first, "row_count": 0, "amount_total": None, "matches_source": None},
                    {
                        "layer": "bronze",
                        "row_count": 0,
                        "amount_total": None,
                        "matches_source": True,
                    },
                ],
                "window": {"from": params.get("interval_start"), "to": params.get("interval_end")}
                if "interval_start" in params
                else None,
                "watermark_after": None,
            }
        ]
        if "interval_start" not in params:
            r["entities"][0]["window_note"] = "not_recorded"
    else:
        qn = len(q_rules)
        dups = rng.randint(0, 40) if pid == CFPB else 0
        staged = n - qn - dups
        if pid == CFPB:
            merged = rng.randint(6_200, 11_400) if not r.get("interval") else rng.randint(30, 240)
        elif pid == FDIC and ent == "institution":
            merged = rng.randint(22, 71)
        elif pid == DLD and ent in ("project", "broker"):
            merged = rng.randint(6, 40)
        else:
            merged = staged
        merged = min(merged, staged)
        inserted = merged if pid in (DLD, FDIC) and ent in ("transaction", "history") else 0
        p2_silver[(pid, ent)] += inserted if pid != CFPB else rng.randint(5_800, 7_900) // 6
        rc = 1 if qn else 0
        clock.step(
            "silver",
            rng.uniform(800, 2_400) + staged * 0.12,
            entity=ent,
            rc=rc,
            rows=merged,
            message=f"staged {staged}, quarantined {qn}, duplicates {dups}",
        )
        r.update(status="succeeded", rc=rc, end=clock.t + timedelta(milliseconds=30))
        r["rows_written"] = merged
        r["rows_quarantined"] = qn
        first = "file" if pid == DLD else "api"
        r["entities"] = [
            {
                "entity": ent,
                "bronze_rows": n,
                "quarantined": qn,
                "reconciliation": [
                    {"layer": first, "row_count": n, "amount_total": None, "matches_source": None},
                    {
                        "layer": "bronze",
                        "row_count": n,
                        "amount_total": None,
                        "matches_source": True,
                    },
                    {
                        "layer": "quarantine",
                        "row_count": qn,
                        "amount_total": None,
                        "matches_source": None,
                    },
                    {
                        "layer": "silver",
                        "row_count": staged,
                        "amount_total": None,
                        "matches_source": staged + qn + dups == n,
                    },
                ],
                "window": {"from": params.get("interval_start"), "to": params.get("interval_end")}
                if "interval_start" in params
                else None,
                "watermark_after": None,
            }
        ]
        if "interval_start" not in params:
            r["entities"][0]["window_note"] = "not_recorded"
        for rule in p.rules_of(ent):
            short = rule["rule_id"].split(".")[-1]
            rows = q_rules.count(short) if rule["action"] == "quarantine" else warn.get(short, 0)
            if rows:
                r["quality"].append(
                    {
                        "entity": ent,
                        "rule_id": rule["rule_id"],
                        "kind": rule["kind"],
                        "severity": rule["severity"],
                        "action": rule["action"],
                        "rows": rows,
                    }
                )
        for short in q_rules:
            rule = next(x for x in p.rules_of(ent) if x["rule_id"].endswith("." + short))
            table = p.ent(ent)["quarantine_table"]
            r["quarantine"].append(
                {
                    "pipeline_id": pid,
                    "entity": ent,
                    "table": table,
                    "quarantine_id": next_qid(table),
                    "rule_id": rule["rule_id"],
                    "failed_rules": [rule["rule_id"]],
                    "status": "open",
                    "run_id": r["run_id"],
                    "quarantined_at": iso(clock.t),
                    "resolved_run_id": None,
                    "reason": rule.get("reason"),
                }
            )
    if r.get("dur_min") and r["end"] is not None:
        r["end"] = max(r["end"], r["start"] + timedelta(minutes=r["dur_min"]))


GOLD_ROWS = {
    "gold.fact_complaint": (6_000, 11_000),
    "gold.agg_complaint_month": (180, 420),
    "gold.fact_property_transaction": (560, 1_120),
    "gold.agg_dubai_mortgage_month": (40, 90),
    "silver.dld_developer": (0, 6),
    "gold.bank_quarter": (4_412, 4_412),
}


def p2_gold(r: dict[str, Any], loads: list[dict[str, Any]]) -> None:
    pid = r["pipeline_id"]
    p = PIPES[pid]
    r["params"] = {"step": "gold"}
    landed = sum(x["rows_written"] for x in loads)
    if r.get("after") and loads:
        r["start"] = max(x["end"] for x in loads if x["end"]) + timedelta(seconds=rng.uniform(4, 9))
    clock = Clock(r, r["start"])
    if not landed:
        clock.wait(0.12)
        r.update(status="succeeded", rc=2, end=clock.t)
        r["params"]["silver_max_run_id"] = r["run_id"] - rng.randint(3, 9)
        return
    total = 0
    for g in p.cfg.get("gold", []):
        lo, hi = GOLD_ROWS[g["table"]]
        rows = rng.randint(lo, hi)
        if g["table"] == "gold.fact_complaint":
            rows = min(rows, landed)
        if g["table"] == "gold.fact_property_transaction":
            rows = min(landed, rows)
        if g["table"] == "gold.bank_quarter" and not any(
            x["entity"] == "financials" and x["rows_written"] for x in loads
        ):
            rows = rng.randint(20, 70)
        total += rows
        clock.step("gold", rng.uniform(400, 2_600) + rows * 0.6, entity=g["table"], rows=rows)
    r["params"]["silver_max_run_id"] = max(x["run_id"] for x in loads)
    r.update(status="succeeded", rc=0, end=clock.t + timedelta(milliseconds=30), rows_written=total)
    if r.get("dur_min"):
        r["end"] = max(r["end"], r["start"] + timedelta(minutes=r["dur_min"]))


# simulate in order
pending_loads: dict[tuple[str, date, bool], list[dict[str, Any]]] = defaultdict(list)
for r in RUNS:
    if r["pipeline_id"] == P1:
        p1_run(r)
for r in sorted(RUNS, key=lambda x: (bool(x.get("after_refresh")), x["start"])):
    if r["kind"] == "api_load":
        if r.get("after_refresh"):
            sibs = [
                x
                for x in RUNS
                if x["pipeline_id"] == FDIC
                and x.get("day") == r["day"]
                and x["kind"] == "api_load"
                and x is not r
                and x["entity"] != "financials"
            ]
            r["start"] = max(x["end"] for x in sibs) + timedelta(seconds=rng.uniform(3, 8))
        p2_load(r)
        pending_loads[(r["pipeline_id"], r["day"], bool(r.get("interval")))].append(r)
for r in RUNS:
    if r["kind"] == "api_gold":
        key = (r["pipeline_id"], r["day"], bool(r.get("interval")))
        p2_gold(r, pending_loads[key])

# timing fixups can change order; keep run ids in creation order (ids follow insert time)
for r in RUNS:
    finish_attempts(r["steps"])
    if r["status"] != "running" and r["end"] is None:
        r["end"] = r["start"] + timedelta(seconds=1)


# ------------------------------------------------------------------------------------ quarantine
# Lifecycle: T05 (future date) and C02 (date after interval end) clear on the next run of the
# pipeline; T03 rows were reprocessed after the code fix on 4 Dec; some L01 rows were discarded.
QUAR: list[dict[str, Any]] = [q for r in RUNS for q in r["quarantine"]]
next_run_of: dict[int, int] = {}
for pid in SPECS:
    ids = [r["run_id"] for r in RUNS if r["pipeline_id"] == pid and r["kind"] != "api_gold"]
    for a, b in itertools.pairwise(ids):
        next_run_of[a] = b
for q in QUAR:
    short = (q["rule_id"] or "").split(".")[-1]
    qt = datetime.fromisoformat(q["quarantined_at"])
    age_days = (NOW - qt).days
    nxt = next_run_of.get(q["run_id"])
    if short in ("T05", "C02") and nxt:
        same_entity = BY_ID[nxt]["pipeline_id"] == q["pipeline_id"]
        if same_entity and BY_ID[nxt]["status"] == "succeeded":
            q["status"], q["resolved_run_id"] = "resolved", nxt
    elif short == "T03" and qt < at(date(2026, 12, 4), 0, 0):
        q["status"], q["resolved_run_id"] = "resolved", 3_002
    elif short == "L01" and q["pipeline_id"] == P1:
        nxt9 = [
            r for r in RUNS if r["pipeline_id"] == P1 and r["start"].date() == date(2026, 12, 9)
        ]
        q["status"], q["resolved_run_id"] = "resolved", nxt9[0]["run_id"]
    elif (short == "L01" and age_days > 12 and rng.random() < 0.6) or (
        short == "T02" and age_days > 20 and rng.random() < 0.5
    ):
        q["status"] = "discarded"


# ------------------------------------------------------------------------------------ row data
def _pick(seq: list[Any]) -> Any:
    return rng.choice(seq)


CZ_BANKS = ["AB", "CD", "EF", "GH", "IJ", "KL", "MN", "OP", "QR", "ST", "UV", "WX", "YZ"]
OPS = ["VKLAD", "PREVOD Z UCTU", "VYBER", "PREVOD NA UCET", "VYBER KARTOU", ""]
KSYM = ["", "", "SIPO", "SLUZBY", "UROK", "POJISTNE", "UVER", "SANKC. UROK", "DUCHOD"]
AREAS = [
    "Business Bay",
    "Jumeirah Village Circle",
    "Dubai Marina",
    "Al Barsha South Fourth",
    "Dubai Hills",
    "Palm Jumeirah",
    "Al Furjan",
    "Arjan",
    "Downtown Dubai",
    "Damac Hills 2",
]
PRODUCTS = [
    (
        "Credit reporting or other personal consumer reports",
        "Credit reporting",
        "Incorrect information on your report",
        "Information belongs to someone else",
    ),
    ("Debt collection", "Other debt", "Attempts to collect debt not owed", "Debt was paid"),
    (
        "Checking or savings account",
        "Checking account",
        "Managing an account",
        "Deposits and withdrawals",
    ),
    (
        "Credit card",
        "General-purpose credit card or charge card",
        "Problem with a purchase shown on your statement",
        "Credit card company isn't resolving",
    ),
    ("Mortgage", "Conventional home mortgage", "Trouble during payment process", None),
]
COMPANIES = [
    "EQUIFAX, INC.",
    "TRANSUNION INTERMEDIATE HOLDINGS, INC.",
    "Experian Information Solutions Inc.",
    "JPMORGAN CHASE & CO.",
    "CAPITAL ONE FINANCIAL CORPORATION",
    "BANK OF AMERICA, NATIONAL ASSOCIATION",
    "WELLS FARGO & COMPANY",
]
STATES = ["CA", "FL", "TX", "GA", "NY", "IL", "PA", "NC", "OH", "NJ"]
BANKS = [
    ("JPMorgan Chase Bank, National Association", "Columbus", "OH", "N"),
    ("Bank of America, National Association", "Charlotte", "NC", "N"),
    ("First Citizens Bank & Trust Company", "Raleigh", "NC", "NM"),
    ("Farmers & Merchants Bank of Long Beach", "Long Beach", "CA", "SM"),
    ("Bank of the Ozarks", "Little Rock", "AR", "NM"),
    ("Citizens State Bank", "Moundridge", "KS", "NM"),
]


def value(pid: str, ent: str, col: str, i: int, rd: date) -> Any:
    """A realistic value for a source or target column."""
    if pid == P1:
        if col == "trans_id":
            return 1_041_000 + (rd - date(1996, 1, 1)).days * 640 + i * 3 + rng.randint(0, 2)
        if col in ("account_id",):
            return rng.randint(1, 11_382)
        if col == "client_id":
            return 4_100 + i * 7 + rng.randint(0, 6)
        if col == "disp_id":
            return 4_120 + i * 7
        if col in ("loan_id",):
            return 6_800 + i
        if col == "card_id":
            return 1_180 + i
        if col == "order_id":
            return 33_900 + i
        if col == "district_id":
            return rng.randint(1, 77)
        if col in ("trans_date", "opened_date", "granted_date", "issued_date"):
            return rd.isoformat()
        if col == "type" and ent == "transaction":
            return _pick(["PRIJEM", "VYDAJ", "VYDAJ", "VYBER"])
        if col == "type" and ent == "card":
            return _pick(["classic", "classic", "junior", "gold"])
        if col == "type" and ent == "disposition":
            return _pick(["OWNER", "OWNER", "DISPONENT"])
        if col == "operation":
            return _pick(OPS)
        if col in ("amount", "amount_czk"):
            return (
                round(rng.lognormvariate(7.6, 1.2), 2)
                if ent != "loan"
                else rng.choice([96_396.0, 165_960.0, 127_080.0, 52_788.0, 301_200.0])
            )
        if col in ("balance", "balance_czk", "current_balance", "current_balance_czk"):
            return round(rng.uniform(400, 92_000), 2)
        if col == "k_symbol":
            return _pick(KSYM)
        if col in ("bank", "bank_to"):
            return _pick(["", *CZ_BANKS])
        if col in ("account", "account_to"):
            return str(rng.randint(10_000_000, 99_999_999))
        if col == "birth_number":
            return f"{rng.randint(30, 78)}{rng.randint(1, 62):02d}{rng.randint(1, 28):02d}"
        if col == "frequency":
            return _pick(["POPLATEK MESICNE", "POPLATEK MESICNE", "POPLATEK TYDNE"])
        if col == "duration":
            return _pick([12, 24, 36, 48, 60])
        if col == "payments":
            return round(rng.uniform(1_100, 9_800), 2)
        if col == "status":
            return _pick(["A", "C", "C", "B", "D"])
        if col == "updated_at":
            return iso(
                at(
                    rd + timedelta(days=(REPLAY_START - date(1996, 1, 1)).days),
                    1,
                    0,
                    rng.randint(0, 59),
                )
            )
        if col == "name":
            return _pick(["Hl.m. Praha", "Benesov", "Beroun", "Kladno", "Kolin", "Pribram"])
        if col == "region":
            return _pick(["Prague", "central Bohemia", "south Bohemia", "west Bohemia"])
        if col in ("unemp_rate_95", "crimes_95"):
            return "?" if i == 68 else str(rng.randint(1, 900))
        return rng.randint(1, 2_000)
    if pid == CFPB:
        prod = PRODUCTS[i % len(PRODUCTS)]
        m = {
            "complaint_id": 11_402_331 - i * 13,
            "date_received": (NOW.date() - timedelta(rng.randint(1, 30))).isoformat(),
            "date_sent_to_company": (NOW.date() - timedelta(rng.randint(0, 3))).isoformat(),
            "product": prod[0],
            "sub_product": prod[1],
            "issue": prod[2],
            "sub_issue": prod[3],
            "consumer_complaint_narrative": None if i % 3 else "I disputed this account ...",
            "company_public_response": None if i % 4 else "Company has responded to the consumer",
            "company": _pick(COMPANIES),
            "company_name": _pick(COMPANIES),
            "state": _pick(STATES),
            "zip_code": f"{rng.randint(100, 999)}XX",
            "tags": None if i % 5 else "Servicemember",
            "consumer_consent_provided": _pick(["Consent provided", "N/A", "Consent not provided"]),
            "submitted_via": "Web",
            "company_response_to_consumer": _pick(["In progress", "Closed with explanation"]),
            "timely_response": "Yes",
            "consumer_disputed": "N/A",
        }
        return m.get(col, "")
    if pid == DLD:
        area = _pick(AREAS)
        m = {
            "dld_key": f"{_pick([11, 102, 41])}-{rng.randint(1000, 99999)}-2026",
            "dld_key_is_hash": False,
            "instance_date_iso": (NOW.date() - timedelta(1)).isoformat(),
            "procedure_id": _pick([11, 102, 41, 13]),
            "procedure_name_en": _pick(
                ["Sell", "Sell - Pre registration", "Mortgage Registration"]
            ),
            "trans_group_en": _pick(["Sales", "Sales", "Mortgages", "Gifts"]),
            "property_type_en": _pick(["Unit", "Unit", "Villa", "Land"]),
            "property_sub_type_en": _pick(["Flat", "Flat", "Villa", "Hotel Apartment"]),
            "property_usage_en": "Residential",
            "reg_type_en": _pick(["Off-Plan Properties", "Existing Properties"]),
            "is_off_plan": _pick(["true", "false"]),
            "area_id": rng.randint(300, 700),
            "area_name_en": area,
            "area_name_ar": "",
            "building_name_en": _pick(["Binghatti Hills", "Sobha Hartland II", "Azizi Venice", ""]),
            "project_number": rng.randint(2_000, 3_400),
            "project_name_en": _pick(["BINGHATTI HILLS", "SOBHA ONE", "AZIZI VENICE 7"]),
            "master_project_en": _pick(["Dubai Hills Estate", "Jumeirah Village", ""]),
            "rooms_en": _pick(["Studio", "1 B/R", "2 B/R", "3 B/R"]),
            "has_parking": _pick(["1", "1", "0"]),
            "procedure_area": round(rng.uniform(38, 240), 2),
            "actual_worth": round(rng.uniform(650_000, 4_800_000), 2),
            "meter_sale_price": round(rng.uniform(9_000, 32_000), 2),
            "no_of_parties_role_1": 1,
            "no_of_parties_role_2": 1,
            "no_of_parties_role_3": 0,
            "project_number_p": rng.randint(2_000, 3_400),
            "project_name": _pick(["SOBHA ONE", "BINGHATTI HILLS", "AZIZI VENICE 7"]),
            "developer_number": rng.randint(100, 2_000),
            "developer_name": _pick(
                ["SOBHA LLC", "BINGHATTI DEVELOPERS FZE", "AZIZI DEVELOPMENTS"]
            ),
            "start_date_iso": "2024-03-01",
            "end_date_iso": "2027-06-30",
            "project_status": _pick(["ACTIVE", "ACTIVE", "FINISHED", "NOT_STARTED"]),
            "project_type": "Normal",
            "project_value": round(rng.uniform(1e8, 1.5e9), 2),
            "escrow_account_number": str(rng.randint(10**11, 10**12 - 1)),
            "completed": round(rng.uniform(0, 100), 2),
            "broker_number": rng.randint(10_000, 80_000),
            "broker_name_en": _pick(["Aisha Rahman", "Rohan Mehta", "Olga Petrova", "Omar Saleh"]),
            "real_estate_office_name_en": _pick(["Betterhomes LLC", "Allsopp & Allsopp"]),
            "phone": "+97150" + str(rng.randint(1_000_000, 9_999_999)),
            "email": "agent@example.ae",
        }
        return m.get(col)
    bank = BANKS[i % len(BANKS)]
    m = {
        "cert": [628, 3510, 11063, 16068, 110, 5486][i % 6] + i * 31,
        "name": bank[0],
        "address": f"{rng.randint(10, 999)} Main Street",
        "city": bank[1],
        "stalp": bank[2],
        "zip": f"{rng.randint(10_000, 99_999)}",
        "active": 1,
        "estymd": "1934-01-01",
        "bkclass": bank[3],
        "offices": rng.randint(1, 4_800),
        "webaddr": "www.example-bank.com",
        "dateupdt": (NOW.date() - timedelta(rng.randint(1, 40))).isoformat(),
        "repdte": "20260930",
        "asset": rng.randint(80_000, 4_200_000_000),
        "dep": rng.randint(60_000, 2_900_000_000),
        "netinc": rng.randint(-800, 9_000_000),
        "changecode": _pick(["223", "520", "810"]),
        "changecode_desc": _pick(["Merger - Without Assistance", "Name Change", "Branch Opening"]),
        "effdate": (NOW.date() - timedelta(rng.randint(3, 20))).isoformat(),
        "procdate": (NOW.date() - timedelta(rng.randint(1, 6))).isoformat(),
        "instname": bank[0],
    }
    return m.get(col)


def src_type(pid: str, ent: str, col: str) -> str:
    for c in PIPES[pid].colmaps[ent]:
        if col in c["source_columns"] and len(c["source_columns"]) == 1:
            return c["target_type"] or "text"
    return "timestamptz" if col == "updated_at" else "text"


SOURCE_MODE = {CFPB: "api", DLD: "files", FDIC: "api"}
META = [
    ("_run_id", "bigint"),
    ("_ingested_at", "timestamptz"),
    ("_source_ref", "text"),
    ("_row_hash", "char(64)"),
    ("_src_updated_at", "timestamptz"),
]


def as_api_value(v: Any, col_type: str) -> Any:
    """psycopg returns numeric as Decimal and the API sends it as a string ("1000.00")."""
    if isinstance(v, (int, float)) and not isinstance(v, bool) and col_type.startswith("numeric"):
        scale = int(col_type.split(",")[1].rstrip(")")) if "," in col_type else 2
        return f"{v:.{scale}f}"
    return v


def finish_page(page: dict[str, Any], table: str | None, estimated: bool) -> dict[str, Any]:
    types = {c["name"]: c["type"] for c in page["columns"]}
    page["items"] = [
        {k: as_api_value(v, types.get(k, "text")) for k, v in row.items()} for row in page["items"]
    ]
    page["table"] = table
    page["estimated"] = estimated
    return page


def mask(v: Any, pii: bool) -> Any:
    return "•••" if pii and v not in (None, "") else v


def bronze_rows(
    r: dict[str, Any], ent: str, n_total: int, count: int, latest_first: bool = False
) -> dict[str, Any]:
    pid = r["pipeline_id"]
    p = PIPES[pid]
    cols = p.source_columns(ent)
    pii = p.pii_sources(ent)
    rd = replay_day(r["start"].date()) if pid == P1 else r["start"].date()
    ref = next(
        (
            s["message"]
            for s in r["steps"]
            if s["entity"] == ent and s["step"].startswith("extract")
        ),
        None,
    )
    items = []
    for i in range(count):
        row: dict[str, Any] = {c: mask(value(pid, ent, c, i, rd), c in pii) for c in cols}
        row["_run_id"] = r["run_id"]
        row["_ingested_at"] = iso(r["start"] + timedelta(seconds=3 + i * 0.01))
        row["_source_ref"] = ref if pid == P1 else f"{pid}.{SOURCE_MODE[pid]}"
        row["_row_hash"] = h64(pid, ent, r["run_id"], i)
        row["_src_updated_at"] = row.get("updated_at") or iso(r["start"] - timedelta(hours=6))
        items.append(row)
    columns = [{"name": c, "type": src_type(pid, ent, c), "pii": c in pii} for c in cols]
    columns += [{"name": n, "type": t, "pii": False} for n, t in META]
    return {
        "items": items,
        "total": n_total,
        "page": 1,
        "page_size": ROWS_PAGE,
        "columns": columns,
        "pii_masked": True,
    }


def quarantine_rows(qrows: list[dict[str, Any]], total: int) -> dict[str, Any]:
    if not qrows:
        return {
            "items": [],
            "total": 0,
            "page": 1,
            "page_size": ROWS_PAGE,
            "columns": [],
            "pii_masked": True,
        }
    q0 = qrows[0]
    pid, ent = q0["pipeline_id"], q0["entity"]
    p = PIPES[pid]
    cols = p.source_columns(ent)
    pii = p.pii_sources(ent)
    r = BY_ID[q0["run_id"]]
    rd = replay_day(r["start"].date()) if pid == P1 else r["start"].date()
    items = []
    for i, q in enumerate(qrows[:ROWS_PAGE]):
        row: dict[str, Any] = {
            k: q[k]
            for k in (
                "quarantine_id",
                "rule_id",
                "reason",
                "failed_rules",
                "status",
                "run_id",
                "quarantined_at",
                "resolved_run_id",
            )
        }
        if q["quarantine_id"] is None:
            del row["quarantine_id"]
        for c in cols:
            row[c] = mask(value(pid, ent, c, i + 40, rd), c in pii)
        short = (q["rule_id"] or "").split(".")[-1]
        if short == "T02":
            row["amount"] = -round(rng.uniform(10, 900), 2)
        if short == "T03":
            row["type"] = "PREVOD"
        if short == "L01" and pid == P1:
            row["status"] = "E"
        if short == "L01" and pid == DLD:
            row["actual_worth"] = 0
        if short == "F02":
            row["asset"] = -1_204
        for k, v in q["key"].items():
            src = next(
                (c["source_columns"][0] for c in p.colmaps[ent] if c["target_column"] == k), k
            )
            row[src] = v
        items.append(row)
    meta = [
        *([("quarantine_id", "bigint")] if q0["quarantine_id"] is not None else []),
        ("rule_id", "text"),
        ("reason", "text"),
        ("failed_rules", "text[]"),
        ("status", "text"),
        ("run_id", "bigint"),
        ("quarantined_at", "timestamptz"),
        ("resolved_run_id", "bigint"),
    ]
    columns = [{"name": n, "type": t, "pii": False} for n, t in meta]
    columns += [{"name": c, "type": src_type(pid, ent, c), "pii": c in pii} for c in cols]
    return {
        "items": items,
        "total": total,
        "page": 1,
        "page_size": ROWS_PAGE,
        "columns": columns,
        "pii_masked": True,
    }


def silver_rows(pid: str, ent: str, total: int, recent: list[dict[str, Any]]) -> dict[str, Any]:
    p = PIPES[pid]
    cm = p.colmaps[ent]
    items = []
    run = recent[0] if recent else RUNS[-1]
    rd = replay_day(run["start"].date()) if pid == P1 else run["start"].date()
    for i in range(ROWS_PAGE):
        src_vals: dict[str, Any] = {}
        row: dict[str, Any] = {}
        for c in cm:
            s0 = c["source_columns"][0]
            v = src_vals.setdefault(s0, value(pid, ent, s0, i, rd))
            t = c["transform"] or ""
            if t.startswith("code_map(trans_direction)"):
                v = {"PRIJEM": "credit", "VYDAJ": "debit", "VYBER": "debit"}.get(v, v)
            elif t.startswith("code_map(operation)"):
                v = {
                    "VKLAD": "cash deposit",
                    "PREVOD Z UCTU": "collection from another bank",
                    "VYBER": "cash withdrawal",
                    "PREVOD NA UCET": "remittance to another bank",
                    "VYBER KARTOU": "card withdrawal",
                    "": "none",
                }.get(v, v)
            elif t.startswith("code_map(k_symbol)"):
                v = {
                    "": "unspecified",
                    "SIPO": "household",
                    "SLUZBY": "statement",
                    "UROK": "interest credited",
                    "POJISTNE": "insurance payment",
                    "UVER": "loan payment",
                    "SANKC. UROK": "sanction interest",
                    "DUCHOD": "old-age pension",
                }.get(v, v)
            elif t == "signed_amount":
                v = src_vals.get("amount")
            elif t.startswith("blank"):
                v = v or None
            elif t.startswith("is_question_mark"):
                v = v == "?"
            elif t.startswith("question_mark"):
                v = None if v == "?" else v
            elif t.startswith("in_set"):
                v = v in t[7:-1].split("|")
            elif t == "sha256":
                v = h64(pid, ent, i)
            elif t.startswith("scale"):
                v = v * 1000 if isinstance(v, int) else v
            elif t.startswith("birth_number_to_date"):
                v = f"{rng.randint(1958, 2004)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}"
            elif t == "birth_number_to_gender":
                v = _pick(["F", "M"])
            row[c["target_column"]] = mask(v, c["is_pii"])
        row["_run_id"] = recent[i % len(recent)]["run_id"] if recent else None
        row["_src_updated_at"] = iso(run["start"] - timedelta(minutes=i))
        items.append(row)
    columns = [
        {"name": c["target_column"], "type": c["target_type"] or "text", "pii": c["is_pii"]}
        for c in cm
    ]
    columns += [
        {"name": "_run_id", "type": "bigint", "pii": False},
        {"name": "_src_updated_at", "type": "timestamptz", "pii": False},
    ]
    return {
        "items": items,
        "total": total,
        "page": 1,
        "page_size": ROWS_PAGE,
        "columns": columns,
        "pii_masked": True,
    }


# ------------------------------------------------------------------------------------ responses
def api_mode(r: dict[str, Any]) -> str | None:
    """The API reports params.mode as is: P1 incremental/backfill/rebuild/skipped, P2 api/files,
    and null for runs without one (P2 gold builds)."""
    mode = r["params"].get("mode")
    return None if mode is None else str(mode)


def run_row(r: dict[str, Any]) -> dict[str, Any]:
    prev = prev_of(r)
    return {
        "run_id": r["run_id"],
        "pipeline_id": r["pipeline_id"],
        "status": r["status"],
        "return_code": r["rc"],
        "mode": api_mode(r),
        "started_at": iso(r["start"]),
        "ended_at": iso(r["end"]),
        "duration_ms": ms(r["start"], r["end"]),
        "attempts": r["attempts"],
        "retries": r["retries"],
        "rows_read": r["rows_read"] if r["status"] != "running" else None,
        "rows_written": r["rows_written"] if r["status"] != "running" else None,
        "rows_quarantined": r["rows_quarantined"] if r["status"] != "running" else None,
        "breaches": sum(1 for o in r["obs"] if o["breached"]),
        "config_hash": r["config_hash"],
        "config_changed": bool(prev and prev["config_hash"] != r["config_hash"]),
        "failed_step": r["failed_step"],
    }


PIPE_RUNS: dict[str, list[dict[str, Any]]] = defaultdict(list)
for r in RUNS:
    PIPE_RUNS[r["pipeline_id"]].append(r)


def prev_of(r: dict[str, Any]) -> dict[str, Any] | None:
    lst = PIPE_RUNS[r["pipeline_id"]]
    i = lst.index(r)
    return lst[i - 1] if i else None


def next_of(r: dict[str, Any]) -> dict[str, Any] | None:
    lst = PIPE_RUNS[r["pipeline_id"]]
    i = lst.index(r)
    return lst[i + 1] if i + 1 < len(lst) else None


def report(r: dict[str, Any]) -> dict[str, Any]:
    prev, nxt = prev_of(r), next_of(r)
    run = run_row(r) | {
        "params": r["params"],
        "previous_run_id": prev["run_id"] if prev else None,
        "next_run_id": nxt["run_id"] if nxt else None,
        "previous_config_hash": prev["config_hash"] if prev else None,
    }
    steps = [{k: v for k, v in s.items() if not k.startswith("_")} for s in r["steps"]]
    return {
        "run": run,
        "steps": steps,
        "entities": [api_entity(r, e) for e in r["entities"]],
        "quality": sorted(r["quality"], key=lambda q: -q["rows"]),
        "observations": [
            {**o, "observed_at": iso(r["end"] - timedelta(seconds=1)) if r["end"] else None}
            for o in r["obs"]
        ],
    }


def api_entity(r: dict[str, Any], e: dict[str, Any]) -> dict[str, Any]:
    """A run entity as the API returns it: every reconciliation row names its check (the entity,
    or "<entity>:gold" with its own silver and gold rows); the window comes from params.windows
    (from = the previous high) or params.backfill, else null with window_note "not_recorded"."""
    out = dict(e)
    name = e["entity"]
    recon = []
    for c in e["reconciliation"]:
        if c["layer"] == "gold":
            silver = next((x for x in e["reconciliation"] if x["layer"] == "silver"), None)
            recon.append(
                {
                    "layer": "silver",
                    "row_count": silver["row_count"] if silver else c["row_count"],
                    "amount_total": c["amount_total"],
                    "matches_source": None,
                    "check": f"{name}:gold",
                }
            )
            recon.append({**c, "check": f"{name}:gold"})
        else:
            recon.append({**c, "check": name})
    out["reconciliation"] = recon
    backfill = r["params"].get("backfill")
    if r["pipeline_id"] == P1 and backfill and P1P.ent(name)["load_type"] == "watermark":
        out["window"] = {"from": backfill[0], "to": backfill[1]}
    elif r["pipeline_id"] != P1:
        out["window"] = None
    out["window_note"] = None if out.get("window") else "not_recorded"
    return out


def age_min(t: datetime | None) -> int | None:
    return None if t is None else int((NOW - t).total_seconds() // 60)


def freshness() -> list[dict[str, Any]]:
    fmax = PIPES[P1].observability["freshness_max_minutes"]
    out = []
    for ent, w in p1_state["wm"].items():
        age = age_min(w["updated_at"])
        out.append(
            {
                "pipeline_id": P1,
                "entity": ent,
                "last_value": iso(w["last_value"]),
                "updated_at": iso(w["updated_at"]),
                "age_minutes": age,
                "freshness_max_minutes": fmax,
                "stale": None if fmax is None or age is None else age > fmax,
            }
        )
    return out


def open_q(pid: str | None = None, ent: str | None = None) -> int:
    return sum(
        1
        for q in QUAR
        if q["status"] == "open"
        and (pid is None or q["pipeline_id"] == pid)
        and (ent is None or q["entity"] == ent)
    )


FRESH = freshness()
STALE = {(f["pipeline_id"], f["entity"]) for f in FRESH if f["stale"]}


def since(n_days: int) -> datetime:
    return at(NOW.date() - timedelta(n_days - 1), 0, 0)


def overview(n_days: int) -> dict[str, Any]:
    start = since(n_days)
    rs = [r for r in RUNS if r["start"] >= start]
    st = defaultdict(int)
    for r in rs:
        st[r["status"]] += 1
    series = []
    for d in days(start.date(), NOW.date()):
        dr = [r for r in rs if r["start"].date() == d]
        series.append(
            {
                "day": d.isoformat(),
                "succeeded": sum(1 for r in dr if r["status"] == "succeeded"),
                "failed": sum(1 for r in dr if r["status"] == "failed"),
                "skipped": sum(1 for r in dr if r["status"] == "skipped"),
                "rows_written": sum(r["rows_written"] for r in dr),
                "rows_quarantined": sum(r["rows_quarantined"] for r in dr),
            }
        )
    failing = []
    for r in sorted(
        (r for r in rs if r["status"] == "failed"), key=lambda r: r["start"], reverse=True
    ):
        failed = next((s for s in r["steps"] if s["status"] == "failed"), None)
        failing.append(
            {
                "pipeline_id": r["pipeline_id"],
                "run_id": r["run_id"],
                "started_at": iso(r["start"]),
                "return_code": r["rc"],
                "failed_step": r["failed_step"],
                "entity": failed["entity"] if failed else None,
                "message": failed["message"] if failed else None,
            }
        )
    breaches = [
        {
            "run_id": r["run_id"],
            "pipeline_id": r["pipeline_id"],
            "entity": o["entity"],
            "metric": o["metric"],
            "value": o["value"],
            "expected_low": o["expected_low"],
            "expected_high": o["expected_high"],
            "observed_at": iso(r["end"] - timedelta(seconds=1)),
        }
        for r in sorted(rs, key=lambda r: r["start"], reverse=True)
        for o in r["obs"]
        if o["breached"]
    ]
    return {
        "days": n_days,
        "generated_at": iso(NOW),
        "tiles": {
            "pipelines": len(PIPES),
            "enabled_pipelines": len(PIPES),
            "runs": len(rs),
            "succeeded": st["succeeded"],
            "failed": st["failed"],
            "skipped": st["skipped"],
            "running": st["running"],
            "rows_read": sum(r["rows_read"] for r in rs),
            "rows_written": sum(r["rows_written"] for r in rs),
            "rows_quarantined": sum(r["rows_quarantined"] for r in rs),
            "breaches": len(breaches),
            "stale_entities": len(STALE),
            "open_quarantine": open_q(),
        },
        "series": series,
        "failing": failing,
        "freshness": FRESH,
        "breaches": breaches,
    }


DAG_CFG = {
    p.stem: yaml.safe_load(p.read_text(encoding="utf-8"))
    for p in sorted((ROOT / "airflow" / "config" / "dags").glob("*.yaml"))
}


def schedules() -> list[dict[str, Any]]:
    out = []
    for dag_id, cfg in DAG_CFG.items():
        out.append(
            {
                "dag_id": dag_id,
                "description": cfg.get("description"),
                "schedule": cfg.get("schedule"),
                "timezone": cfg.get("timezone"),
                "tags": cfg.get("tags", []),
                "tasks": [
                    {
                        "task_id": t["task_id"],
                        "callable": t["callable"],
                        "depends_on": t.get("depends_on", []),
                    }
                    for t in cfg.get("tasks", [])
                ],
                "pipelines": [p for p, d in PIPELINE_DAGS.items() if d == dag_id],
                "schedule_assets": cfg.get("schedule_assets"),
            }
        )
    return out


def rows_of(pid: str, ent: str) -> dict[str, Any]:
    b = p1_state["bronze"][ent] if pid == P1 else p2_bronze[(pid, ent)]
    s = p1_state["silver"][ent] if pid == P1 else p2_silver[(pid, ent)]
    big = max(b, s) > 100_000
    return {"bronze": b, "silver": s, "estimated": big}


def entity_row(pid: str, e: dict[str, Any]) -> dict[str, Any]:
    p = PIPES[pid]
    name = e["entity"]
    cm = p.colmaps[name]
    wm = p1_state["wm"].get(name) if pid == P1 else None
    return e | {
        "columns": len(cm),
        "pii_columns": sum(1 for c in cm if c["is_pii"]),
        "rules": len(p.rules_of(name)),
        "watermark": None
        if wm is None
        else {
            "last_value": iso(wm["last_value"]),
            "last_run_id": wm["last_run_id"],
            "updated_at": iso(wm["updated_at"]),
            "age_minutes": age_min(wm["updated_at"]),
        },
        "rows": rows_of(pid, name),
        "open_quarantine": open_q(pid, name),
    }


def rule_rows(pid: str, entity: str | None = None) -> list[dict[str, Any]]:
    start = since(7)
    out = []
    for rule in PIPES[pid].rules:
        if entity and rule["entity"] != entity:
            continue
        n = sum(
            1
            for q in QUAR
            if q["rule_id"] == rule["rule_id"]
            and datetime.fromisoformat(q["quarantined_at"]) >= start
        )
        out.append(
            {
                k: rule[k]
                for k in (
                    "rule_id",
                    "entity",
                    "kind",
                    "expression",
                    "severity",
                    "action",
                    "enabled",
                )
            }
            | {"quarantined_7d": n if rule["action"] == "quarantine" else None}
        )
    return out


def pipeline_row(pid: str) -> dict[str, Any]:
    p = PIPES[pid]
    rs = PIPE_RUNS[pid]
    last = max(rs, key=lambda r: r["start"])
    r7 = [r for r in rs if r["start"] >= since(7)]
    dag = DAG_CFG[PIPELINE_DAGS[pid]]
    return {
        "pipeline_id": pid,
        "version": p.cfg["version"],
        "owner": p.cfg["pipeline"]["owner"],
        "description": p.cfg["pipeline"]["description"],
        "enabled": True,
        "config_hash": CONFIG_HASH[pid],
        "applied_at": iso(APPLIED_AT[pid]),
        "entities": len(p.entities),
        "tags": p.cfg["pipeline"].get("tags", []),
        "last_run": {
            "run_id": last["run_id"],
            "status": last["status"],
            "return_code": last["rc"],
            "started_at": iso(last["start"]),
            "ended_at": iso(last["end"]),
            "duration_ms": ms(last["start"], last["end"]),
        },
        "runs_7d": {
            s: sum(1 for r in r7 if r["status"] == s)
            for s in ("succeeded", "failed", "skipped", "running")
        },
        "rows_written_7d": sum(r["rows_written"] for r in r7),
        "rows_quarantined_7d": sum(r["rows_quarantined"] for r in r7),
        "open_quarantine": open_q(pid),
        "stale_entities": sum(1 for x in STALE if x[0] == pid),
        "schedule": {
            "dag_id": PIPELINE_DAGS[pid],
            "schedule": dag.get("schedule"),
            "timezone": dag.get("timezone"),
        },
    }


GOLD_SIZES = {
    "gold.dim_date": 4_018,
    "gold.dim_district": 78,
    "gold.dim_client": None,
    "gold.dim_account": None,
    "gold.fact_transaction": None,
    "gold.fact_account_balance_daily": 1_284_221,
    "gold.fact_loan": None,
    "gold.agg_account_month": 61_203,
}


def pipeline_detail(pid: str) -> dict[str, Any]:
    p = PIPES[pid]
    rs = PIPE_RUNS[pid]
    versions = []
    hashes = [P1_OLD_HASH, CONFIG_HASH[P1]] if pid == P1 else [CONFIG_HASH[pid]]
    for hsh in hashes:
        mine = [r for r in rs if r["config_hash"] == hsh]
        older = 311 if hsh == hashes[0] else 0
        versions.append(
            {
                "config_hash": hsh,
                "first_run_id": mine[0]["run_id"] if not older else 2_412 if pid == P1 else 2_201,
                "first_seen": iso(mine[0]["start"])
                if not older
                else iso(APPLIED_AT[pid])
                if pid != P1
                else "2026-10-02T01:00:06+04:00",
                "last_seen": iso(mine[-1]["start"]),
                "runs": len(mine) + older,
                "current": hsh == CONFIG_HASH[pid],
            }
        )
    gold = []
    if pid == P1:
        for t in p.gold_tables:
            rows = GOLD_SIZES[t]
            if t == "gold.dim_client":
                rows = p1_state["dims"]["client"]
            if t == "gold.dim_account":
                rows = p1_state["dims"]["account"]
            if t == "gold.fact_transaction":
                rows = p1_state["silver"]["transaction"]
            if t == "gold.fact_loan":
                rows = p1_state["silver"]["loan"]
            gold.append({"table": t, "rows": rows, "estimated": bool(rows and rows > 100_000)})
    return {
        "pipeline": pipeline_row(pid),
        "config": {
            "hash": CONFIG_HASH[pid],
            "path": p.path,
            "yaml": p.yaml_text,
            # the DLD file was edited after it was applied (the next run applies it)
            "file_hash": h64(pid, "edited-on-disk") if pid == DLD else CONFIG_HASH[pid],
            "versions": versions,
        },
        "entities": [entity_row(pid, e) for e in p.entities],
        "rules": rule_rows(pid),
        "gold": gold,
        "observability": p.observability,
    }


def entity_detail(pid: str, name: str) -> dict[str, Any]:
    p = PIPES[pid]
    e = p.ent(name)
    er = entity_row(pid, e)
    runs = [r for r in PIPE_RUNS[pid] if name in r["bronze"]]
    last_bronze = max((r["end"] for r in runs if r["bronze"].get(name)), default=None)
    rows = er["rows"]
    qs = [q for q in QUAR if q["pipeline_id"] == pid and q["entity"] == name]
    layers = [
        {
            "layer": "bronze",
            "table": e["bronze"],
            "rows": rows["bronze"],
            "estimated": rows["bronze"] > 100_000,
            "last_ingested_at": iso(last_bronze),
        },
        {
            "layer": "silver",
            "table": e["silver"],
            "rows": rows["silver"],
            "estimated": rows["silver"] > 100_000,
            "last_ingested_at": iso(last_bronze),
        },
        {
            "layer": "quarantine",
            "table": e["quarantine_table"],
            "rows": len(qs),
            "estimated": False,
            "last_ingested_at": max((q["quarantined_at"] for q in qs), default=None),
        },
    ]
    series: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in PIPE_RUNS[pid][-30:]:
        for o in r["obs"]:
            if o["entity"] == name:
                series[o["metric"]].append(
                    {
                        "run_id": r["run_id"],
                        "observed_at": iso(r["end"]),
                        "value": o["value"],
                        "low": o["expected_low"],
                        "high": o["expected_high"],
                        "breached": o["breached"],
                    }
                )
    by_rule: dict[str, dict[str, int]] = defaultdict(
        lambda: {"open": 0, "resolved": 0, "discarded": 0}
    )
    oldest: dict[str, str] = {}
    for q in qs:
        by_rule[q["rule_id"]][q["status"]] += 1
        if q["status"] == "open" and (
            q["rule_id"] not in oldest or q["quarantined_at"] < oldest[q["rule_id"]]
        ):
            oldest[q["rule_id"]] = q["quarantined_at"]
    cnt = {s: sum(1 for q in qs if q["status"] == s) for s in ("open", "resolved", "discarded")}
    return {
        "entity": er,
        "columns": p.colmaps[name],
        "rules": rule_rows(pid, name),
        "layers": layers,
        "watermark_history": WM_HISTORY.get((pid, name), [])[-30:][::-1],
        "observations": [{"metric": m, "points": pts} for m, pts in series.items()],
        "quarantine": cnt
        | {
            "by_rule": [
                {"rule_id": k} | v | {"oldest_open_at": oldest.get(k)} for k, v in by_rule.items()
            ]
        },
    }


def assign_keys() -> None:
    for i, q in enumerate(QUAR):
        p = PIPES[q["pipeline_id"]]
        r = BY_ID[q["run_id"]]
        rd = replay_day(r["start"].date()) if q["pipeline_id"] == P1 else r["start"].date()
        key = {}
        for k in p.ent(q["entity"])["primary_key"]:
            src = next(
                (c["source_columns"][0] for c in p.colmaps[q["entity"]] if c["target_column"] == k),
                k,
            )
            key[k] = value(q["pipeline_id"], q["entity"], src, i + 40, rd)
        q["key"] = key


def quarantine_list() -> dict[str, Any]:
    items = []
    for q in sorted(QUAR, key=lambda q: q["quarantined_at"], reverse=True):
        items.append(
            {
                k: q.get(k)
                for k in (
                    "pipeline_id",
                    "entity",
                    "table",
                    "quarantine_id",
                    "rule_id",
                    "failed_rules",
                    "status",
                    "run_id",
                    "quarantined_at",
                    "resolved_run_id",
                    "key",
                    "reason",
                )
            }
        )
    return {
        "items": items,
        "total": len(items),
        "page": 1,
        "page_size": len(items),
        "pii_masked": True,
    }


def quarantine_summary() -> dict[str, Any]:
    agg: dict[tuple[str, str, str], dict[str, Any]] = {}
    for q in QUAR:
        k = (q["pipeline_id"], q["entity"], q["rule_id"])
        a = agg.setdefault(
            k,
            {
                "pipeline_id": k[0],
                "entity": k[1],
                "rule_id": k[2],
                "open": 0,
                "resolved": 0,
                "discarded": 0,
                "oldest_open_at": None,
            },
        )
        a[q["status"]] += 1
        if q["status"] == "open" and (
            a["oldest_open_at"] is None or q["quarantined_at"] < a["oldest_open_at"]
        ):
            a["oldest_open_at"] = q["quarantined_at"]
    return {"by_rule": sorted(agg.values(), key=lambda a: (-a["open"], a["pipeline_id"]))}


# ------------------------------------------------------------------------------------ backfills
def interval_rows(
    dag: str, d0: date, d1: date, plan: list[dict[str, Any]], step_days: int = 1
) -> list[dict[str, Any]]:
    out = []
    for i, d in enumerate(days(d0, d1)[::step_days]):
        pl = plan[i]
        st = pl["status"]
        s = pl.get("start")
        e = (
            None
            if st in ("pending", "running") or s is None
            else s + timedelta(minutes=pl.get("load_min", 5) + pl.get("gold_min", 1.5))
        )
        out.append(
            {
                "interval_start": iso(at(d, 0, 0)),
                "interval_end": iso(at(d + timedelta(step_days), 0, 0)),
                "status": st,
                "return_code": {"succeeded": pl.get("rc", 0), "no_new_data": 2, "failed": 4}.get(
                    st
                ),
                "attempts": 0 if st == "pending" else pl.get("attempts", 1),
                "started_at": iso(s),
                "finished_at": iso(e),
                "duration_ms": ms(s, e),
                "error": pl.get("error"),
            }
        )
    return out


NOTES = {
    1: "catch up FDIC weeks before the first weekly run",
    2: "October DLD files landed late; replay the month",
    3: "re-pull November: company responses filled in late",
}


def backfill_row(
    bid: int,
    dag: str,
    d0: date,
    d1: date,
    ivs: list[dict[str, Any]],
    *,
    requested_at: datetime,
    dup: int | None,
) -> dict[str, Any]:
    counts = {
        s: sum(1 for i in ivs if i["status"] == s)
        for s in ("pending", "running", "succeeded", "no_new_data", "failed")
    }
    done = counts["succeeded"] + counts["no_new_data"]
    if counts["pending"] + counts["running"]:
        status = "running"
    else:
        status = "succeeded" if not counts["failed"] else "partial" if done else "failed"
    starts = [i["started_at"] for i in ivs if i["started_at"]]
    ends = [i["finished_at"] for i in ivs if i["finished_at"]]
    return {
        "backfill_id": bid,
        "dag_id": dag,
        "from_date": d0.isoformat(),
        "to_date": d1.isoformat(),
        "status": status,
        "requested_by": "hifzan",
        "requested_at": iso(requested_at),
        "started_at": min(starts) if starts else None,
        "finished_at": max(ends) if status != "running" and ends else None,
        "intervals_total": len(ivs),
        "intervals_succeeded": done,
        "intervals_failed": counts["failed"],
        "timezone": "Asia/Dubai",
        "max_parallel": 3,
        "notes": NOTES.get(bid),
        "duplicate_keys": dup,
        "counts": counts,
        "intervals": ivs,
    }


def backfills() -> list[dict[str, Any]]:
    # 1: FDIC weekly catch-up (October), all good
    d0, d1 = date(2026, 8, 3), date(2026, 9, 28)
    plan1 = []
    t = at(date(2026, 10, 5), 10, 14, 2)
    for i in range(9):
        no_new = i in (1, 2, 4, 5, 7, 8)
        plan1.append(
            {
                "status": "no_new_data" if no_new else "succeeded",
                "start": t,
                "load_min": rng.uniform(2.5, 4.2),
                "gold_min": 0.6,
            }
        )
        t += timedelta(minutes=5.1)
    iv1 = interval_rows("e1_fdic_weekly", d0, d1, plan1, step_days=7)
    b1 = backfill_row(
        1, "e1_fdic_weekly", d0, d1, iv1, requested_at=at(date(2026, 10, 5), 10, 13, 40), dup=0
    )
    # 2: DLD October replay of landed files: weekends had no files, one file failed twice
    d0, d1 = date(2026, 10, 1), date(2026, 10, 31)
    plan2 = []
    t = at(date(2026, 10, 28), 15, 2, 11)
    for d in days(d0, d1):
        prev_business = (d - timedelta(1)).weekday() < 5
        if d == date(2026, 10, 14):
            plan2.append(
                {
                    "status": "failed",
                    "start": t,
                    "load_min": 0.6,
                    "gold_min": 0,
                    "attempts": 2,
                    "error": "ValueError: dld_key is blank and the hash"
                    " columns are missing in transactions_2026-10-13.csv",
                }
            )
        else:
            plan2.append(
                {
                    "status": "succeeded" if prev_business else "no_new_data",
                    "start": t,
                    "rc": 1 if prev_business and rng.random() < 0.6 else 0,
                    "load_min": rng.uniform(0.8, 2.2),
                    "gold_min": 0.5,
                }
            )
        t += timedelta(minutes=1.1)
    iv2 = interval_rows("e1_dld_daily", d0, d1, plan2)
    b2 = backfill_row(
        2, "e1_dld_daily", d0, d1, iv2, requested_at=at(date(2026, 10, 28), 15, 1, 30), dup=0
    )
    # 3: CFPB Nov re-pull, running now (its interval runs are in ctl.run)
    plan3 = []
    for iv in BF3_INTERVALS:
        st = iv["status"]
        pl = {
            "status": st,
            "start": iv["start"],
            "load_min": iv.get("load_min", 0),
            "gold_min": iv.get("gold_min", 0),
        }
        if st == "failed":
            pl["error"] = (
                "HTTPStatusError: Server error '504 Gateway Timeout' for url"
                " 'https://www.consumerfinance.gov/data-research/consumer-complaints/"
                "search/api/v1/' (after 5 attempts)"
            )
        plan3.append(pl)
    iv3 = interval_rows("e1_cfpb_daily", BACKFILL3_FROM, BACKFILL3_TO, plan3)
    b3 = backfill_row(
        3,
        "e1_cfpb_daily",
        BACKFILL3_FROM,
        BACKFILL3_TO,
        iv3,
        requested_at=at(END_DAY, 7, 58, 40),
        dup=None,
    )
    return [b3, b2, b1]


# ------------------------------------------------------------------------------------ write
BIG = {"run_report", "run_rows", "entity_rows", "entity_detail", "quarantine", "runs", "overview"}


def write(name: str, data: Any) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    # large generated files: one line per top-level key, so a diff still shows what changed
    if isinstance(data, dict) and name in BIG:
        body = ",\n".join(
            f"{json.dumps(k)}: {json.dumps(v, ensure_ascii=False, separators=(',', ':'))}"
            for k, v in data.items()
        )
        text = "{\n" + body + "\n}"
    else:
        text = json.dumps(data, ensure_ascii=False, indent=1)
    (OUT / f"{name}.json").write_text(text + "\n", encoding="utf-8")


def main() -> None:
    assign_keys()
    rows_all = [run_row(r) for r in sorted(RUNS, key=lambda r: r["run_id"], reverse=True)]
    write("health", {"status": "ok", "db": "ok", "version": "0.1.0 (fixtures)"})
    write("overview", {str(n): overview(n) for n in (1, 7, 30)})
    write("pipelines", {"items": [pipeline_row(p) for p in SPECS]})
    write("pipeline_detail", {p: pipeline_detail(p) for p in SPECS})
    write(
        "runs", {"items": rows_all, "total": len(rows_all), "page": 1, "page_size": len(rows_all)}
    )
    # reports for the last 8 days and every P1 run (older P2 runs: not in the fixtures)
    recent = [r for r in RUNS if r["start"] >= since(8) or r["pipeline_id"] == P1]
    write("run_report", {str(r["run_id"]): report(r) for r in recent})
    # bronze and quarantine rows for the newest runs of each pipeline plus the special P1 runs
    pick: list[dict[str, Any]] = []
    for pid in SPECS:
        loads = [r for r in PIPE_RUNS[pid] if r["bronze"] and r["status"] != "running"]
        pick += loads[-3:]
    pick += [r for r in PIPE_RUNS[P1] if r["kind"] in ("p1_breach", "p1_backfill")]
    run_rows: dict[str, Any] = {}
    for r in pick:
        for ent, n in r["bronze"].items():
            if n:
                run_rows[f"{r['run_id']}|{ent}|bronze"] = finish_page(
                    bronze_rows(r, ent, n, min(n, ROWS_PAGE)),
                    PIPES[r["pipeline_id"]].ent(ent)["bronze"],
                    False,
                )
            qrows = [q for q in r["quarantine"] if q["entity"] == ent]
            if qrows:
                run_rows[f"{r['run_id']}|{ent}|quarantine"] = finish_page(
                    quarantine_rows(qrows, len(qrows)), qrows[0]["table"], False
                )
    write("run_rows", run_rows)
    ent_detail: dict[str, Any] = {}
    ent_rows: dict[str, Any] = {}
    for pid, p in PIPES.items():
        for e in p.entities:
            name = e["entity"]
            ent_detail[f"{pid}|{name}"] = entity_detail(pid, name)
            recent_runs = [r for r in PIPE_RUNS[pid] if r["bronze"].get(name)][::-1]
            rows = rows_of(pid, name)
            if recent_runs:
                ent_rows[f"{pid}|{name}|bronze"] = finish_page(
                    bronze_rows(recent_runs[0], name, rows["bronze"], ROWS_PAGE),
                    e["bronze"],
                    rows["bronze"] > 100_000,
                )
            ent_rows[f"{pid}|{name}|silver"] = finish_page(
                silver_rows(pid, name, rows["silver"], recent_runs),
                e["silver"],
                rows["silver"] > 100_000,
            )
            qs = sorted(
                (q for q in QUAR if q["pipeline_id"] == pid and q["entity"] == name),
                key=lambda q: q["quarantined_at"],
                reverse=True,
            )
            ent_rows[f"{pid}|{name}|quarantine"] = finish_page(
                quarantine_rows(qs, len(qs)), e["quarantine_table"], False
            )
    write("entity_detail", ent_detail)
    write("entity_rows", ent_rows)
    write("quarantine", quarantine_list())
    write("quarantine_summary", quarantine_summary())
    bfs = backfills()
    write("backfills", {"items": [{k: v for k, v in b.items() if k != "intervals"} for b in bfs]})
    write("backfill_detail", {str(b["backfill_id"]): b for b in bfs})
    write("schedules", {"items": schedules()})
    print(f"{len(RUNS)} runs, {len(QUAR)} quarantine rows, {open_q()} open -> {OUT}")


# ------------------------------------------------------------------------------------ assist
ASSIST_OUT = OUT / "assist"
#: What tests/assist/graph indexes: a runbook and the troubleshooting guide.
ASSIST_DOCS = ("docs/e1/runbooks/backfill.md", "docs/guide/troubleshooting.md")
P1_30 = "How reliable was P1 in the last 30 days?"
P1_14 = "How reliable was P1 in the last 14 days?"
#: A question the offline SQL writer knows (de_assist.sql.generate.OFFLINE_SCRIPT).
SQL_QUESTION = "How many entities does each pipeline load, by load type?"


class AssistClient:
    """The few calls of ``src/api/assist.ts``, over HTTP (stdlib only)."""

    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")
        self.key = os.environ.get("INSPECT_API_KEY")

    def call(
        self,
        method: str,
        path: str,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        h = {"Accept": "application/json", **(headers or {})}
        if self.key:
            h["X-API-Key"] = self.key
        data = None
        if body is not None:
            h["Content-Type"] = "application/json"
            data = json.dumps(body).encode()
        req = urllib.request.Request(
            f"{self.base}/api/v1/assist{path}", data=data, method=method, headers=h
        )
        try:
            with urllib.request.urlopen(req, timeout=600) as resp:
                return json.loads(resp.read())
        except urllib.error.HTTPError as e:
            raise SystemExit(f"{method} {path}: HTTP {e.code} {e.read().decode()[:400]}") from e

    def get(self, path: str) -> Any:
        return self.call("GET", path)

    def ask(self, question: str, **kw: Any) -> dict[str, Any]:
        out: dict[str, Any] = self.call("POST", "/ask", {"question": question, **kw})
        print(f"asked {question!r}: {out['status']} ({len(out['sources'])} sources)")
        return out

    def rerun(self, analysis_id: str) -> dict[str, Any]:
        out: dict[str, Any] = self.call("POST", f"/analyses/{analysis_id}/rerun")
        return out

    def all_pages(self, path: str) -> list[Any]:
        items: list[Any] = []
        page = 1
        sep = "&" if "?" in path else "?"
        while True:
            got = self.get(f"{path}{sep}page={page}&page_size=200")
            items += got["items"]
            if page * got["page_size"] >= got["total"]:
                return items
            page += 1


def capture_assist(base: str) -> None:
    """Make the analyses and runs the pages show, then write what each GET returns."""
    c = AssistClient(base)
    health = c.get("/health")
    if health["status"] != "ok":
        raise SystemExit(f"assist health is {health['status']}: {health}")
    # a conversation with a follow-up, two single questions, two analyses with a re-run each
    a1 = c.ask(P1_30)
    c.ask("and the quarantine by rule?", conversation_id=a1["conversation_id"])
    c.ask("Which banks grew assets fastest last quarter?")
    c.ask("How do I backfill a DAG?")
    r1 = c.rerun(a1["analysis_id"])
    a6 = c.ask(P1_14)
    r6 = c.rerun(a6["analysis_id"])
    # a recipe run from the UI, then the same again: inputs unchanged, the run is reused and its
    # last_checked_at / reuse_count move (known issue A4)
    for _ in range(2):
        res = c.call(
            "POST",
            "/recipes/freshness_sla/run",
            {"params": {}, "reuse": True},
            headers={"X-Assist-Caller": "ui"},
        )
        print(f"recipe freshness_sla: run {res['recipe_run_id']} reused={res['reused']}")
    for _ in range(2):
        res = c.call(
            "POST",
            "/recipes/run_reliability_daily/run",
            {"params": {"days": 30}, "reuse": True},
            headers={"X-Assist-Caller": "ui"},
        )
        print(f"recipe run_reliability_daily: run {res['recipe_run_id']} reused={res['reused']}")

    sql_schema = None
    if (health.get("sql") or {}).get("enabled"):
        # model-written SQL: the Write SQL tab's two POSTs, then the schema it reads (a GET)
        made = c.call("POST", "/sql/generate", {"question": SQL_QUESTION})
        print(f"sql generate: valid={made['valid']} tables={made['tables']}")
        ran = c.call("POST", "/sql/run", {"sql": made["sql"], "question": SQL_QUESTION})
        print(f"sql run: {ran['row_count']} rows, masked {ran['params']['masked']}")
        sql_schema = c.get("/sql/schema")
    analyses = c.all_pages("/analyses")
    details = {a["analysis_id"]: c.get(f"/analyses/{a['analysis_id']}") for a in analyses}
    pairs = [(a1["analysis_id"], r1["analysis_id"]), (a6["analysis_id"], r6["analysis_id"])]
    compare = {f"{a}/{b}": c.get(f"/analyses/{a}/compare/{b}") for a, b in pairs}
    conv_ids = dict.fromkeys(a["conversation_id"] for a in analyses if a["conversation_id"])
    conversations = {cid: c.get(f"/conversations/{cid}") for cid in conv_ids}
    recipes = c.get("/recipes")
    runs: dict[str, list[Any]] = {}
    marts: dict[str, dict[str, Any]] = {}
    for r in recipes["items"]:
        name = r["name"]
        runs[name] = c.all_pages(f"/recipes/{name}/runs")
        marts[name] = {
            str(run["recipe_run_id"]): c.get(
                f"/marts/{name}?recipe_run_id={run['recipe_run_id']}&page_size=200"
            )
            for run in runs[name]
            if run["status"] == "succeeded"
        }
    files = {
        "health": health,
        "analyses": analyses,
        "analysis": details,
        "compare": compare,
        "conversations": conversations,
        "queries": c.get("/queries"),
        "recipes": recipes,
        "recipe_runs": runs,
        "marts": marts,
    }
    if sql_schema is not None:
        files["sql_schema"] = sql_schema
    ASSIST_OUT.mkdir(parents=True, exist_ok=True)
    for name, data in files.items():
        text = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        (ASSIST_OUT / f"{name}.json").write_text(text + "\n", encoding="utf-8")
    n_runs = sum(len(v) for v in runs.values())
    print(f"{len(analyses)} analyses, {n_runs} recipe runs -> {ASSIST_OUT}")


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def serve_assist(dsn: str) -> None:
    """Index the docs, start ``de-inspect serve`` with assist on the offline profile, capture."""
    work = Path(tempfile.mkdtemp(prefix="assist-fixtures-"))
    qdrant = work / "qdrant"
    # the offline profile keeps Qdrant in memory; the server must see the index the CLI made
    cfg = load_yaml("configs/assist.yaml")
    cfg["profiles"]["offline"]["qdrant"] = {"location": "path", "path": str(qdrant)}
    config = work / "assist.yaml"
    config.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    env = {
        **os.environ,
        "ASSIST_ENABLED": "true",
        "ASSIST_PROFILE": "offline",
        "ASSIST_CONFIG": str(config),
        "INSPECT_DSN": dsn,
        "ASSIST_DSN": dsn,
        "ASSIST_FREE_SQL": "true",
        "PYTHONPATH": str(ROOT),
        # usage estimates by words: no tiktoken download (known issue A8)
        "ASSIST_TOKENIZER": "words",
    }
    env.pop("INSPECT_API_KEY", None)
    py = [sys.executable, "-m"]
    # a demo database built before the newest migration (0007: the Run fields) needs it first
    for step in (
        ["de_core.cli", "db", "upgrade", "--dsn", dsn],
        ["de_assist.cli", "index", *ASSIST_DOCS],
    ):
        subprocess.run([*py, *step], env=env, cwd=ROOT, check=True)
    port = _free_port()
    log = (work / "serve.log").open("w")
    server = subprocess.Popen(
        [*py, "de_core.inspect.cli", "serve", "--port", str(port)],
        env=env,
        cwd=ROOT,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        for _ in range(120):
            if server.poll() is not None:
                raise SystemExit(f"de-inspect serve exited: see {work / 'serve.log'}")
            try:
                with urllib.request.urlopen(f"{base}/health", timeout=2):
                    break
            except OSError:
                _time.sleep(0.5)
        else:
            raise SystemExit(f"de-inspect serve did not start: see {work / 'serve.log'}")
        capture_assist(base)
    finally:
        server.terminate()
        server.wait(timeout=30)
        log.close()


def cli() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--assist", action="store_true", help="write src/fixtures/assist instead")
    where = parser.add_mutually_exclusive_group()
    where.add_argument("--dsn", help="demo database: start an Inspector with assist on it")
    where.add_argument("--base", help="URL of a running Inspector with ASSIST_ENABLED=true")
    args = parser.parse_args()
    if not args.assist:
        if args.dsn or args.base:
            parser.error("--dsn and --base go with --assist")
        main()
    elif args.base:
        capture_assist(args.base)
    elif args.dsn:
        serve_assist(args.dsn)
    else:
        parser.error("--assist needs --dsn (a demo database) or --base (a running Inspector)")


if __name__ == "__main__":
    cli()
