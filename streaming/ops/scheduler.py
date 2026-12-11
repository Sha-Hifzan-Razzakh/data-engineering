"""Scheduled stream operations: slot guard, consumer lag, latency (L01) and reconciliation.

One long-running process (or one ``--once`` pass from cron / CI) runs every check on its own
interval. A failing check is logged and retried on its next turn; it never stops the others.

    python -m streaming.ops.scheduler                 # loop forever
    python -m streaming.ops.scheduler --once          # every check once, then exit

Default intervals: slot guard 60 s (P4: replication slot guard on a schedule), consumer lag
30 s, latency 60 s, reconciliation 300 s.
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass

import psycopg

log = logging.getLogger("streaming.ops.scheduler")

MB = 1024 * 1024


@dataclass(frozen=True)
class Task:
    name: str
    every_s: float
    run: Callable[[], object]


def due(tasks: Sequence[Task], last_run: Mapping[str, float], now: float) -> list[Task]:
    """Tasks never run, or whose interval has passed since their last run."""
    return [t for t in tasks if t.name not in last_run or now - last_run[t.name] >= t.every_s]


def run_tasks(tasks: Sequence[Task], last_run: dict[str, float], now: float) -> dict[str, bool]:
    """Run the due tasks; returns ``name -> ok``. A failure is logged, never raised."""
    results: dict[str, bool] = {}
    for task in due(tasks, last_run, now):
        last_run[task.name] = now
        try:
            task.run()
            results[task.name] = True
        except Exception:  # one broken check must not stop the others
            log.exception("scheduled check %s failed", task.name)
            results[task.name] = False
    return results


def default_tasks(
    dsn: str,
    bootstrap: str,
    *,
    jobs: Sequence[str] = ("price_minute", "balance_and_alerts"),
    warn_mb: int = 512,
    critical_mb: int = 1536,
) -> list[Task]:
    from streaming import slot_guard
    from streaming.ops import consumer_lag, latency, reconcile

    def guard() -> None:
        slot_guard.run(dsn, slot_guard.Thresholds(warn_mb * MB, critical_mb * MB))

    def lag() -> None:
        for name in jobs:
            consumer_lag.sample(dsn, consumer_lag.JOBS[name], bootstrap)

    def lat() -> None:
        with psycopg.connect(dsn) as conn:
            for name in jobs:
                latency.check(conn, name)

    def rec() -> None:
        reconcile.reconcile(dsn, "price_minute", consumer_lag.JOBS["price_minute"].checkpoint_dir())

    return [
        Task("slot_guard", 60, guard),
        Task("consumer_lag", 30, lag),
        Task("latency", 60, lat),
        Task("reconcile", 300, rec),
    ]


def loop(
    tasks: Sequence[Task],
    *,
    once: bool = False,
    tick_s: float = 5.0,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    max_ticks: int | None = None,
) -> dict[str, bool]:
    last_run: dict[str, float] = {}
    results: dict[str, bool] = {}
    ticks = 0
    while True:
        results.update(run_tasks(tasks, last_run, clock()))
        ticks += 1
        if once or (max_ticks is not None and ticks >= max_ticks):
            return results
        sleep(tick_s)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Scheduled stream operations")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--tick-s", type=float, default=5.0)
    parser.add_argument("--dsn", default=os.environ.get("E1BANK_DSN", ""))
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--job", action="append", default=None, help="repeatable")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    if not args.dsn:
        parser.error("--dsn or E1BANK_DSN is required")
    jobs = tuple(args.job or ("price_minute", "balance_and_alerts"))
    results = loop(default_tasks(args.dsn, args.bootstrap, jobs=jobs), once=args.once)
    return 0 if all(results.values()) else 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())


__all__ = ["Task", "default_tasks", "due", "loop", "run_tasks"]
