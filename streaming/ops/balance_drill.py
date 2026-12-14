"""Failure drill for ``balance_and_alerts``: kill -9 mid-stream, then no missing or duplicate alert.

Run with ``--prepare`` on a fresh stack (or after ``python -m streaming.cdc_smoke``): it
migrates, replays the Berka fixture into Postgres, registers the outbox event contracts and the
Debezium connectors, so the events are on ``e1bank.events.account``.

1. start the job continuously (processing-time trigger, test rules with ``LARGE_DEBIT`` at
   100 AED) and wait until it has caught up with the topic (consumer lag 0);
2. commit three large debits through Postgres and the outbox (Debezium carries them to
   Kafka), then SIGKILL the job's process group while it is working;
3. commit three more debits while it is down, restart it on the same checkpoint, and wait
   for all six to be processed;
4. every debit has exactly one ``LARGE_DEBIT`` alert event, every alert's ``occurrences``
   equals its events, and each touched account's live balance equals ``src.account``.

Alerts are not published here (``E1_ALERTS_PUBLISH=0``): publishing and its retries are
covered by ``streaming.spark.balance_e2e``; this drill is about the sink after a crash.

    python -m streaming.ops.balance_drill [--prepare]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import subprocess
import sys
import tempfile
import time
from decimal import Decimal
from pathlib import Path

import httpx
import psycopg

from streaming import register_connectors, register_schemas
from streaming.ops import consumer_lag
from streaming.spark.balance_e2e import commit_large_debit, wait_quiet, write_test_rules

log = logging.getLogger("streaming.ops.balance_drill")

EVENTS_TOPIC = consumer_lag.JOBS["balance_and_alerts"].topic
FIXTURES = Path(__file__).resolve().parents[2] / "tests" / "e1" / "replay" / "fixtures"
EVENTS_NAMESPACE = "e1bank.events"


def outbox_contracts() -> list[register_schemas.EventSchema]:
    """The outbox event contracts only (the schemas folder also holds the market trade)."""
    out: list[register_schemas.EventSchema] = []
    for path in sorted(register_schemas.SCHEMAS_DIR.glob("*.avsc")):
        schema = json.loads(path.read_text(encoding="utf-8"))
        if schema.get("namespace") == EVENTS_NAMESPACE:
            out.append(register_schemas.EventSchema(event_type=path.stem, schema=schema))
    return out


def prepare(dsn: str, registry: str, connect: str) -> None:
    """Replay the Berka fixture through Postgres with the outbox flowing to Kafka."""
    from de_core.state import migrate
    from e1.replay import engine

    migrate.upgrade(dsn)
    engine.init(dsn, FIXTURES, reset=True)
    headers = {"Content-Type": register_schemas.CONTENT_TYPE}
    with httpx.Client(base_url=registry, timeout=30, headers=headers) as client:
        for event in outbox_contracts():
            register_schemas.register(client, event)
    register_connectors.register_all(connect)
    days = engine.advance(dsn, 2000)
    log.info("replayed %d days through Postgres and the outbox", len(days))


class BalanceJob:
    def __init__(self, env: dict[str, str], rules: Path, logdir: Path) -> None:
        self.env, self.rules, self.logdir = env, rules, logdir
        self.proc: subprocess.Popen[bytes] | None = None
        self.runs = 0

    def start(self) -> None:
        self.runs += 1
        out = open(self.logdir / f"balance.{self.runs}.log", "wb")  # noqa: SIM115
        self.proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "streaming.spark.balance_and_alerts",
                "--processing-time",
                "1 second",
                "--alerts-config",
                str(self.rules),
            ],
            env=self.env,
            stdout=out,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )

    def kill(self, sig: int = signal.SIGKILL) -> None:
        if self.proc is not None:
            os.killpg(self.proc.pid, sig)
            try:
                self.proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait(timeout=60)
            self.proc = None

    def check_alive(self) -> None:
        if self.proc is None or self.proc.poll() is not None:
            self.dump()
            raise AssertionError("balance_and_alerts exited unexpectedly")

    def dump(self) -> None:
        for path in sorted(self.logdir.glob("balance.*.log")):
            lines = path.read_text(errors="replace").splitlines()[-60:]
            log.error("---- %s ----\n%s", path.name, "\n".join(lines))


def wait_caught_up(
    dsn: str, bootstrap: str, checkpoint: str, job: BalanceJob, timeout_s: float
) -> None:
    spec = consumer_lag.JOBS["balance_and_alerts"]
    deadline = time.monotonic() + timeout_s
    lag = -1
    while time.monotonic() < deadline:
        job.check_alive()
        lag = sum(s.lag for s in consumer_lag.sample(dsn, spec, bootstrap, checkpoint))
        if lag == 0:
            return
        time.sleep(3)
    job.dump()
    raise AssertionError(f"balance_and_alerts did not catch up: lag {lag}")


def alerted(dsn: str, trans_ids: list[int]) -> dict[int, int]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            """SELECT e.trans_id, count(*) FROM gold.alert_event e
               JOIN gold.alert a USING (alert_id)
               WHERE a.rule = 'LARGE_DEBIT' AND e.trans_id = ANY(%s)
               GROUP BY e.trans_id""",
            (trans_ids,),
        ).fetchall()
    return {int(r[0]): int(r[1]) for r in rows}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="kill -9 drill for balance_and_alerts")
    parser.add_argument("--prepare", action="store_true", help="replay the fixture first")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    dsn = os.environ.get("E1BANK_DSN", "postgresql://e1bank:e1bank@localhost:5432/e1bank")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    if args.prepare:
        prepare(
            dsn,
            os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081"),
            os.environ.get("CONNECT_URL", "http://localhost:8083"),
        )
    root = Path(tempfile.mkdtemp(prefix="balance-drill-"))
    env = dict(os.environ)
    env["E1_CHECKPOINT_ROOT"] = str(root / "checkpoints")
    env["E1_ALERTS_CHECKPOINT_VERSION"] = "drill"
    env["E1_ALERTS_PUBLISH"] = "0"
    checkpoint = consumer_lag.JOBS["balance_and_alerts"].checkpoint_dir(
        env["E1_CHECKPOINT_ROOT"], "drill"
    )
    job = BalanceJob(env, write_test_rules(str(root)), root)

    size = wait_quiet(bootstrap, EVENTS_TOPIC)
    log.info("events topic quiet at %d messages; starting the job", size)
    try:
        job.start()
        wait_caught_up(dsn, bootstrap, checkpoint, job, timeout_s=600)

        debits: list[tuple[int, int, Decimal]] = []
        for _ in range(3):
            debits.append(commit_large_debit(dsn))
            time.sleep(1)
        time.sleep(2)  # the first debits are in flight through Debezium and the job
        job.check_alive()
        log.info("SIGKILL balance_and_alerts mid-stream")
        job.kill()
        for _ in range(3):
            debits.append(commit_large_debit(dsn))
        job.start()

        trans_ids = [t for _, t, _ in debits]
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline and len(alerted(dsn, trans_ids)) < len(trans_ids):
            job.check_alive()
            time.sleep(2)
        wait_caught_up(dsn, bootstrap, checkpoint, job, timeout_s=300)
        time.sleep(5)  # a replayed batch, if any, has landed

        counts = alerted(dsn, trans_ids)
        missing = [t for t in trans_ids if t not in counts]
        duplicated = {t: n for t, n in counts.items() if n != 1}
        assert not missing, f"debits without an alert after the crash: {missing}"
        assert not duplicated, f"debits alerted more than once: {duplicated}"
        with psycopg.connect(dsn) as conn:
            drift = conn.execute(
                """SELECT a.alert_id, a.occurrences, count(e.event_id)
                   FROM gold.alert a LEFT JOIN gold.alert_event e USING (alert_id)
                   GROUP BY a.alert_id, a.occurrences
                   HAVING a.occurrences <> count(e.event_id)"""
            ).fetchall()
            balances = conn.execute(
                """SELECT s.account_id, s.current_balance, l.balance_czk
                   FROM src.account s
                   LEFT JOIN gold.account_balance_live l USING (account_id)
                   WHERE s.account_id = ANY(%s)""",
                (sorted({a for a, _, _ in debits}),),
            ).fetchall()
        assert not drift, f"alert occurrences differ from their events: {drift[:5]}"
        wrong = [b for b in balances if b[1] != b[2]]
        assert not wrong, f"live balances differ from src.account: {wrong}"
        log.info(
            "kill -9 drill OK: %d debits, each alerted exactly once; %d balances match",
            len(trans_ids),
            len(balances),
        )
        summary = os.environ.get("GITHUB_STEP_SUMMARY")
        if summary:
            with open(summary, "a", encoding="utf-8") as fh:
                fh.write(
                    "### balance_and_alerts kill -9 drill\n\n"
                    f"{len(trans_ids)} large debits (3 before the kill, 3 while down): "
                    "each alerted exactly once, no missing alert, balances match.\n\n"
                )
    except BaseException:
        job.dump()
        raise
    finally:
        job.kill(signal.SIGTERM)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
