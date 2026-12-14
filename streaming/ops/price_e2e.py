"""End-to-end check of ``price_minute`` against the running stream stack (stream workflow).

Runs the real Coinbase producer (PR-27) against a fake websocket, so trades travel the real
path: frame parsing, sequence tracking, Avro + schema registry, Kafka. Gaps go through
:class:`streaming.ops.gaps.GapRecordingSink`. The Spark job runs as a subprocess on one
checkpoint for the whole check, exactly as it is deployed.

1. **Bars.** Three minutes of trades for three products over two connections; the second
   connection's snapshot repeats trades already sent (as Coinbase does after a reconnect)
   and skips two sequence numbers. ``--available-now``: every bar equals a reference OHLCV
   computed here, repeated trades count once, the gap is in ``ctl.coinbase_sequence_gap``.
2. **Late data.** One trade 90 s and one 3 min behind the stream's latest event time, plus a
   new trade. The 90 s trade is inside the 2-minute watermark and is counted in its minute;
   the 3 min trade lands in ``gold.late_price_event`` and in no bar.
3. **Latency.** The job runs continuously (processing-time trigger) while a replayed day of
   trades (1,440 minutes x 3 products, event times re-stamped to replay time) streams in
   over about 90 s. p50/p95 producer-receive → sink latency is measured on those trades and
   written to the job summary. The P4 target is p95 ≤ 10 s; the check fails only above
   3x the target, because shared CI runners are not the production cluster.
4. **Crash drill.** While trades keep arriving, the job is killed with SIGKILL and restarted
   on the same checkpoint: every trade is counted exactly once (bar trade counts equal the
   distinct trades), and no bar differs from the reference.
5. **Reconciliation and lag.** Every micro-batch balances, the ledger has no offset gaps,
   ledger totals match the sink tables, and the consumer lag is zero once drained.

    python -m streaming.ops.price_e2e
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any

import psycopg

from streaming.cli_args import parse_no_options
from streaming.coinbase.config import DEFAULT_CONFIG, ProducerConfig, load_config
from streaming.coinbase.producer import CoinbaseProducer
from streaming.coinbase.sink import KafkaSink
from streaming.ops import consumer_lag, latency, reconcile
from streaming.ops.ddl import ensure_tables
from streaming.ops.gaps import GapRecordingSink

log = logging.getLogger("streaming.ops.price_e2e")

PRODUCTS = ("BTC-USD", "ETH-USD", "SOL-USD")
BASE_PRICE = {"BTC-USD": Decimal("97000"), "ETH-USD": Decimal("3650"), "SOL-USD": Decimal("210")}
PEG = Decimal("3.6725")
Q8 = Decimal("0.00000001")
TARGET_MS = latency.TARGET_MS
FAIL_ABOVE_MS = 3 * TARGET_MS


@dataclass(frozen=True)
class Trade:
    trade_id: str
    product_id: str
    price: Decimal
    size: Decimal
    ts: datetime

    def as_json(self) -> dict[str, str]:
        return {
            "trade_id": self.trade_id,
            "product_id": self.product_id,
            "price": str(self.price),
            "size": str(self.size),
            "side": "BUY" if int(self.trade_id.split("-")[-1]) % 2 else "SELL",
            "time": iso(self.ts),
        }


def iso(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def frame(seq: int, trades: Sequence[Trade], kind: str = "update") -> str:
    stamp = max((t.ts for t in trades), default=datetime.now(UTC))
    return json.dumps(
        {
            "channel": "market_trades",
            "client_id": "",
            "timestamp": iso(stamp),
            "sequence_num": seq,
            "events": [{"type": kind, "trades": [t.as_json() for t in trades]}],
        }
    )


def make_trade(prefix: str, n: int, product: str, ts: datetime) -> Trade:
    step = Decimal(n % 17) - Decimal(8)
    price = (BASE_PRICE[product] * (1 + step / Decimal(10_000))).quantize(Decimal("0.01"))
    size = (Decimal(1 + n % 7) / Decimal(10)).quantize(Decimal("0.0001"))
    return Trade(f"{prefix}-{n}", product, price, size, ts)


def reference_bars(trades: Sequence[Trade]) -> dict[tuple[str, datetime], tuple[Any, ...]]:
    """(open, high, low, close, volume, vwap, trade_count, close_aed) per product and minute."""
    unique: dict[tuple[str, str], Trade] = {}
    for t in trades:
        unique.setdefault((t.product_id, t.trade_id), t)
    groups: dict[tuple[str, datetime], list[Trade]] = defaultdict(list)
    for t in unique.values():
        groups[(t.product_id, t.ts.replace(second=0, microsecond=0))].append(t)
    out: dict[tuple[str, datetime], tuple[Any, ...]] = {}
    for key, items in groups.items():
        items.sort(key=lambda t: (t.ts, len(t.trade_id), t.trade_id))
        volume = sum((t.size for t in items), Decimal(0))
        vwap = sum((t.price * t.size for t in items), Decimal(0)) / volume
        close = items[-1].price
        out[key] = (
            items[0].price,
            max(t.price for t in items),
            min(t.price for t in items),
            close,
            volume,
            vwap.quantize(Q8, ROUND_HALF_UP),
            len(items),
            (close * PEG).quantize(Q8, ROUND_HALF_UP),
        )
    return out


# -- the fake websocket ------------------------------------------------------------------------

FrameSource = Iterator[str | Callable[[], str]]


class FeedClosed(ConnectionError):
    pass


class FeedSocket:
    """A websocket that serves frames, optionally paced; raises once the feed runs out."""

    def __init__(self, frames: FrameSource, interval_s: float = 0.0) -> None:
        self._frames = frames
        self._interval = interval_s
        self.sent: list[str] = []

    async def send(self, message: str) -> None:
        self.sent.append(message)

    async def recv(self) -> str:
        if self._interval:
            await asyncio.sleep(self._interval)
        try:
            item = next(self._frames)
        except StopIteration:
            raise FeedClosed("fake feed exhausted") from None
        return item() if callable(item) else item

    async def close(self) -> None:
        return None


def producer_config() -> ProducerConfig:
    config = load_config(DEFAULT_CONFIG)
    kafka = replace(
        config.kafka,
        bootstrap=os.environ.get("KAFKA_BOOTSTRAP", config.kafka.bootstrap),
        schema_registry=os.environ.get("SCHEMA_REGISTRY_URL", config.kafka.schema_registry),
    )
    return replace(config, kafka=kafka)


def feed(dsn: str, sockets: Sequence[FeedSocket]) -> GapRecordingSink:
    """Run the real producer over the fake sockets (one connection each) into Kafka."""
    config = producer_config()
    queue = list(sockets)

    async def connector(_url: str) -> FeedSocket:
        return queue.pop(0)

    async def no_sleep(_s: float) -> None:
        return None

    sink = GapRecordingSink(KafkaSink(config.kafka), dsn)
    producer = CoinbaseProducer(config, sink, connector=connector, sleep=no_sleep)
    stats = asyncio.run(producer.run(max_connections=len(sockets)))
    inner = sink.inner
    assert isinstance(inner, KafkaSink)
    assert inner.failed_deliveries == 0, f"{inner.failed_deliveries} deliveries failed"
    assert not sink.pending, "sequence gaps were not recorded"
    log.info(
        "producer: %d trades, %d gaps, %d delivered", stats.trades, stats.gaps, inner.delivered
    )
    return sink


# -- the Spark job as a subprocess -------------------------------------------------------------


class PriceJob:
    def __init__(self, env: dict[str, str], logdir: Path) -> None:
        self.env = env
        self.logdir = logdir
        self.proc: subprocess.Popen[bytes] | None = None
        self.runs = 0

    def _spawn(self, *args: str) -> subprocess.Popen[bytes]:
        self.runs += 1
        out = open(self.logdir / f"price_minute.{self.runs}.log", "wb")  # noqa: SIM115
        return subprocess.Popen(
            [sys.executable, "-m", "streaming.spark.price_minute", *args],
            env=self.env,
            stdout=out,
            stderr=subprocess.STDOUT,
            start_new_session=True,  # its own process group: kill takes the JVM with it
        )

    def drain(self, timeout_s: float = 600) -> None:
        proc = self._spawn("--available-now")
        code = proc.wait(timeout=timeout_s)
        if code != 0:
            self.dump()
            raise AssertionError(f"price_minute --available-now exited with {code}")

    def start(self, trigger: str = "1 second") -> None:
        self.proc = self._spawn("--processing-time", trigger)

    def kill(self) -> None:
        if self.proc is not None:
            os.killpg(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=60)
            self.proc = None

    def stop(self) -> None:
        if self.proc is not None:
            os.killpg(self.proc.pid, signal.SIGTERM)
            try:
                self.proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait(timeout=60)
            self.proc = None

    def alive(self) -> bool:
        return self.proc is not None and self.proc.poll() is None

    def dump(self) -> None:
        for path in sorted(self.logdir.glob("price_minute.*.log")):
            lines = path.read_text(errors="replace").splitlines()[-60:]
            log.error("---- %s ----\n%s", path.name, "\n".join(lines))


# -- database reads ----------------------------------------------------------------------------


def db_bars(dsn: str, products: Sequence[str]) -> dict[tuple[str, datetime], tuple[Any, ...]]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            """SELECT product_id, minute_ts, open, high, low, close, volume, vwap, trade_count,
                      close_aed
               FROM gold.price_minute_live WHERE product_id = ANY(%s)""",
            (list(products),),
        ).fetchall()
    return {(r[0], r[1].astimezone(UTC)): tuple(r[2:]) for r in rows}


def seen_count(dsn: str, prefix: str) -> int:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT count(*) FROM gold.price_trade_seen WHERE starts_with(trade_id, %s)",
            (f"{prefix}-",),
        ).fetchone()
    return int(row[0]) if row else 0


def wait_counted(dsn: str, prefix: str, expected: int, job: PriceJob, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    got = 0
    while time.monotonic() < deadline:
        got = seen_count(dsn, prefix)
        if got >= expected:
            return
        if job.proc is not None and not job.alive():
            job.dump()
            raise AssertionError("price_minute exited while trades were pending")
        time.sleep(1)
    job.dump()
    raise AssertionError(f"only {got} of {expected} '{prefix}' trades reached the sink")


def assert_bars_match(dsn: str, trades: Sequence[Trade]) -> None:
    expected = reference_bars(trades)
    got = db_bars(dsn, sorted({t.product_id for t in trades}))
    missing = sorted(set(expected) - set(got))
    extra = sorted(set(got) - set(expected))
    wrong = [
        (k, got[k], expected[k]) for k in sorted(set(expected) & set(got)) if got[k] != expected[k]
    ]
    assert not missing and not extra and not wrong, (
        f"bars differ: missing {missing[:3]} extra {extra[:3]} wrong {wrong[:3]}"
    )


def summary(text: str) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(text + "\n")


# -- phases ------------------------------------------------------------------------------------


def phase_bars(dsn: str, job: PriceJob, start: datetime) -> list[Trade]:
    """Phase 1: bars over two connections, a reconnect snapshot and a sequence gap."""
    trades = [
        make_trade("b", i * 10 + p, product, start + timedelta(seconds=10 * i))
        for i in range(18)
        for p, product in enumerate(PRODUCTS)
    ]
    first, second = trades[:36], trades[36:]
    conn1 = [frame(seq + 1, first[i : i + 6]) for seq, i in enumerate(range(0, 36, 6))]
    conn2 = [
        frame(1, first[-6:], "snapshot"),  # trades already sent, repeated after reconnect
        frame(2, second[:9]),
        frame(5, second[9:]),  # sequence 3 and 4 never arrive
    ]
    feed(dsn, [FeedSocket(iter(conn1)), FeedSocket(iter(conn2))])
    job.drain()
    assert_bars_match(dsn, trades)
    with psycopg.connect(dsn) as conn:
        gaps = conn.execute(
            "SELECT expected, received, missing FROM ctl.coinbase_sequence_gap"
        ).fetchall()
    assert (3, 5, 2) in gaps, f"sequence gap not recorded: {gaps}"
    log.info("phase 1: %d bars match the reference; gap 3→5 recorded", len(reference_bars(trades)))
    return trades


def phase_late(dsn: str, job: PriceJob, counted: list[Trade]) -> tuple[Trade, Trade]:
    """Phase 2: a trade 90 s late is counted; one 3 min late goes to late_price_event."""
    newest = max(t.ts for t in counted)
    late_90 = make_trade("late", 90, "BTC-USD", newest - timedelta(seconds=90))
    late_180 = make_trade("late", 180, "BTC-USD", newest - timedelta(seconds=180))
    fresh = make_trade("late", 1, "ETH-USD", newest + timedelta(seconds=1))
    feed(dsn, [FeedSocket(iter([frame(1, [late_90, late_180, fresh])]))])
    job.drain()
    counted.extend([late_90, fresh])
    assert_bars_match(dsn, counted)
    minute = late_90.ts.replace(second=0, microsecond=0)
    with psycopg.connect(dsn) as conn:
        late = conn.execute(
            "SELECT trade_id, lateness_s FROM gold.late_price_event"
            " WHERE starts_with(trade_id, 'late-')"
        ).fetchall()
        bar = conn.execute(
            "SELECT trade_count FROM gold.price_minute_live"
            " WHERE product_id = %s AND minute_ts = %s",
            ("BTC-USD", minute),
        ).fetchone()
    assert [r[0] for r in late] == [late_180.trade_id], f"late events: {late}"
    assert late[0][1] >= 180, "lateness is measured from the trade time"
    expected_count = reference_bars(counted)[("BTC-USD", minute)][6]
    assert bar == (expected_count,), "the 90 s trade is not counted in its minute"
    log.info("phase 2: 90 s trade counted in %s (%s trades); 3 min trade is late", minute, bar[0])
    return late_90, late_180


def replay_frames(prefix: str, count: int, per_frame: int, made: list[Trade]) -> FrameSource:
    """A replayed day: ``count`` trades, event times re-stamped to the moment they are sent."""
    for seq, start in enumerate(range(0, count, per_frame), start=1):

        def build(start: int = start, seq: int = seq) -> str:
            now = datetime.now(UTC)
            batch = [
                make_trade(prefix, n, PRODUCTS[n % len(PRODUCTS)], now)
                for n in range(start, min(start + per_frame, count))
            ]
            made.extend(batch)
            return frame(seq, batch)

        yield build


def phase_latency(dsn: str, job: PriceJob) -> tuple[int, int | None, int | None, list[Trade]]:
    """Phase 3: continuous trigger, a replayed day over ~90 s; p50/p95 of those trades."""
    job.start("1 second")
    warm: list[Trade] = []
    feed(dsn, [FeedSocket(replay_frames("warm", 3, 3, warm))])
    wait_counted(dsn, "warm", 3, job, timeout_s=300)  # the job is up and polling
    day: list[Trade] = []
    count = 1440 * len(PRODUCTS)
    feed(dsn, [FeedSocket(replay_frames("day", count, 24, day), interval_s=0.5)])
    wait_counted(dsn, "day", count, job, timeout_s=300)
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            """SELECT count(*),
                      percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms),
                      percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms),
                      max(latency_ms)
               FROM gold.stream_latency
               WHERE stream = 'price_minute' AND event_ref LIKE '%%:day-%%'"""
        ).fetchone()
        check = latency.check(conn, "price_minute")
    assert row is not None
    n, p50, p95, worst = int(row[0]), row[1], row[2], row[3]
    p50_ms = None if p50 is None else round(float(p50))
    p95_ms = None if p95 is None else round(float(p95))
    log.info(
        "phase 3: %d trades, p50 %s ms, p95 %s ms, max %s ms; L01 %s",
        n,
        p50_ms,
        p95_ms,
        worst,
        check,
    )
    return n, p50_ms, p95_ms, warm + day


def phase_crash(dsn: str, job: PriceJob) -> list[Trade]:
    """Phase 4: SIGKILL the running job mid-stream, restart on the same checkpoint."""
    made: list[Trade] = []
    count = 600 * len(PRODUCTS)

    async def run_and_kill() -> None:
        loop = asyncio.get_running_loop()
        producing = loop.run_in_executor(
            None, feed, dsn, [FeedSocket(replay_frames("crash", count, 15, made), interval_s=0.1)]
        )
        await asyncio.sleep(6)
        log.info("phase 4: SIGKILL price_minute after %d trades sent", len(made))
        job.kill()
        await asyncio.sleep(3)
        job.start("1 second")
        await producing

    asyncio.run(run_and_kill())
    wait_counted(dsn, "crash", count, job, timeout_s=300)
    time.sleep(5)  # let any replayed batch finish
    with psycopg.connect(dsn) as conn:
        counts = conn.execute(
            """SELECT (SELECT count(*) FROM gold.price_trade_seen),
                      (SELECT coalesce(sum(trade_count), 0) FROM gold.price_minute_live)"""
        ).fetchone()
    assert counts is not None and counts[0] == counts[1], (
        f"distinct trades {counts} differ from bar trade counts after the crash"
    )
    log.info("phase 4: after kill -9 and restart every trade counted once (%s)", counts[0])
    return made


def check_reconciliation_and_lag(dsn: str, settings_env: dict[str, str], checkpoint: str) -> int:
    """Phase 5: the ledger balances with no gaps, matches the sink, lag is zero."""
    bootstrap = settings_env["KAFKA_BOOTSTRAP"]
    job = consumer_lag.JOBS["price_minute"]
    deadline = time.monotonic() + 120
    lag_total = -1
    while time.monotonic() < deadline:
        samples = consumer_lag.sample(dsn, job, bootstrap, checkpoint)
        lag_total = sum(s.lag for s in samples)
        if lag_total == 0:
            break
        time.sleep(2)
    assert lag_total == 0, f"consumer lag did not reach zero: {lag_total}"
    reports = reconcile.reconcile(dsn, "price_minute", checkpoint)
    bad = {k: v for k, v in reports.items() if v.mismatch}
    assert not bad, f"reconciliation mismatch: {bad}"
    ends = consumer_lag.kafka_offsets(bootstrap, job.topic)
    for (_, part), rep in reports.items():
        low, high = ends[part]
        assert rep.first_offset == low and rep.last_offset == high, (
            f"partition {part}: ledger {rep.first_offset}-{rep.last_offset} vs kafka {low}-{high}"
        )
    messages = sum(r.messages_in for r in reports.values())
    log.info("phase 5: %d messages reconciled over %d partitions, lag 0", messages, len(reports))
    return messages


def main(argv: Sequence[str] | None = None) -> int:
    parse_no_options("streaming.ops.price_e2e", __doc__, argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    dsn = os.environ.get("E1BANK_DSN", "postgresql://e1bank:e1bank@localhost:5432/e1bank")
    root = Path(tempfile.mkdtemp(prefix="price-e2e-"))
    env = dict(os.environ)
    env.setdefault("KAFKA_BOOTSTRAP", "localhost:9092")
    env["E1_CHECKPOINT_ROOT"] = str(root / "checkpoints")
    env["E1_PRICE_CHECKPOINT_VERSION"] = "v1"
    checkpoint = consumer_lag.JOBS["price_minute"].checkpoint_dir(env["E1_CHECKPOINT_ROOT"], "v1")
    with psycopg.connect(dsn) as conn:
        ensure_tables(conn)
    job = PriceJob(env, root)
    try:
        start = datetime.now(UTC).replace(microsecond=0) - timedelta(minutes=5)
        counted = phase_bars(dsn, job, start)
        phase_late(dsn, job, counted)
        n, p50, p95, replayed = phase_latency(dsn, job)
        crashed = phase_crash(dsn, job)
        assert_bars_match(dsn, counted + replayed + crashed)
        messages = check_reconciliation_and_lag(dsn, env, checkpoint)  # job still running
        job.stop()
    except BaseException:
        job.dump()
        raise
    finally:
        job.stop()
    verdict = "within target" if p95 is not None and p95 <= TARGET_MS else "over target"
    summary(
        "### price_minute stream\n\n"
        f"| check | result |\n|---|---|\n"
        f"| replayed day (continuous trigger, 1 s) | {n} trades |\n"
        f"| producer-receive → sink latency p50 | {p50} ms |\n"
        f"| producer-receive → sink latency p95 | **{p95} ms** ({verdict}; target {TARGET_MS} ms,"
        f" fails above {FAIL_ABOVE_MS} ms) |\n"
        f"| messages reconciled offsets → sink | {messages} |\n"
        "| 90 s late trade counted, 3 min late trade in late_price_event | yes |\n"
        "| kill -9 + restart: every trade counted once | yes |\n"
    )
    print(json.dumps({"price_minute_p50_ms": p50, "price_minute_p95_ms": p95, "events": n}))
    if p95 is None or p95 > FAIL_ABOVE_MS:
        log.error("p95 %s ms is far over the %d ms target", p95, TARGET_MS)
        return 1
    if p95 > TARGET_MS:
        log.warning("p95 %s ms is over the %d ms target (not enforced on CI)", p95, TARGET_MS)
    log.info("price_minute end to end OK")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
