"""Coinbase market_trades → Kafka producer.

The loop: connect, send one subscribe frame per channel (market_trades and heartbeats), then
read frames until the connection drops, goes quiet for `stale_after_seconds`, or shutdown is
requested. Each frame is parsed into trade records (sent to Kafka, key product_id) and
rejections (sent to e1bank.dlq); sequence_num gaps are tracked per connection. On any
connection failure the producer waits with exponential backoff and jitter, opens a new
connection with a new connection_id and resubscribes. SIGTERM or SIGINT stops reading, closes
the socket and flushes the Kafka producer before exit.

    python -m streaming.coinbase.producer [--config streaming/coinbase/config.yaml]
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from streaming.coinbase.backoff import Backoff
from streaming.coinbase.config import DEFAULT_CONFIG, ProducerConfig, load_config
from streaming.coinbase.messages import MessageError, Rejection, parse_message, subscribe_messages
from streaming.coinbase.sequence import SequenceTracker
from streaming.coinbase.sink import TradeSink

log = logging.getLogger("streaming.coinbase.producer")


class WebSocketLike(Protocol):
    async def send(self, message: str) -> None: ...

    async def recv(self) -> str | bytes: ...

    async def close(self) -> None: ...


Connector = Callable[[str], Awaitable[WebSocketLike]]
Sleeper = Callable[[float], Awaitable[None]]


async def websockets_connector(url: str, max_size: int = 4 * 1024 * 1024) -> WebSocketLike:
    """Open a real websocket (lazy import so tests and planning code don't need websockets)."""
    from websockets.asyncio.client import connect

    conn = await connect(url, max_size=max_size, ping_interval=20, ping_timeout=20)
    return conn  # websockets' ClientConnection satisfies WebSocketLike


@dataclass
class Stats:
    connections: int = 0
    reconnects: int = 0
    messages: int = 0
    trades: int = 0
    rejections: int = 0
    heartbeats: int = 0
    gaps: int = 0
    missing_messages: int = 0
    out_of_order: int = 0
    last_delays: list[float] = field(default_factory=list)


class CoinbaseProducer:
    def __init__(
        self,
        config: ProducerConfig,
        sink: TradeSink,
        *,
        connector: Connector | None = None,
        sleep: Sleeper = asyncio.sleep,
        backoff: Backoff | None = None,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.config = config
        self.sink = sink
        self._connect: Connector = connector or (
            lambda url: websockets_connector(url, config.websocket.max_message_bytes)
        )
        self._sleep = sleep
        b = config.backoff
        self.backoff = backoff or Backoff(b.initial_seconds, b.max_seconds, b.factor, b.jitter)
        self._clock = clock
        self.stop_event = asyncio.Event()
        self.stats = Stats()
        self._socket: WebSocketLike | None = None

    # -- shutdown --------------------------------------------------------------------------

    def request_stop(self, reason: str = "signal") -> None:
        if not self.stop_event.is_set():
            log.info("shutdown requested", extra={"reason": reason})
            self.stop_event.set()

    def install_signal_handlers(self, loop: asyncio.AbstractEventLoop) -> None:
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self.request_stop, sig.name)
            except (NotImplementedError, RuntimeError):  # pragma: no cover - non-Unix loops
                signal.signal(sig, lambda *_: self.request_stop("signal"))

    # -- one frame -------------------------------------------------------------------------

    def handle_frame(self, raw: str | bytes, tracker: SequenceTracker) -> None:
        """Parse one frame and route trades, rejections and gaps to the sink."""
        self.stats.messages += 1
        try:
            parsed = parse_message(
                raw, connection_id=tracker.connection_id, received_ts=self._clock()
            )
        except MessageError as exc:
            text = raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw
            self.stats.rejections += 1
            self.sink.reject(Rejection(exc.rule, type(exc).__name__, str(exc), text))
            return
        if parsed.sequence_num is not None:
            gap = tracker.observe(parsed.sequence_num)
            if gap is not None:
                self.stats.gaps += 1
                self.stats.missing_messages += gap.missing
                self.sink.gap(gap)
        self.stats.out_of_order = tracker.out_of_order
        if parsed.channel == "heartbeats":
            self.stats.heartbeats += 1
        for trade in parsed.trades:
            self.sink.trade(trade)
        for rejection in parsed.rejections:
            self.sink.reject(rejection)
        self.stats.trades += len(parsed.trades)
        self.stats.rejections += len(parsed.rejections)
        self.sink.poll()

    # -- one connection --------------------------------------------------------------------

    async def _recv_or_stop(self, socket: WebSocketLike) -> str | bytes | None:
        """Next frame, or None if shutdown was requested first. Raises TimeoutError when stale."""
        recv = asyncio.ensure_future(socket.recv())
        stop = asyncio.ensure_future(self.stop_event.wait())
        try:
            done, _ = await asyncio.wait(
                {recv, stop},
                timeout=self.config.websocket.stale_after_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            for task in (recv, stop):
                if not task.done():
                    task.cancel()
        if recv in done:
            return recv.result()
        if stop in done:
            return None
        raise TimeoutError(f"no message for {self.config.websocket.stale_after_seconds}s")

    async def run_connection(self) -> None:
        """Connect, subscribe and read until failure or shutdown. Raises on connection failure."""
        connection_id = str(uuid.uuid4())
        tracker = SequenceTracker(connection_id)
        socket = await self._connect(self.config.websocket.url)
        self._socket = socket
        self.stats.connections += 1
        log.info(
            "connected", extra={"connection_id": connection_id, "url": self.config.websocket.url}
        )
        try:
            for frame in subscribe_messages(
                self.config.websocket.products, self.config.websocket.channels
            ):
                await socket.send(frame)
            first = True
            while not self.stop_event.is_set():
                raw = await self._recv_or_stop(socket)
                if raw is None:
                    return
                if first:
                    self.backoff.reset()  # a frame arrived: this connection is healthy
                    first = False
                self.handle_frame(raw, tracker)
        finally:
            self._socket = None
            try:
                await socket.close()
            except Exception:  # closing a broken socket must never mask the cause
                log.debug("socket close failed", exc_info=True)

    # -- the loop --------------------------------------------------------------------------

    async def run(self, max_connections: int | None = None) -> Stats:
        """Run until shutdown (or `max_connections` sessions, for tests); always flushes."""
        try:
            while not self.stop_event.is_set():
                if max_connections is not None and self.stats.connections >= max_connections:
                    break
                try:
                    await self.run_connection()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # any connection error means reconnect
                    if self.stop_event.is_set():
                        break
                    delay = self.backoff.next_delay()
                    self.stats.reconnects += 1
                    self.stats.last_delays.append(delay)
                    log.warning(
                        "connection lost, reconnecting",
                        extra={"error": f"{type(exc).__name__}: {exc}", "delay_s": round(delay, 3)},
                    )
                    await self._wait(delay)
        finally:
            remaining = self.sink.flush(self.config.kafka.flush_timeout_seconds)
            log.info("producer stopped", extra={"undelivered": remaining, **vars(self.stats)})
        return self.stats

    async def _wait(self, delay: float) -> None:
        """Sleep for the backoff delay, waking early on shutdown."""
        sleeper = asyncio.ensure_future(self._sleep(delay))
        stop = asyncio.ensure_future(self.stop_event.wait())
        try:
            await asyncio.wait({sleeper, stop}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (sleeper, stop):
                if not task.done():
                    task.cancel()


async def main_async(config_path: Path) -> int:
    from streaming.coinbase.sink import KafkaSink

    config = load_config(config_path)
    producer = CoinbaseProducer(config, KafkaSink(config.kafka))
    producer.install_signal_handlers(asyncio.get_running_loop())
    await producer.run()
    return 0


def main(argv: list[str] | None = None) -> int:
    from streaming.coinbase.logs import setup_logging

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    args = parser.parse_args(argv)
    setup_logging()
    return asyncio.run(main_async(args.config))


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
