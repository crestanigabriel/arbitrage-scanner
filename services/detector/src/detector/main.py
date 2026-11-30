"""Composition root for the detector service.

Concrete dependencies are constructed here and only here, then injected into the components that
use them.
"""

import asyncio
import contextlib
import logging
import signal
import sys
import time
import urllib.request
from datetime import timedelta
from typing import TextIO

import nats
import structlog
from prometheus_client import (
    GC_COLLECTOR,
    PLATFORM_COLLECTOR,
    PROCESS_COLLECTOR,
    CollectorRegistry,
    start_http_server,
)
from pydantic import ValidationError
from structlog.typing import FilteringBoundLogger

from detector.adapters.clock import SystemClock
from detector.adapters.log_sink import LoggingOpportunitySink
from detector.adapters.nats.feed import JetStreamFeed
from detector.adapters.prometheus import PrometheusMetrics
from detector.config import LogLevel, Settings
from detector.domain.book_store import BookStore
from detector.domain.detection import DetectionConfig, Detector
from detector.domain.fees import FeeSchedule
from detector.domain.tracker import OpportunityTracker
from detector.domain.trades import RecentTrades
from detector.service import DetectorService

# Wiring constants that are not worth configuring.
# Trades kept per book as context for the opportunities.
TRADE_WINDOW = timedelta(seconds=60)
MAX_TRADES_PER_BOOK = 1000
# Scans without a new book, so that opportunities close when every feed stops.
SWEEP_INTERVAL = timedelta(seconds=1)
# Five ingestor keepalives without any book: the book consumer is lost, start a new one.
RESUBSCRIBE_AFTER = timedelta(seconds=5)
# A message published longer ago than this when it arrives was replayed from the stream, not
# delivered live: it is not counted in the end-to-end lag. Live delivery takes milliseconds.
REPLAY_AFTER = timedelta(seconds=1)
# Messages buffered between the NATS callbacks and detection.
QUEUE_SIZE = 1024
# How long `detector healthcheck` waits for /metrics, in seconds.
PROBE_TIMEOUT = 3

_LEVELS: dict[LogLevel, int] = {
    "debug": logging.DEBUG,
    "info": logging.INFO,
    "warn": logging.WARNING,
    "error": logging.ERROR,
}


def make_logger(level: LogLevel, out: TextIO) -> FilteringBoundLogger:
    """A JSON logger with the ingestor's keys: time, level, msg."""
    return structlog.wrap_logger(
        structlog.PrintLogger(out),
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True, key="time"),
            structlog.processors.dict_tracebacks,
            structlog.processors.EventRenamer("msg"),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(_LEVELS[level]),
    )


async def run(settings: Settings, log_out: TextIO) -> None:
    """Wire the service and run it until the task is cancelled."""
    log = make_logger(settings.log_level, log_out)
    log.info(
        "starting",
        nats_url=settings.nats_url,
        notional=str(settings.notional),
        threshold_bps=str(settings.threshold_bps),
        taker_fee_bps={ex: str(bps) for ex, bps in settings.taker_fee_bps.items()},
        max_staleness_ms=settings.max_staleness_ms,
        metrics_port=settings.metrics_port,
    )

    clock = SystemClock()

    registry = CollectorRegistry()
    for collector in (PROCESS_COLLECTOR, PLATFORM_COLLECTOR, GC_COLLECTOR):
        registry.register(collector)
    metrics = PrometheusMetrics(registry)
    server, _ = start_http_server(settings.metrics_port, registry=registry)

    async def on_error(e: Exception) -> None:
        log.warning("nats error", error=repr(e))

    async def on_disconnect() -> None:
        log.warning("nats disconnected")

    async def on_reconnect() -> None:
        log.info("nats reconnected")

    nc = await nats.connect(
        settings.nats_url,
        name="arbscanner-detector",
        max_reconnect_attempts=-1,
        error_cb=on_error,
        disconnected_cb=on_disconnect,
        reconnected_cb=on_reconnect,
    )
    try:
        feed = JetStreamFeed(
            nc.jetstream(),
            metrics,
            log,
            resubscribe_after=RESUBSCRIBE_AFTER,
            queue_size=QUEUE_SIZE,
        )
        books = BookStore()
        trades = RecentTrades(TRADE_WINDOW, MAX_TRADES_PER_BOOK)
        scanner = Detector(
            books,
            trades,
            FeeSchedule(settings.taker_fee_bps),
            DetectionConfig(notional=settings.notional, max_staleness=settings.max_staleness),
            clock,
        )
        service = DetectorService(
            books=books,
            trades=trades,
            scanner=scanner,
            tracker=OpportunityTracker(settings.threshold_bps),
            sink=LoggingOpportunitySink(log),
            metrics=metrics,
            clock=clock,
            monotonic=time.perf_counter,
            exchanges=settings.taker_fee_bps.keys(),
            replay_after=REPLAY_AFTER,
            log=log,
        )
        async with asyncio.TaskGroup() as tg:
            tg.create_task(service.run(feed))
            tg.create_task(service.sweep_every(SWEEP_INTERVAL, asyncio.sleep))
    finally:
        try:
            await nc.drain()
        except Exception as e:  # shutting down either way
            log.warning("nats drain", error=repr(e))
        server.shutdown()
        log.info("stopped")


async def _serve(settings: Settings) -> None:
    # SIGTERM (docker stop) cancels like Ctrl-C does. Windows has no add_signal_handler; there
    # Ctrl-C still works through asyncio.run.
    task = asyncio.current_task()
    if task is not None:
        with contextlib.suppress(NotImplementedError):
            asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    await run(settings, sys.stderr)


def healthcheck(settings: Settings) -> None:
    """Fail unless the running detector serves /metrics. The container's healthcheck."""
    url = f"http://127.0.0.1:{settings.metrics_port}/metrics"
    with urllib.request.urlopen(url, timeout=PROBE_TIMEOUT) as resp:
        if resp.status != 200:
            raise RuntimeError(f"{url}: HTTP {resp.status}")


def main() -> None:
    try:
        settings = Settings()  # read from the environment
    except ValidationError as e:
        print(f"detector: invalid configuration: {e}", file=sys.stderr)
        sys.exit(1)
    if sys.argv[1:] == ["healthcheck"]:
        try:
            healthcheck(settings)
        except Exception as e:
            print(f"detector healthcheck: {e}", file=sys.stderr)
            sys.exit(1)
        return
    with contextlib.suppress(KeyboardInterrupt, asyncio.CancelledError):
        asyncio.run(_serve(settings))


if __name__ == "__main__":
    main()
