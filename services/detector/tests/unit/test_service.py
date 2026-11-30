import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

import pytest
import structlog
from structlog.testing import capture_logs

from builders import T0, book, levels, trade
from detector.domain.book_store import BookStore
from detector.domain.detection import DetectionConfig, Detector, Pair
from detector.domain.fees import FeeSchedule
from detector.domain.model import Book
from detector.domain.tracker import Closed, Opened, OpportunityTracker
from detector.domain.trades import RecentTrades
from detector.ports import MarketEvent
from detector.service import DetectorService
from fakes import FakeClock, FakeMetrics, FakeMonotonic, FakeScanSink, FakeSink

STALENESS = timedelta(seconds=3)
REPLAY_AFTER = timedelta(seconds=1)
KRAKEN_TO_COINBASE = Pair("BTC-USD", "kraken", "coinbase")


class Harness:
    """The service over the real (pure) domain, with fakes for everything else."""

    def __init__(self) -> None:
        self.clock = FakeClock(T0)
        self.metrics = FakeMetrics()
        self.sink = FakeSink()
        self.scans = FakeScanSink()
        self.books = BookStore()
        trades = RecentTrades(window=timedelta(seconds=60), max_per_book=100)
        fees = {"kraken": Decimal(0), "coinbase": Decimal(0)}
        self.service = DetectorService(
            books=self.books,
            trades=trades,
            scanner=Detector(
                self.books,
                trades,
                FeeSchedule(fees),
                DetectionConfig(notional=Decimal(1000), max_staleness=STALENESS),
                self.clock,
            ),
            tracker=OpportunityTracker(threshold_bps=Decimal(0)),
            sink=self.sink,
            scans=self.scans,
            metrics=self.metrics,
            clock=self.clock,
            monotonic=FakeMonotonic(step=0.001),
            exchanges=fees.keys(),
            replay_after=REPLAY_AFTER,
            log=structlog.get_logger(),
        )


def cheap(exchange: str = "kraken") -> Book:
    """Asks at 100: the buy side of a crossed pair."""
    return book(exchange, bids=levels(("99", "100")), asks=levels(("100", "100")))


def rich(exchange: str = "coinbase") -> Book:
    """Bids at 101: the sell side of a crossed pair."""
    return book(exchange, bids=levels(("101", "100")), asks=levels(("102", "100")))


def test_crossed_books_open_an_opportunity() -> None:
    h = Harness()

    h.service.handle(cheap())
    h.service.handle(rich())

    [opened] = h.sink.events
    assert isinstance(opened, Opened)
    assert opened.opportunity.pair == KRAKEN_TO_COINBASE
    assert h.metrics.opened == [KRAKEN_TO_COINBASE]
    assert h.metrics.books == {("kraken", "BTC-USD"): 1, ("coinbase", "BTC-USD"): 1}
    assert h.metrics.detection_durations == pytest.approx([0.001, 0.001])


def test_an_out_of_order_book_is_counted_and_not_scanned() -> None:
    h = Harness()
    newer = replace(cheap(), published_ts=T0 + timedelta(milliseconds=5))
    h.service.handle(newer)
    h.service.handle(rich())
    events = list(h.sink.events)

    h.service.handle(cheap())  # published before `newer`

    assert h.books.get("kraken", "BTC-USD") is newer
    assert h.metrics.out_of_order == {("kraken", "BTC-USD"): 1}
    assert h.metrics.books[("kraken", "BTC-USD")] == 2
    assert h.sink.events == events
    assert len(h.metrics.detection_durations) == 2


def test_an_exchange_without_a_fee_is_dropped_with_one_warning() -> None:
    h = Harness()

    with capture_logs() as logs:
        h.service.handle(cheap("binance"))
        h.service.handle(cheap("binance"))
        h.service.handle(trade("binance", "100", T0))

    assert h.books.get("binance", "BTC-USD") is None
    assert h.metrics.dropped == {("book", "unknown_exchange"): 2, ("trade", "unknown_exchange"): 1}
    assert h.metrics.books == {}
    assert [log["exchange"] for log in logs if log["log_level"] == "warning"] == ["binance"]


def test_lag_is_measured_on_new_updates_only() -> None:
    h = Harness()
    update = replace(cheap(), exchange_ts=T0 - timedelta(milliseconds=80))
    h.clock.advance(timedelta(milliseconds=20))
    h.service.handle(update)
    keepalive = replace(update, sequence=2, published_ts=T0 + timedelta(seconds=1))
    h.clock.advance(timedelta(seconds=1))

    h.service.handle(keepalive)

    assert h.metrics.lags == [("book", "kraken", pytest.approx(0.1))]
    assert h.metrics.books[("kraken", "BTC-USD")] == 2


def test_replayed_messages_measure_no_lag() -> None:
    h = Harness()
    h.clock.advance(REPLAY_AFTER + timedelta(milliseconds=1))  # both published at T0

    h.service.handle(trade("kraken", "100", T0))
    h.service.handle(cheap())

    assert h.metrics.lags == []
    assert h.metrics.trades == {("kraken", "BTC-USD"): 1}
    assert h.metrics.books == {("kraken", "BTC-USD"): 1}


def test_trades_are_kept_counted_and_given_as_context() -> None:
    h = Harness()
    h.clock.advance(timedelta(milliseconds=30))

    h.service.handle(trade("kraken", "99.5", T0))
    h.service.handle(cheap())
    h.service.handle(rich())

    assert h.metrics.trades == {("kraken", "BTC-USD"): 1}
    assert ("trade", "kraken", pytest.approx(0.03)) in h.metrics.lags
    [opened] = h.sink.events
    assert isinstance(opened, Opened)
    assert opened.opportunity.buy_last_trade_price == Decimal("99.5")
    assert opened.opportunity.sell_last_trade_price is None


def test_sweep_closes_opportunities_when_books_stop() -> None:
    h = Harness()
    h.service.handle(cheap())
    h.service.handle(rich())

    h.service.sweep()  # still fresh: nothing changes
    h.clock.advance(STALENESS + timedelta(milliseconds=1))
    h.service.sweep()

    opened, closed = h.sink.events
    assert isinstance(opened, Opened)
    assert isinstance(closed, Closed)
    assert closed.reason == "stale"


def test_every_scan_reaches_the_scan_sink_whatever_its_spreads() -> None:
    h = Harness()
    h.service.handle(cheap())  # one exchange: a scan with no pair
    h.service.handle(rich())
    h.clock.advance(STALENESS + timedelta(milliseconds=1))
    h.service.sweep()

    assert [len(scan.evaluations) for scan in h.scans.scans] == [0, 2, 2]
    assert [scan.at for scan in h.scans.scans] == [T0, T0, h.clock.now()]
    assert {ev.pair for ev in h.scans.scans[1].evaluations} == {
        KRAKEN_TO_COINBASE,
        Pair("BTC-USD", "coinbase", "kraken"),
    }


def test_sweep_every_waits_then_sweeps() -> None:
    h = Harness()
    h.service.handle(cheap())
    h.service.handle(rich())
    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)
        if len(waits) == 3:
            raise asyncio.CancelledError
        h.clock.advance(STALENESS + timedelta(milliseconds=1))

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(h.service.sweep_every(timedelta(seconds=1), sleep))

    assert waits == [1.0, 1.0, 1.0]
    assert isinstance(h.sink.events[-1], Closed)


def test_run_handles_every_event_of_the_feed() -> None:
    h = Harness()

    class Feed:
        async def events(self) -> AsyncIterator[MarketEvent]:
            for event in (trade("kraken", "100", T0), cheap(), rich()):
                yield event

    asyncio.run(h.service.run(Feed()))

    assert h.metrics.trades == {("kraken", "BTC-USD"): 1}
    assert [type(e) for e in h.sink.events] == [Opened]
