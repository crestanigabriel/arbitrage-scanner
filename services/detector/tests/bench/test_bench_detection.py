"""Benchmarks of the detector's per-book work: pricing the pairs and updating the opportunities.

`make bench` times them. Under `make test` they run once, untimed, as plain tests.
"""

from datetime import timedelta
from decimal import Decimal

from pytest_benchmark.fixture import BenchmarkFixture

from builders import T0, book
from detector.domain.book_store import BookStore
from detector.domain.detection import DetectionConfig, Detector, Spread
from detector.domain.fees import FeeSchedule
from detector.domain.model import Book, Level
from detector.domain.tracker import OpportunityTracker
from detector.domain.trades import RecentTrades
from detector.domain.vwap import Fill, buy_for_notional
from fakes import FakeClock

NOTIONAL = Decimal(10_000)
FEES = FeeSchedule({"kraken": Decimal(40), "coinbase": Decimal(60)})
DEPTH = 50  # the ingestor's default BOOK_DEPTH


def ladder(best: str, step: str, quantity: str) -> tuple[Level, ...]:
    """DEPTH levels of `quantity` from `best`, `step` apart."""
    return tuple(Level(Decimal(best) + i * Decimal(step), Decimal(quantity)) for i in range(DEPTH))


def btc_book(exchange: str, mid: int) -> Book:
    return book(
        exchange,
        bids=ladder(f"{mid - 0.5}", "-0.5", "0.02"),
        asks=ladder(f"{mid + 0.5}", "0.5", "0.02"),
        published_ts=T0,
    )


def test_buy_for_notional(benchmark: BenchmarkFixture) -> None:
    asks = btc_book("kraken", 60_000).asks

    fill = benchmark(buy_for_notional, asks, NOTIONAL)

    assert isinstance(fill, Fill)
    assert fill.levels == 9


def test_scan_and_track(benchmark: BenchmarkFixture) -> None:
    """What the detector does for each book received: scan both directions of BTC-USD on
    Kraken and Coinbase, then update the opportunities. 1000 USD apart, Coinbase over Kraken,
    so one direction is a spread above the fees and stays open."""
    clock = FakeClock(T0 + timedelta(milliseconds=100))
    books = BookStore()
    books.put(btc_book("kraken", 60_000))
    books.put(btc_book("coinbase", 61_000))
    detector = Detector(
        books,
        RecentTrades(timedelta(seconds=5), 10),
        FEES,
        DetectionConfig(notional=NOTIONAL, max_staleness=timedelta(seconds=3)),
        clock,
    )
    tracker = OpportunityTracker(Decimal(0))

    def scan_and_track() -> None:
        tracker.observe(detector.scan("BTC-USD"))

    benchmark(scan_and_track)

    scan = detector.scan("BTC-USD")
    assert len(scan.evaluations) == 2
    assert all(isinstance(e.outcome, Spread) for e in scan.evaluations)
    assert len(tracker.open_opportunities()) == 1
