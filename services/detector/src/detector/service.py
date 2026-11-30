"""The detector's application service: market events in, opportunity lifecycle events out.

It connects the pure domain to the ports. Each book is stored and its symbol scanned. Every scan
goes to the scan sink, and the tracker's events to the opportunity sink. The service owns no IO
itself: the feed, the sinks, the metrics and both clocks are injected.
"""

from collections.abc import Awaitable, Callable, Collection
from datetime import timedelta
from typing import Protocol

from structlog.typing import FilteringBoundLogger

from detector.domain.detection import Scan
from detector.domain.model import Book, Trade
from detector.domain.tracker import Event, Opened
from detector.ports import (
    Clock,
    MarketEvent,
    MarketFeed,
    MessageKind,
    Metrics,
    OpportunitySink,
    ScanSink,
)


class BookStore(Protocol):
    """`detector.domain.book_store.BookStore` implements it."""

    def put(self, book: Book) -> bool: ...

    def get(self, exchange: str, symbol: str) -> Book | None: ...

    def symbols(self) -> list[str]: ...


class TradeLog(Protocol):
    """`detector.domain.trades.RecentTrades` implements it."""

    def add(self, trade: Trade) -> None: ...


class Scanner(Protocol):
    """`detector.domain.detection.Detector` implements it."""

    def scan(self, symbol: str) -> Scan: ...


class Tracker(Protocol):
    """`detector.domain.tracker.OpportunityTracker` implements it."""

    def observe(self, scan: Scan) -> list[Event]: ...


# Seconds from an arbitrary origin that never goes backwards, such as time.perf_counter.
type Monotonic = Callable[[], float]
type Sleep = Callable[[float], Awaitable[None]]


class DetectorService:
    def __init__(
        self,
        *,
        books: BookStore,
        trades: TradeLog,
        scanner: Scanner,
        tracker: Tracker,
        sink: OpportunitySink,
        scans: ScanSink,
        metrics: Metrics,
        clock: Clock,
        monotonic: Monotonic,
        exchanges: Collection[str],
        replay_after: timedelta,
        log: FilteringBoundLogger,
    ) -> None:
        """`exchanges` are those with a configured taker fee; the others are dropped.

        A message published more than `replay_after` before it arrives was replayed from the
        stream (at startup or after a resubscribe), not delivered live, so it measures no lag.
        """
        self._books = books
        self._trades = trades
        self._scanner = scanner
        self._tracker = tracker
        self._sink = sink
        self._scans = scans
        self._metrics = metrics
        self._clock = clock
        self._monotonic = monotonic
        self._exchanges = frozenset(exchanges)
        self._replay_after = replay_after
        self._log = log
        self._warned: set[str] = set()

    async def run(self, feed: MarketFeed) -> None:
        """Handle every event of `feed`, until it ends or the task is cancelled."""
        async for event in feed.events():
            self.handle(event)

    async def sweep_every(self, interval: timedelta, sleep: Sleep) -> None:
        """Call `sweep` every `interval`, until the task is cancelled."""
        seconds = interval.total_seconds()
        while True:
            await sleep(seconds)
            self.sweep()

    def handle(self, event: MarketEvent) -> None:
        match event:
            case Book():
                self._on_book(event)
            case Trade():
                self._on_trade(event)

    def sweep(self) -> None:
        """Scan every symbol, without a new book.

        Scans normally follow books. When every feed stops at once no book arrives, and this is
        what closes their opportunities as stale.
        """
        for symbol in self._books.symbols():
            self._scan(symbol)

    def _on_book(self, book: Book) -> None:
        if not self._known(book.exchange, "book"):
            return
        start = self._monotonic()
        self._metrics.book_received(book.exchange, book.symbol)
        previous = self._books.get(book.exchange, book.symbol)
        if not self._books.put(book):
            self._metrics.book_out_of_order(book.exchange, book.symbol)
            return
        # A keepalive republishes an unchanged book with the exchange_ts of its latest update, so
        # only a book with a new update says how far behind the exchange the detector is.
        if previous is None or book.received_ts > previous.received_ts:
            self._lag("book", book)
        self._scan(book.symbol)
        self._metrics.detection_duration(self._monotonic() - start)

    def _on_trade(self, trade: Trade) -> None:
        if not self._known(trade.exchange, "trade"):
            return
        self._trades.add(trade)
        self._metrics.trade_received(trade.exchange, trade.symbol)
        self._lag("trade", trade)

    def _lag(self, kind: MessageKind, msg: Book | Trade) -> None:
        now = self._clock.now()
        if now - msg.published_ts > self._replay_after:
            return
        self._metrics.lag(kind, msg.exchange, (now - msg.exchange_ts).total_seconds())

    def _scan(self, symbol: str) -> None:
        scan = self._scanner.scan(symbol)
        self._scans.record(scan)
        for event in self._tracker.observe(scan):
            if isinstance(event, Opened):
                self._metrics.opportunity_opened(event.opportunity.pair)
            self._sink.record(event)

    def _known(self, exchange: str, kind: MessageKind) -> bool:
        if exchange in self._exchanges:
            return True
        self._metrics.message_dropped(kind, "unknown_exchange")
        if exchange not in self._warned:
            self._warned.add(exchange)
            self._log.warning(
                "exchange without a taker fee: its messages are dropped",
                exchange=exchange,
                configured=sorted(self._exchanges),
            )
        return False
